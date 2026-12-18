//! Bind one transaction to one terminal physical Insert. The worker never holds the
//! exclusive database borrow used here for constraints, journaling and publication.

use crate::{
    LoadTarget,
    database::Shared,
    execution::nanos,
    foreign,
    persistence::appendable,
    query_context::QueryContext,
    settings::COMPILED_ENGINE,
    state::{DatabaseState, key_specs},
};
use brew_catalog::{DEFAULT_CATALOG, QualifiedName, TableMeta};
use brew_common::{
    Error, Field, Memory, Reservation, Result, Session, Value,
    metrics::{Document, Operator, Report},
    seam::Settings,
};
use brew_logical_planner::{
    InsertTarget, Plan,
    bind::{Checks, Parameters, bind_checks, bind_insert_batches},
};
use brew_physical_planner::InsertGlobalState;
use brew_storage::{
    KeySpec,
    engine::{
        LocalTableWriter, TableStorage, TableWriter, TxnContext, WriteCapabilities, WriteContext,
        WriteWorkers,
    },
    key_set::Seen,
    persisted::{
        ColumnarSnapshot, LoadPublication, PersistedDatabaseStore, PersistedLoad, StreamWriteSpec,
    },
};
use brew_txn::TableAppend;
use brew_vector::{Chunk, Form, VECTOR_SIZE, Vector};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Instant;

#[inline]
pub(crate) fn matches_column(value: &Value, field: &Field) -> bool {
    value.is_null() || value.is_of(&field.ty)
}

pub(crate) fn cast(value: Value, field: &Field) -> Result<Value> {
    if matches_column(&value, field) { Ok(value) } else { convert(&value, field) }
}

pub(crate) fn convert(value: &Value, field: &Field) -> Result<Value> {
    brew_functions::common::cast::cast_value(value, &field.ty, false)
}

pub(crate) enum Input<'a> {
    Chunks(Vec<Chunk>),
    Rows(&'a [Vec<Value>]),
}

fn row_batches(fields: &[Field], rows: &[Vec<Value>]) -> Result<Vec<Chunk>> {
    let mut chunks = Vec::with_capacity(rows.len().div_ceil(VECTOR_SIZE));
    for (block, part) in rows.chunks(VECTOR_SIZE).enumerate() {
        let mut columns = vec![Vec::with_capacity(part.len()); fields.len()];
        for (i, row) in part.iter().enumerate() {
            if row.len() != fields.len() {
                return Err(Error::invalid_input(format!(
                    "row {} has {} values and the table has {} columns",
                    block * VECTOR_SIZE + i,
                    row.len(),
                    fields.len()
                )));
            }
            for ((value, field), column) in row.iter().zip(fields).zip(&mut columns) {
                column.push(cast(value.clone(), field)?);
            }
        }
        chunks.extend(column_batches(fields, &columns, part.len())?);
    }
    Ok(chunks)
}

pub(crate) fn column_batches(
    fields: &[Field],
    columns: &[Vec<Value>],
    rows: usize,
) -> Result<Vec<Chunk>> {
    (0..rows)
        .step_by(VECTOR_SIZE)
        .map(|start| {
            let end = (start + VECTOR_SIZE).min(rows);
            let vectors = fields
                .iter()
                .zip(columns)
                .map(|(field, vs)| Vector::from_values(field.ty.clone(), &vs[start..end]))
                .collect::<Result<Vec<_>>>()?;
            Ok(Chunk::with_rows(vectors, end - start)?.into_pages())
        })
        .collect()
}

impl Shared {
    pub(crate) fn check_insert_access(&self, target: &LoadTarget) -> Result<()> {
        if !self.instance.writable
            && target.target.name.catalog.eq_ignore_ascii_case(DEFAULT_CATALOG)
        {
            return Err(Error::invalid_input("cannot execute INSERT on a read-only database"));
        }
        if let Some(open) = self.conn.txn.access() {
            if open.aborted {
                return Err(Error::transaction(
                    "Current transaction is aborted (please ROLLBACK)".to_owned(),
                ));
            }
            if open.read_only {
                return Err(Error::transaction(
                    "cannot execute COPY FROM in a read-only transaction".to_owned(),
                ));
            }
        }
        Ok(())
    }

    pub(crate) fn insert_batches(
        &self,
        target: &LoadTarget,
        input: Input<'_>,
        query_context: &QueryContext<'_>,
    ) -> Result<()> {
        self.check_insert_access(target)?;
        let writing = (!self.conn.txn.transacting()).then(|| self.writing());
        let result = (|| {
            let mut state = self.write();
            self.check_catalog_available()?;
            target.verify(self, &state)?;
            let name = &target.target.name;
            if let Some(held) = state.catalog.attached(&name.catalog).filter(|h| h.read_only()) {
                return Err(Error::invalid_input(format!(
                    "Cannot execute statement of type \"INSERT\" on database \"{}\" which is attached in read-only mode!",
                    held.name()
                )));
            }
            match &input {
                Input::Rows([]) => return Ok(()),
                Input::Chunks(chunks) if chunks.iter().all(Chunk::is_empty) => return Ok(()),
                _ => {}
            }
            query_context.cancel.check()?;
            let session = query_context.session(self.session());
            let seams = self.config_snapshot().seams();
            let parameters = Parameters::default().with_functions(self.function_view());
            let mut checks = bind_checks(&state.catalog, &parameters, &session, name)?;
            let generated = state.catalog.table(name)?.has_generated();

            let mut env = InsertOperation {
                shared: self,
                state: &mut state,
                name,
                returning: None,
                projected: None,
                checks: checks.as_mut(),
                sql: "",
                query_context,
                expressions: Some((&seams, &session)),
            };
            let chunks = match input {
                Input::Chunks(chunks) => chunks,
                Input::Rows(rows) => {
                    if env.can_borrow_rows(target.columns(), rows)? {
                        return InsertInput::Typed(rows).write(&mut env, false).map(|_| ());
                    }
                    row_batches(target.columns(), rows)?
                }
            };
            if generated {
                // A generated expression needs an actual input relation for its projections.
                let plan = bind_insert_batches(
                    &env.state.catalog,
                    &parameters,
                    &session,
                    &target.target,
                    chunks,
                )?;
                env.execute(&plan, None, false, false)?;
            } else {
                let (global, pending) = env.prepare(&target.target, false, false)?;
                let mut delivery = brew_pipeline::OrderedDelivery::prepare(
                    global.as_ref(),
                    &query_context.cancel,
                )?;
                for chunk in chunks {
                    delivery.push(chunk)?;
                }
                delivery.finish()?;
                env.complete(&global, pending, None, false)?;
            }
            Ok(())
        })();
        if let Some(writing) = writing {
            let settled = self.settle(writing);
            result.and(settled)
        } else {
            result
        }
    }
}

pub(crate) struct ExecutedInsert {
    pub outcome: InsertOutcome,
    pub metrics: Document,
    pub explained: Option<String>,
}
enum Destination {
    Ordered(Arc<Ordered>),
    External(ParallelWrite),
    Load(PendingLoad),
}

impl InsertOperation<'_> {
    /// A borrowed batch cannot outlive the call or pass through an expression,
    /// ordering or storage writer. Report a missing target before making that choice.
    fn can_borrow_rows(&self, fields: &[Field], rows: &[Vec<Value>]) -> Result<bool> {
        let table = self.state.catalog.table(self.name)?;
        Ok(!table.has_generated()
            && self.shared.instance.path.is_none()
            && self.checks.is_none()
            && table.foreign().is_empty()
            && table.clustering().is_none()
            && self.state.table_storage(self.name)?.row_storage().is_some()
            && rows.iter().all(|row| {
                row.len() == fields.len()
                    && row.iter().zip(fields).all(|(v, f)| matches_column(v, f))
            }))
    }

    fn initial_load(
        &mut self,
        target: &InsertTarget,
    ) -> Result<Option<(PendingLoad, Arc<InsertGlobalState>)>> {
        if self.checks.is_some() {
            return Ok(None);
        }
        let Some(file) = self.shared.load_file(self.state, self.name, Some(target))? else {
            return Ok(None);
        };
        let table = self.state.catalog.table(self.name)?;
        file.start(target, table, self.shared.budget().memory).map(Some)
    }

    fn prepare(
        &mut self,
        target: &InsertTarget,
        conflict: bool,
        capture: bool,
    ) -> Result<(Arc<InsertGlobalState>, Destination)> {
        let shared = self.shared;
        let table = self.state.catalog.table(self.name)?;
        if &target.name != self.name
            || table.oid() != target.oid
            || table.columns() != target.fields.as_ref()
        {
            return Err(Error::invalid_input("insert target changed"));
        }
        let memory = shared.budget().memory;
        let ordered = if self.state.table_storage(self.name)?.row_storage().is_none() {
            let txn = shared.conn.txn.external_write(conflict)?;
            let storage = self.state.table_storage_arc(self.name)?;
            let defer = capture || self.checks.is_some() || !table.foreign().is_empty();
            if !defer && storage.supports_parallel_write() {
                let (pending, global) = ParallelWrite::bind(target, storage.create_writer(&txn)?)?;
                return Ok((global, Destination::External(pending)));
            }
            Ordered::new(memory, Some((storage, txn)), defer)
        } else if !capture
            && !conflict
            && let Some((load, global)) = self.initial_load(target)?
        {
            return Ok((global, Destination::Load(load)));
        } else {
            Ordered::new(memory, None, false)
        };
        let global = Arc::new(InsertGlobalState::new(target.clone(), ordered.clone()));
        Ok((global, Destination::Ordered(ordered)))
    }

    fn complete(
        &mut self,
        global: &InsertGlobalState,
        pending: Destination,
        conflict: Option<(brew_logical_planner::bind::Conflict, &Plan)>,
        capture: bool,
    ) -> Result<InsertOutcome> {
        let shared = self.shared;
        let query_context = self.query_context;
        query_context.cancel.check()?;
        let outcome = match pending {
            Destination::External(write) => {
                let count = usize::try_from(global.received())
                    .map_err(|_| Error::internal("Insert count overflow"))?;
                if count > 0 {
                    write.publish(global, &self.write_context(global.received()))?;
                    self.written()?;
                }
                InsertOutcome { count, written: Vec::new() }
            }
            Destination::Load(load) => {
                let count = load.publish(shared, self.state, global, &query_context.cancel)?;
                InsertOutcome { count, written: Vec::new() }
            }
            Destination::Ordered(ordered) => {
                let batch = ordered.take(global)?;
                if let Some((conflict, source)) = conflict {
                    let outcome = self.upsert(source, conflict, batch)?;
                    let oid = self.state.catalog.table(self.name)?.oid();
                    query_context.reads().record(brew_txn::ReadSetEntry::table(oid));
                    outcome
                } else {
                    InsertInput::Batches(batch).write(self, capture)?
                }
            }
        };
        Ok(outcome)
    }

    pub(crate) fn execute(
        &mut self,
        plan: &Plan,
        conflict: Option<brew_logical_planner::bind::Conflict>,
        capture: bool,
        analyze: bool,
    ) -> Result<ExecutedInsert> {
        let started = Instant::now();
        let shared = self.shared;
        let (query_context, seams, session) = self.place()?;
        let physical = brew_physical_planner::plan_physical(plan, plan.root())?;
        physical.admit_execution(true)?;
        let explained = analyze.then(|| physical.explain());
        let insert = physical
            .root()
            .node
            .downcast_ref::<brew_physical_planner::Insert>()
            .ok_or_else(|| Error::internal("missing physical Insert"))?;
        let memory = shared.budget().memory;
        let (global, pending) = self.prepare(&insert.target, conflict.is_some(), capture)?;
        let state: &DatabaseState = self.state;
        query_context.record_reads(
            plan,
            &state.catalog,
            session,
            brew_physical_planner::planner::ReadPurpose::Query,
        );
        let execution = query_context.execution(shared.budget(), session);
        let mut metrics = query_context.document(self.sql);
        let tables = query_context.table_resolver(state);
        let host = brew_physical_planner::scan_driver(plan, &tables).with_physical_plan(&physical);
        let compiled = if shared.config_snapshot().engine == COMPILED_ENGINE {
            match brew_exec_compiled::compile_insert(
                &physical,
                plan,
                Some(&host),
                &query_context.cancel,
                shared.qc_options(),
            ) {
                Ok(compiled) => Some(compiled),
                Err(refusal) => {
                    shared.refused(self.sql, &refusal);
                    None
                }
            }
        } else {
            None
        };
        let backend = if let Some(compiled) = compiled {
            let under = brew_exec_compiled::Under { execution, seams, host: &host };
            metrics.timing.physical_ns = nanos(started.elapsed());
            let (switches, report) = compiled.run_into(under, &global)?;
            shared.record_switches(switches);
            metrics.codegen.tier = Some(report.tier.to_owned());
            metrics.timing.lower_ns = nanos(report.plan);
            metrics.timing.qir_ns = nanos(report.generate);
            metrics.timing.backend_ns = nanos(report.compile);
            "compiled"
        } else {
            let report = Report::new();
            let ctx = brew_exec_vectorized::BuildContext::new(&tables, execution, seams, &report);
            let query = brew_exec_vectorized::build_insert(plan, &physical, global.clone(), ctx)?;
            metrics.timing.physical_ns = nanos(started.elapsed());
            if matches!(pending, Destination::Load(_)) {
                query.run_loading(&query_context.cancel, shared.budget().pool)?;
            } else {
                query.run(&query_context.cancel, shared.budget().pool)?;
            }
            drop(query);
            report.fill(&mut metrics);
            "vectorized"
        };
        let outcome =
            self.complete(&global, pending, conflict.map(|action| (action, plan)), capture)?;
        metrics.timing.total_ns = nanos(started.elapsed());
        metrics.timing.execute_ns =
            metrics.timing.total_ns.saturating_sub(metrics.timing.physical_ns);
        metrics.resource.peak_bytes = memory.peak();
        metrics.settings.memory_limit = memory.limit();
        metrics.settings.threads =
            u32::try_from(shared.budget().pool.threads()).unwrap_or(u32::MAX);
        let root = if let Some(root) = metrics.operators.iter_mut().find(|op| op.kind == "Insert") {
            root
        } else {
            let id = metrics.operators.iter().map(|op| op.id).max().map_or(0, |n| n + 1);
            for op in &mut metrics.operators {
                if op.parent.is_none() {
                    op.parent = Some(id);
                }
            }
            metrics.operators.push(Operator::new(id, 0, "Insert"));
            metrics.operators.last_mut().ok_or_else(|| Error::internal("missing insert metrics"))?
        };
        root.rows_in = global.received();
        root.rows_out = outcome.count as u64;
        root.detail = Some(format!("{} ({backend})", self.name.table));
        Ok(ExecutedInsert { outcome, metrics, explained })
    }
}

pub(crate) struct InsertOperation<'a> {
    pub shared: &'a Shared,
    pub state: &'a mut DatabaseState,
    pub name: &'a QualifiedName,
    pub returning: Option<&'a mut Plan>,
    pub projected: Option<crate::result::QueryResult>,
    pub checks: Option<&'a mut Checks>,
    pub sql: &'a str,
    pub query_context: &'a QueryContext<'a>,
    /// Only a statement with bound expressions needs a session snapshot.
    pub expressions: Option<(&'a Settings, &'a Session)>,
}
impl<'a> InsertOperation<'a> {
    pub(crate) fn place(&self) -> Result<(&'a QueryContext<'a>, &'a Settings, &'a Session)> {
        let (seams, session) =
            self.expressions.ok_or_else(|| Error::internal("Insert needs bound expressions"))?;
        Ok((self.query_context, seams, session))
    }
}
impl InsertOperation<'_> {
    fn check(&mut self, rows: &[Chunk]) -> Result<()> {
        let place = self.place()?;
        if let Some(checks) = self.checks.as_mut() {
            self.shared.check(self.sql, self.state, place, self.name, checks, rows)?;
        }
        Ok(())
    }
    fn foreign_keys(&self, rows: &[Chunk]) -> Result<()> {
        foreign::missing(self.state, self.name, rows)
    }
    fn project(&mut self, rows: &[Chunk]) -> Result<()> {
        if let Some(plan) = self.returning.take() {
            self.projected = Some(self.shared.project_returning(
                self.sql,
                self.state,
                self.place()?,
                self.name,
                rows.to_vec(),
                plan,
            )?);
        }
        Ok(())
    }
    fn write_context(&self, rows: u64) -> WriteContext<'_> {
        WriteContext {
            rows,
            max_threads: self.shared.budget().pool.threads(),
            cancel: &self.query_context.cancel,
        }
    }
    fn written(&mut self) -> Result<()> {
        self.state.catalog.table_appending(self.name)?;
        Ok(())
    }
}

impl Shared {
    /// Called under the instance writer lock. A checkpoint can rebind storage,
    /// so select the writer only after landing it and checking the current target.
    pub(crate) fn load_file(
        &self,
        state: &mut DatabaseState,
        name: &QualifiedName,
        existing: Option<&InsertTarget>,
    ) -> Result<Option<LoadFile>> {
        let Some(path) = self.instance.path.as_ref() else { return Ok(None) };
        if !self.instance.writable
            || self.conn.txn.transacting()
            || !name.catalog.eq_ignore_ascii_case(DEFAULT_CATALOG)
        {
            return Ok(None);
        }
        self.land_flight(state)?;
        if let Some(target) = existing {
            let (table, storage) = state.table_and_storage(name)?;
            if table.oid() != target.oid || table.columns() != target.fields.as_ref() {
                return Err(Error::invalid_input("insert target changed"));
            }
            if !table.foreign().is_empty()
                || !storage.rows().is_empty()
                || table.clustering().is_some_and(|c| c.parent().is_some())
            {
                return Ok(None);
            }
        } else if state.catalog.entry(name).is_ok() {
            // A view also owns its name. Leave IF NOT EXISTS and OR REPLACE
            // to the ordinary DDL path before opening a writer or running SQL.
            return Ok(None);
        }
        let store = crate::persisted_store();
        let existing_oid = existing.map(|target| target.oid);
        let Some(file) = LoadFile::candidate(store.clone(), path, state, name, existing_oid)?
        else {
            return Ok(None);
        };
        if existing.is_none() {
            self.conn.txn.creating(name)?;
        }
        // A logged CREATE/DROP must not replay over the new generation if
        // the process stops between the slot switch and statement settlement.
        // Only advance the anchor through the normal checkpoint protocol.
        if self.committed_journal().as_ref().is_some_and(|journal| journal.logged() != 0) {
            crate::persistence::persist_main(
                path,
                state,
                &self.instance.pages,
                &mut self.committed_journal(),
                false,
                &crate::persistence::Upkeep::of(&self.config_snapshot()),
            )?;
            if existing.is_none() {
                // CTAS is unlogged even if the refreshed file requires ordinary DDL.
                self.conn.txn.unlogged();
            }
            return LoadFile::candidate(store, path, state, name, existing_oid);
        }
        Ok(Some(file))
    }
}

/// The store, path and table selected under the state guard must also be
/// used to reopen the published snapshot. CTAS has no catalog entry yet.
pub(crate) struct LoadFile {
    store: Arc<dyn PersistedDatabaseStore>,
    path: PathBuf,
    name: QualifiedName,
    create_new_file: bool,
    existing_oid: Option<i64>,
}

impl LoadFile {
    fn candidate(
        store: Arc<dyn PersistedDatabaseStore>,
        path: &Path,
        state: &DatabaseState,
        name: &QualifiedName,
        existing_oid: Option<i64>,
    ) -> Result<Option<Self>> {
        let create_new_file = !path.exists()
            && state.catalog.stored_tables().all(|table| {
                table.name() == name || state.row_storage_by_oid(table.oid()).is_none()
            });
        if !create_new_file && !appendable(store.as_ref(), path, state, name)? {
            return Ok(None);
        }
        Ok(Some(Self {
            store,
            path: path.to_owned(),
            name: name.clone(),
            create_new_file,
            existing_oid,
        }))
    }

    pub(crate) fn start(
        self,
        target: &InsertTarget,
        table: &TableMeta,
        memory: &Memory,
    ) -> Result<(PendingLoad, Arc<InsertGlobalState>)> {
        if self.name != target.name
            || table.name() != &target.name
            || table.columns() != target.fields.as_ref()
            || self.existing_oid.is_some_and(|oid| oid != table.oid() || oid != target.oid)
        {
            return Err(Error::internal("load target changed"));
        }
        let spec = StreamWriteSpec {
            target: self.path.clone(),
            table_name: self.name.table.clone(),
            fields: target.fields.to_vec(),
            clustering: table.clustering().cloned(),
            constraints: crate::state::storage_constraints_of(table)?,
            memory_limit: memory.limit(),
            create_new_file: self.create_new_file,
        };
        let writer = self.store.open_load(spec)?;
        let Some(mut workers) = writer.workers() else {
            writer.abort();
            return Err(Error::internal("load writer did not provide workers"));
        };
        let keys = table.guards();
        if !keys.is_empty() || target.fields.iter().any(|f| f.not_null) {
            workers =
                Arc::new(CheckedWrite::new(target.clone(), workers, key_specs(&keys), memory));
        }
        let global = Arc::new(InsertGlobalState::new(target.clone(), workers.clone()));
        Ok((PendingLoad { writer: Some(writer), workers, file: self }, global))
    }

    fn reopen(&self) -> Result<Arc<dyn ColumnarSnapshot>> {
        self.store.open_catalog(&self.path, None)?.table(&self.name.table)
    }
}

pub(crate) struct PendingLoad {
    writer: Option<Box<dyn PersistedLoad>>,
    workers: Arc<dyn WriteWorkers>,
    file: LoadFile,
}

impl Drop for PendingLoad {
    fn drop(&mut self) {
        if let Some(writer) = self.writer.take() {
            writer.abort();
        }
    }
}

/// Prepare a private catalog before handing the writer to storage. Only the
/// snapshot selected by that writer may be installed in the live catalog.
struct LoadInstallation<'a> {
    shared: &'a Shared,
    target: &'a InsertTarget,
    file: &'a LoadFile,
    oid: i64,
    count: usize,
    next: DatabaseState,
    staged: bool,
}

impl<'a> LoadInstallation<'a> {
    fn prepare(
        shared: &'a Shared,
        state: &DatabaseState,
        file: &'a LoadFile,
        target: &'a InsertTarget,
        count: usize,
    ) -> Result<Self> {
        let name = &file.name;
        let mut next = state.clone();
        if let Some(oid) = file.existing_oid {
            let (table, storage) = state.table_and_storage(name)?;
            if table.oid() != oid
                || table.columns() != target.fields.as_ref()
                || !storage.rows().is_empty()
            {
                return Err(Error::invalid_input("insert target changed"));
            }
        } else {
            shared.conn.txn.creating(name)?;
            next.create_table_with(file.store.as_ref(), name.clone(), target.fields.to_vec())?;
        }
        // Resolve mutable storage while the writer can still abort. CTAS gets
        // its actual OID here, after the private catalog has stamped the table.
        let oid = next.table_mut(name)?.0.oid();
        Ok(Self { shared, target, file, oid, count, next, staged: false })
    }

    fn stage(&mut self, reader: Arc<dyn ColumnarSnapshot>) -> Result<()> {
        if self.staged {
            return Err(Error::internal("load staged more than one snapshot"));
        }
        if reader.table_name() != self.target.name.table
            || reader.row_count() != self.count
            || reader.fields() != self.target.fields.as_ref()
        {
            return Err(Error::internal("load snapshot differs from Insert input"));
        }
        self.next.row_storage_mut_by_oid(self.oid)?.commit_snapshot(reader)?;
        self.staged = true;
        Ok(())
    }

    /// Storage has consumed the writer. Never replay the source or abort a
    /// visible generation, even if its last durability barrier failed.
    fn install(mut self, state: &mut DatabaseState, publication: LoadPublication) -> Result<usize> {
        let sync = match publication {
            LoadPublication::Published => Ok(()),
            LoadPublication::SyncFailed(error) => {
                Err(Error::io(format!("load published but durability is uncertain ({error})")))
            }
            LoadPublication::Unknown(error) => {
                return Err(
                    self.require_reopen(format!("load publication outcome unknown ({error})"))
                );
            }
            LoadPublication::Reopen => {
                // Legacy writers have no staged snapshot. Retry only the lookup
                // through the original store while still holding the writer lock.
                let reader =
                    self.file.reopen().or_else(|_| self.file.reopen()).map_err(|error| {
                        self.require_reopen(format!(
                            "load published but reopening the snapshot failed ({error})"
                        ))
                    })?;
                self.stage(reader).map_err(|error| {
                    self.require_reopen(format!(
                        "load published but installing the snapshot failed ({error})"
                    ))
                })?;
                Ok(())
            }
        };
        if !self.staged {
            return Err(self.require_reopen("load published without staging a snapshot"));
        }
        std::mem::swap(state, &mut self.next);
        self.shared.conn.txn.unlogged();
        sync.map(|()| self.count)
    }

    fn require_reopen(&self, message: impl std::fmt::Display) -> Error {
        let error = Error::io(format!("{message}. Reopen the database before continuing"));
        let _ = self.shared.instance.load_error.set(error.clone());
        error
    }
}

impl Drop for LoadInstallation<'_> {
    fn drop(&mut self) {
        // Another connection may run after the caller catches an unwind.
        // Invalidate the instance before the state guard can be released.
        if std::thread::panicking() {
            self.require_reopen("load publication outcome unknown (installation interrupted)");
        }
    }
}

impl PendingLoad {
    pub(crate) fn publish(
        mut self,
        shared: &Shared,
        state: &mut DatabaseState,
        global: &InsertGlobalState,
        cancel: &brew_common::Cancel,
    ) -> Result<usize> {
        global.take(&self.workers)?;
        cancel.check()?;
        let ctx = WriteContext {
            rows: global.received(),
            max_threads: shared.budget().pool.threads(),
            cancel,
        };
        let count =
            usize::try_from(ctx.rows).map_err(|_| Error::internal("Insert count overflow"))?;
        let views = crate::persistence::views(&state.catalog, DEFAULT_CATALOG);
        let mut installation =
            LoadInstallation::prepare(shared, state, &self.file, global.target(), count)?;
        let writer = self.writer.take().ok_or_else(|| Error::internal("load already published"))?;
        #[cfg(test)]
        let writer = tests::inject(shared, writer);
        let publication = writer.finish(&ctx, views, &mut |reader| installation.stage(reader))?;
        installation.install(state, publication)
    }
}

/// Keep the abort guard until all producer borrows have ended and commit succeeds.
struct ParallelWrite {
    writer: PendingWriter,
    workers: Arc<dyn WriteWorkers>,
}

impl ParallelWrite {
    fn bind(
        target: &InsertTarget,
        writer: Box<dyn TableWriter>,
    ) -> Result<(Self, Arc<InsertGlobalState>)> {
        let writer = PendingWriter::Open(Some(writer));
        let workers = writer.workers()?;
        let global = Arc::new(InsertGlobalState::new(target.clone(), workers.clone()));
        Ok((Self { writer, workers }, global))
    }

    fn publish(mut self, global: &InsertGlobalState, ctx: &WriteContext<'_>) -> Result<()> {
        global.take(&self.workers)?;
        self.writer.publish(ctx)
    }
}

/// An empty table can validate keys as rows arrive. All workers share the
/// same set, including workers assigned disjoint source partitions.
#[derive(Debug)]
struct CheckedWrite {
    target: InsertTarget,
    workers: Arc<dyn WriteWorkers>,
    keys: Vec<KeySpec>,
    seen: Mutex<(Vec<Seen>, Reservation)>,
}

impl CheckedWrite {
    fn new(
        target: InsertTarget,
        workers: Arc<dyn WriteWorkers>,
        keys: Vec<KeySpec>,
        memory: &Memory,
    ) -> Self {
        let seen =
            Mutex::new((keys.iter().map(|_| Seen::default()).collect(), memory.reservation()));
        Self { target, workers, keys, seen }
    }
    fn check(&self, chunk: &Chunk) -> Result<()> {
        let target = &self.target;
        for (at, field) in target.fields.iter().enumerate().filter(|(_, f)| f.not_null) {
            let vector = chunk.column(at)?;
            let null = match vector.form() {
                Form::Dictionary | Form::Rle => (0..vector.len()).any(|row| vector.is_null_at(row)),
                _ => vector.validity().has_nulls(vector.len()),
            };
            if null {
                let row = (0..vector.len()).find(|&row| vector.is_null_at(row)).unwrap_or(0);
                let row = brew_storage::row_of(chunk, row)?;
                return Err(brew_catalog::null_in(&target.name, &field.name, &row));
            }
        }
        // Retain just the keys. Detect the duplicate while its row is still available,
        // so reporting it never requires evaluating an input expression a second time.
        if !self.keys.is_empty() {
            let mut seen = self.seen.lock().map_err(|_| Error::internal("poisoned insert keys"))?;
            let (sets, held) = &mut *seen;
            for (keys, spec) in sets.iter_mut().zip(&self.keys) {
                keys.absorb_stream(
                    chunk,
                    (&target.name.schema, &target.name.table),
                    spec,
                    &target.fields,
                    held,
                )?;
            }
        }
        Ok(())
    }
}

impl WriteWorkers for CheckedWrite {
    fn capabilities(&self) -> WriteCapabilities {
        self.workers.capabilities()
    }
    fn local(self: Arc<Self>) -> Box<dyn LocalTableWriter> {
        Box::new(CheckedWorker { writer: self.workers.clone().local(), checks: self })
    }
}

#[derive(Debug)]
struct CheckedWorker {
    checks: Arc<CheckedWrite>,
    writer: Box<dyn LocalTableWriter>,
}

impl LocalTableWriter for CheckedWorker {
    fn start_morsel(&mut self, index: u64) -> Result<()> {
        self.writer.start_morsel(index)
    }
    fn push(&mut self, chunk: Chunk) -> Result<()> {
        self.checks.check(&chunk)?;
        self.writer.push(chunk)
    }
    fn finish(self: Box<Self>) -> Result<()> {
        self.writer.finish()
    }
}

/// Complete input, taken exactly once after the driver releases its lease.
#[derive(Debug)]
pub(crate) struct InsertBatch {
    /// Evaluated rows in delivery order.
    pub chunks: Vec<Chunk>,
    held: Reservation,
    pending: Option<PendingWriter>,
    rows: usize,
}

impl InsertBatch {
    /// Retain the rows selected by ON CONFLICT before applying ordinary constraints.
    ///
    /// # Errors
    /// An external writer cannot revisit input it has already received.
    pub(crate) fn select(&mut self, chunks: Vec<Chunk>) -> Result<()> {
        if self.pending.is_some() {
            return Err(Error::internal("cannot select writer input twice"));
        }
        self.rows = chunks.iter().map(Chunk::len).sum();
        self.chunks = chunks;
        Ok(())
    }
}

/// One worker at a time delivers rows in order. It hands off the batch
/// after the final push, so the transaction never holds a lock per input chunk.
#[derive(Debug)]
struct Ordered {
    defer: bool,
    result: Mutex<Option<InsertBatch>>,
}

impl Ordered {
    fn new(
        memory: &Memory,
        external: Option<(Arc<dyn TableStorage>, TxnContext)>,
        defer: bool,
    ) -> Arc<Self> {
        let batch = InsertBatch {
            chunks: Vec::new(),
            held: memory.reservation(),
            rows: 0,
            pending: external.map(|(storage, txn)| PendingWriter::Lazy(storage, txn)),
        };
        Arc::new(Self { defer, result: Mutex::new(Some(batch)) })
    }

    fn take(self: &Arc<Self>, global: &InsertGlobalState) -> Result<InsertBatch> {
        global.take(&(self.clone() as Arc<dyn WriteWorkers>))?;
        self.result
            .lock()
            .map_err(|_| Error::internal("poisoned Insert batch"))?
            .take()
            .ok_or_else(|| Error::internal("missing Insert batch"))
    }
}

#[derive(Debug)]
struct OrderedWorker {
    owner: Arc<Ordered>,
    batch: Option<InsertBatch>,
}

impl WriteWorkers for Ordered {
    fn local(self: Arc<Self>) -> Box<dyn LocalTableWriter> {
        // Drain runs after combine. Continue the same batch and writer so
        // unmatched outer-join rows are part of the same atomic mutation.
        let batch = self.result.lock().ok().and_then(|mut slot| slot.take());
        Box::new(OrderedWorker { owner: self, batch })
    }
}

impl LocalTableWriter for OrderedWorker {
    fn push(&mut self, chunk: Chunk) -> Result<()> {
        let batch = self
            .batch
            .as_mut()
            .ok_or_else(|| Error::internal("ordered Insert worker already active"))?;
        batch.rows += chunk.len();
        if !self.owner.defer
            && let Some(writer) = &mut batch.pending
        {
            return writer.push(chunk);
        }
        batch.held.grow(chunk.footprint() as u64)?;
        batch.chunks.push(chunk.into_pages());
        Ok(())
    }

    fn finish(self: Box<Self>) -> Result<()> {
        let mut result =
            self.owner.result.lock().map_err(|_| Error::internal("poisoned Insert batch"))?;
        if result.is_some() || self.batch.is_none() {
            return Err(Error::internal("unexpected second ordered Insert worker"));
        }
        *result = self.batch;
        Ok(())
    }
}

/// Result of the physical write, before statement-level returning and commit.
#[derive(Debug)]
pub(crate) struct InsertOutcome {
    /// Affected rows.
    pub count: usize,
    /// Rows needed by RETURNING or a transition table.
    pub written: Vec<Chunk>,
}

/// Input to the transaction phase. Prepared rows can remain borrowed for its duration.
#[derive(Debug)]
pub(crate) enum InsertInput<'a> {
    /// The plan has evaluated the input, including any generated columns.
    Batches(InsertBatch),
    /// Rows retained after applying the conflict action.
    Selected(InsertBatch),
    /// Aligned, borrowed rows passing the same admission checks as direct binding.
    Typed(&'a [Vec<Value>]),
    /// Direct binding admits only row storage without CHECK, FK or generated columns.
    Rows(&'a [&'a [Value]]),
}

impl InsertInput<'_> {
    fn borrowed(
        env: &mut InsertOperation<'_>,
        capture: bool,
        rows: TableAppend<'_>,
        count: usize,
    ) -> Result<InsertOutcome> {
        if capture {
            return Err(Error::internal("borrowed Insert rows require direct projection"));
        }
        env.shared
            .conn
            .txn
            .prepare_append(env.state, env.name, rows)?
            .apply(env.state, env.shared.budget().pool.threads())?;
        Ok(InsertOutcome { count, written: Vec::new() })
    }

    /// Apply a sealed batch after all source borrows have ended.
    ///
    /// # Errors
    /// Constraint or storage failures are terminal. A writer consumed by finish
    /// owns cleanup of a failed publication.
    pub(crate) fn write(
        self,
        env: &mut InsertOperation<'_>,
        capture: bool,
    ) -> Result<InsertOutcome> {
        let (batch, selected) = match self {
            Self::Rows([row]) => {
                return Self::borrowed(env, capture, TableAppend::Single(row), 1);
            }
            Self::Rows(rows) => {
                let owned = rows.iter().map(|r| r.to_vec()).collect::<Vec<_>>();
                return Self::borrowed(env, capture, TableAppend::Rows(&owned), rows.len());
            }
            Self::Typed(rows) => {
                return Self::borrowed(env, capture, TableAppend::Rows(rows), rows.len());
            }
            Self::Batches(batch) => (batch, false),
            Self::Selected(batch) => (batch, true),
        };
        let mut pending = batch.pending;
        let chunks = batch.chunks;
        let count = batch.rows;
        if count == 0 {
            env.project(&[])?;
            return Ok(InsertOutcome { count, written: Vec::new() });
        }
        let written = if capture { chunks.clone() } else { Vec::new() };
        if !chunks.is_empty() {
            env.check(&chunks)?;
            env.foreign_keys(&chunks)?;
        }
        if let Some(ref mut writer) = pending {
            for chunk in chunks {
                writer.push(chunk)?;
            }
            env.project(&written)?;
            writer.publish(&env.write_context(count as u64))?;
            env.written()?;
        } else {
            let input =
                if selected { TableAppend::Selected(chunks) } else { TableAppend::Chunks(chunks) };
            let append = env.shared.conn.txn.prepare_append(env.state, env.name, input)?;
            env.project(append.chunks())?;
            append.apply(env.state, env.shared.budget().pool.threads())?;
        }
        Ok(InsertOutcome { count, written })
    }
}

/// An unpublished writer remains abortable through sink, combine, finalize and
/// cancellation. Consuming finish transfers cleanup responsibility to the writer.
#[derive(Debug)]
enum PendingWriter {
    Lazy(Arc<dyn TableStorage>, TxnContext),
    Open(Option<Box<dyn TableWriter>>),
}

impl PendingWriter {
    fn workers(&self) -> Result<Arc<dyn WriteWorkers>> {
        match self {
            Self::Open(Some(writer)) => writer.workers(),
            _ => None,
        }
        .ok_or_else(|| Error::internal("writer did not provide its advertised workers"))
    }

    fn push(&mut self, chunk: Chunk) -> Result<()> {
        if let Self::Lazy(storage, txn) = self {
            *self = Self::Open(Some(storage.create_writer(txn)?));
        }
        let Self::Open(Some(writer)) = self else {
            return Err(Error::internal("missing table writer"));
        };
        let expected = chunk.len() as u64;
        if writer.append_owned(chunk)? != expected {
            return Err(Error::internal("incomplete table write"));
        }
        Ok(())
    }

    fn publish(&mut self, ctx: &WriteContext<'_>) -> Result<()> {
        ctx.cancel.check()?;
        let Self::Open(writer) = self else {
            return Err(Error::internal("empty writer"));
        };
        let writer = writer.take().ok_or_else(|| Error::internal("writer already published"))?;
        let result = writer.finish_with_result(ctx)?;
        if result.rows != ctx.rows {
            return Err(Error::internal("published row count differs from Insert input"));
        }
        Ok(())
    }
}

impl Drop for PendingWriter {
    fn drop(&mut self) {
        if let Self::Open(writer) = self
            && let Some(writer) = writer.take()
        {
            let _ = writer.abort();
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use brew_common::LogicalType;
    use brew_pipeline::{Lease, Sink};

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Fault {
        Install,
        Sync,
        Legacy,
        DuplicateSnapshot,
        MissingSnapshot,
        Reopen,
        Unknown,
        UnknownBeforeSwitch,
        Unwind,
        Exit,
    }

    #[derive(Debug)]
    struct Injected {
        inner: Box<dyn PersistedLoad>,
        fault: Fault,
        path: PathBuf,
    }

    pub(super) fn inject(shared: &Shared, inner: Box<dyn PersistedLoad>) -> Box<dyn PersistedLoad> {
        match shared.instance.load_fault.lock().unwrap().take() {
            Some(fault) => {
                Box::new(Injected { inner, fault, path: shared.instance.path.clone().unwrap() })
            }
            None => inner,
        }
    }

    impl PersistedLoad for Injected {
        fn workers(&self) -> Option<Arc<dyn WriteWorkers>> {
            self.inner.workers()
        }

        fn finish(
            self: Box<Self>,
            ctx: &WriteContext<'_>,
            views: Vec<brew_storage::persisted::ViewEntry>,
            stage: &mut dyn FnMut(Arc<dyn ColumnarSnapshot>) -> Result<()>,
        ) -> Result<LoadPublication> {
            let fault = self.fault;
            let published = self.inner.finish(ctx, views, &mut |reader| {
                if fault == Fault::DuplicateSnapshot {
                    stage(reader.clone())?;
                }
                if !matches!(fault, Fault::Reopen | Fault::Legacy | Fault::MissingSnapshot) {
                    stage(reader)?;
                }
                if matches!(fault, Fault::Install | Fault::UnknownBeforeSwitch) {
                    return Err(Error::io("injected installation failure"));
                }
                Ok(())
            });
            if fault == Fault::UnknownBeforeSwitch {
                return Ok(LoadPublication::Unknown(published.unwrap_err()));
            }
            let published = published?;
            assert!(matches!(published, LoadPublication::Published));
            match fault {
                Fault::Install | Fault::DuplicateSnapshot => {
                    panic!("a refused installation was published")
                }
                Fault::Sync => Ok(LoadPublication::SyncFailed(Error::io("injected sync failure"))),
                Fault::Legacy => Ok(LoadPublication::Reopen),
                Fault::MissingSnapshot => Ok(LoadPublication::Published),
                Fault::Unknown => Ok(LoadPublication::Unknown(Error::io("injected read failure"))),
                Fault::Reopen => {
                    std::fs::rename(&self.path, self.path.with_extension("away"))?;
                    Ok(LoadPublication::Reopen)
                }
                Fault::Exit => std::process::exit(73),
                Fault::Unwind => panic!("interrupted after publication"),
                Fault::UnknownBeforeSwitch => unreachable!(),
            }
        }

        fn abort(self: Box<Self>) {
            panic!("abort after ownership transferred to finish")
        }
    }

    fn load_path(tag: &str) -> PathBuf {
        let path = std::env::temp_dir().join(format!("brew-a10-{tag}-{}.brew", std::process::id()));
        let _ = std::fs::remove_file(&path);
        path
    }

    fn database(path: &Path) -> Result<crate::Database> {
        crate::Database::open_with(
            path.to_str().unwrap(),
            crate::Config::default().with_threads(1)?,
        )
    }

    fn setup(db: &crate::Database, insert: bool) -> Result<&'static str> {
        db.execute("CREATE TABLE old AS SELECT 42 AS i")?;
        db.execute("CREATE SEQUENCE s")?;
        db.execute("CHECKPOINT")?;
        if insert {
            db.execute("CREATE TABLE d (i BIGINT PRIMARY KEY DEFAULT 99)")?;
            Ok("INSERT INTO d SELECT nextval('s') FROM range(3)")
        } else {
            Ok("CREATE TABLE d AS SELECT nextval('s') AS i FROM range(3)")
        }
    }

    fn check_loaded(db: &crate::Database, insert: bool, published: bool) -> Result<()> {
        let reader = db.connect();
        assert_eq!(reader.value("SELECT i FROM old")?, Value::Integer(42));
        if published {
            assert_eq!(reader.value("SELECT count(*) FROM d")?, Value::BigInt(3));
            assert_eq!(db.value("SELECT sum(i) FROM d")?, Value::HugeInt(6));
            let state = db.shared.read();
            assert_eq!(state.catalog.sequences().next().unwrap().counter().uses(), 3);
            if insert {
                let table = state.catalog.table(&target().name)?;
                assert_eq!(table.default(0), Some("99"));
                assert_eq!(table.guards().len(), 1);
            }
        } else if insert {
            assert_eq!(reader.value("SELECT count(*) FROM d")?, Value::BigInt(0));
        } else {
            assert!(reader.value("SELECT count(*) FROM d").is_err());
        }
        Ok(())
    }

    #[test]
    fn initial_load_publication_failures_never_replay_the_source() -> Result<()> {
        for insert in [true, false] {
            for (fault, expected) in [
                (None, None),
                (Some(Fault::Legacy), None),
                (Some(Fault::Install), Some("injected installation")),
                (Some(Fault::DuplicateSnapshot), Some("staged more than one snapshot")),
                (Some(Fault::Sync), Some("durability is uncertain")),
                (Some(Fault::MissingSnapshot), Some("published without staging a snapshot")),
                (Some(Fault::Reopen), Some("reopening the snapshot failed")),
                (Some(Fault::Unknown), Some("outcome unknown")),
            ] {
                let path = load_path(&format!("fault-{insert}-{fault:?}"));
                let db = database(&path)?;
                let sql = setup(&db, insert)?;
                *db.shared.instance.load_fault.lock().unwrap() = fault;
                let result = db.execute(sql);
                assert!(db.shared.instance.load_fault.lock().unwrap().is_none(), "{sql}");
                let published = !matches!(fault, Some(Fault::Install | Fault::DuplicateSnapshot));
                if let Some(expected) = expected {
                    let error = result.unwrap_err();
                    assert!(error.message().contains(expected), "{sql} {error}");
                } else {
                    result?;
                }
                let state = db.shared.read();
                assert_eq!(state.catalog.sequences().next().unwrap().counter().uses(), 3);
                drop(state);
                if matches!(fault, Some(Fault::Reopen | Fault::Unknown | Fault::MissingSnapshot)) {
                    if fault == Some(Fault::Reopen) {
                        std::fs::rename(path.with_extension("away"), &path)?;
                    }
                    assert!(db.connect().value("SELECT count(*) FROM d").is_err());
                    assert!(db.execute("CHECKPOINT").is_err());
                    assert!(db.table_len("old").is_err());
                    assert!(db.connect().load_target(&["old"]).is_err());
                    assert!(db.execute("INSERT INTO old VALUES (77)").is_err());
                    assert!(db.close().is_err());
                } else {
                    check_loaded(&db, insert, published)?;
                    db.execute("CHECKPOINT")?;
                    db.close()?;
                }
                for _ in 0..2 {
                    let reopened = database(&path)?;
                    check_loaded(&reopened, insert, published)?;
                    reopened.close()?;
                }
                std::fs::remove_file(path)?;
            }
        }
        Ok(())
    }

    #[test]
    fn initial_load_unwind_blocks_stale_reads_and_shutdown_writes() -> Result<()> {
        for insert in [true, false] {
            let path = load_path(&format!("unwind-{insert}"));
            let db = database(&path)?;
            let sql = setup(&db, insert)?;
            let reader = db.connect();
            let writer = db.connect();
            *db.shared.instance.load_fault.lock().unwrap() = Some(Fault::Unwind);
            let panic = std::thread::spawn(move || writer.execute(sql)).join().unwrap_err();
            assert_eq!(panic.downcast_ref::<&str>(), Some(&"interrupted after publication"));
            let published = brew_storage_cask::Catalog::open(&path)?.filed("d").unwrap();
            let error = reader.value("SELECT i FROM old").unwrap_err();
            assert!(error.message().contains("outcome unknown"), "{error}");
            assert!(reader.execute("CHECKPOINT").is_err());
            drop(reader);
            assert!(db.close().is_err());
            assert_eq!(brew_storage_cask::Catalog::open(&path)?.filed("d"), Some(published));
            let reopened = database(&path)?;
            check_loaded(&reopened, insert, true)?;
            reopened.close()?;
            std::fs::remove_file(path)?;
        }
        Ok(())
    }

    #[test]
    fn initial_load_unknown_blocks_existing_catalog_readers_on_either_outcome() -> Result<()> {
        for insert in [true, false] {
            for fault in [Fault::UnknownBeforeSwitch, Fault::Unknown] {
                let path = load_path(&format!("reader-{insert}-{fault:?}"));
                let db = database(&path)?;
                let sql = setup(&db, insert)?;
                let reader = db.connect();
                let prepared = reader.prepare("SELECT i FROM old")?;
                let undescribed = reader.prepare("SELECT * FROM old")?;
                prepared.describe(&[])?;
                reader.execute("BEGIN")?;
                assert_eq!(reader.value("SELECT i FROM old")?, Value::Integer(42));
                *db.shared.instance.load_fault.lock().unwrap() = Some(fault);
                let error = db.execute(sql).unwrap_err();
                assert!(error.message().contains("outcome unknown"), "{error}");
                assert!(error.message().contains("Reopen the database"));
                for failure in [
                    reader.query("SELECT * FROM old").err(),
                    reader.prepare("SELECT * FROM old").err(),
                    prepared.execute(&[]).err(),
                    prepared.describe(&[]).err(),
                    undescribed.describe(&[]).err(),
                    db.catalog_snapshot_manager().err(),
                    db.setting("cluster_by").err(),
                    db.try_table_names().err(),
                    db.try_with_catalog(|_| panic!("read stale catalog")).err(),
                    db.try_with_catalog_mut(|_| panic!("changed stale catalog")).err(),
                ] {
                    assert_eq!(failure.unwrap().message(), error.message());
                }
                check_legacy_catalog_access(&db, error.message());
                drop(prepared);
                drop(undescribed);
                drop(reader);
                assert!(db.close().is_err());
                let reopened = database(&path)?;
                check_loaded(&reopened, insert, fault == Fault::Unknown)?;
                assert_eq!(reopened.try_table_names()?, reopened.table_names());
                assert_eq!(
                    reopened.try_table_names()?.contains(&"d".to_string()),
                    insert || fault == Fault::Unknown
                );
                reopened.close()?;
                std::fs::remove_file(path)?;
            }
        }
        Ok(())
    }

    fn check_legacy_catalog_access(db: &crate::Database, message: &str) {
        use std::panic::{AssertUnwindSafe, catch_unwind};
        let mut calls = 0;
        for result in [
            catch_unwind(AssertUnwindSafe(|| db.with_catalog(|_| calls += 1))),
            catch_unwind(AssertUnwindSafe(|| db.with_catalog_mut(|_| calls += 1))),
            catch_unwind(AssertUnwindSafe(|| drop(db.table_names()))),
        ] {
            let panic = result.unwrap_err();
            assert_eq!(panic.downcast_ref::<String>().unwrap(), message);
        }
        assert_eq!(calls, 0);
        assert!(db.shared.instance.writer.try_lock().is_ok());
    }

    #[test]
    fn initial_load_invalidation_prevents_a_pending_implicit_commit() -> Result<()> {
        let path = load_path("implicit");
        let db = database(&path)?;
        let sql = setup(&db, false)?;
        let other = db.connect();
        let old = QualifiedName::new("memory", "main", "old");
        let revision = db.shared.read().catalog.table(&old)?.revision();
        let result = db.shared.atomically(|| {
            let update = db.execute("UPDATE old SET i = 99")?;
            assert_eq!(db.value("SELECT i FROM old")?, Value::Integer(99));
            *db.shared.instance.load_fault.lock().unwrap() = Some(Fault::Unknown);
            let error = other.execute(sql).unwrap_err();
            assert!(error.message().contains("outcome unknown"));
            Ok(update)
        });
        assert!(result.unwrap_err().message().contains("Reopen the database"));
        assert_eq!(db.shared.read().catalog.table(&old)?.revision(), revision);
        drop(other);
        assert!(db.close().is_err());
        let reopened = database(&path)?;
        check_loaded(&reopened, false, true)?;
        reopened.close()?;
        std::fs::remove_file(path)?;
        Ok(())
    }

    #[test]
    fn initial_load_preserves_reader_snapshot_and_covers_only_pending_wal() -> Result<()> {
        for insert in [true, false] {
            for logged in [false, true] {
                let path = load_path(&format!("anchor-{insert}-{logged}"));
                let db = database(&path)?;
                let sql = setup(&db, insert)?;
                if logged && !insert {
                    db.execute("CREATE VIEW kept AS SELECT i FROM old")?;
                }
                if !logged {
                    db.execute("CHECKPOINT")?;
                }
                let before = brew_storage_cask::Catalog::open(&path)?;
                let (payload, cut) = {
                    let journal = db.shared.committed_journal();
                    let journal = journal.as_ref().unwrap();
                    (journal.logged(), journal.anchor().durable)
                };
                assert_eq!(payload > 0, logged);
                assert_eq!(before.log_anchor().unwrap().durable < cut, logged);
                let reader = db.connect();
                reader.execute("BEGIN")?;
                assert_eq!(reader.value("SELECT i FROM old")?, Value::Integer(42));
                db.connect().execute(sql)?;
                let after = brew_storage_cask::Catalog::open(&path)?;
                assert_eq!(after.log_anchor().unwrap().durable, cut);
                assert_eq!(after.filed("old"), before.filed("old"));
                assert_ne!(after.filed("d"), before.filed("d"));
                {
                    let state = db.shared.read();
                    let rows = state.row_storage(&target().name)?.rows();
                    assert_eq!(rows.stored().unwrap().filed(), after.filed("d"));
                }
                if insert {
                    assert_eq!(reader.value("SELECT count(*) FROM d")?, Value::BigInt(0));
                } else {
                    assert!(reader.query("SELECT * FROM d").is_err());
                }
                reader.execute("ROLLBACK")?;
                assert_eq!(reader.value("SELECT sum(i) FROM d")?, Value::HugeInt(6));
                drop(reader);
                drop(before);
                drop(after);
                db.close()?;
                let reopened = database(&path)?;
                check_loaded(&reopened, insert, true)?;
                if logged && !insert {
                    assert_eq!(reopened.value("SELECT i FROM kept")?, Value::Integer(42));
                }
                reopened.close()?;
                std::fs::remove_file(path)?;
            }
        }
        Ok(())
    }

    #[test]
    fn restart_between_load_publication_and_installation() -> Result<()> {
        const CHILD: &str = "BREW_TEST_A10_CRASH_FILE";
        if let Some(path) = std::env::var_os(CHILD) {
            let db = database(Path::new(&path))?;
            let sql = setup(&db, std::env::var_os("BREW_TEST_A10_INSERT").is_some())?;
            *db.shared.instance.load_fault.lock().unwrap() = Some(Fault::Exit);
            db.execute(sql)?;
            panic!("load bypassed the publication hook");
        }
        for insert in [true, false] {
            let path = load_path(&format!("exit-{insert}"));
            let mut child = std::process::Command::new(std::env::current_exe()?);
            child
                .args([
                    "--exact",
                    "insert::tests::restart_between_load_publication_and_installation",
                ])
                .env(CHILD, &path);
            if insert {
                child.env("BREW_TEST_A10_INSERT", "1");
            }
            assert_eq!(child.status()?.code(), Some(73));
            for _ in 0..2 {
                let reopened = database(&path)?;
                check_loaded(&reopened, insert, true)?;
                reopened.execute("CHECKPOINT")?;
                reopened.close()?;
            }
            std::fs::remove_file(path)?;
        }
        Ok(())
    }

    #[test]
    fn initial_load_respects_views_and_concurrent_ddl() -> Result<()> {
        let path = load_path("ddl");
        let db = database(&path)?;
        db.execute("CREATE VIEW v AS SELECT 42 AS i")?;
        db.execute("CREATE SEQUENCE s")?;
        db.execute("CREATE TABLE IF NOT EXISTS v AS SELECT nextval('s') AS i")?;
        assert!(db.execute("CREATE TABLE v AS SELECT nextval('s') AS i").is_err());
        let other = db.connect();
        other.execute("BEGIN")?;
        other.execute("CREATE TABLE d(i BIGINT)")?;
        assert!(db.execute("CREATE TABLE d AS SELECT nextval('s') AS i").is_err());
        other.execute("ROLLBACK")?;
        drop(other);
        assert_eq!(db.value("SELECT nextval('s')")?, Value::BigInt(1));
        db.close()?;
        let db = database(&path)?;
        assert_eq!(db.value("SELECT i FROM v")?, Value::Integer(42));
        assert!(db.query("SELECT * FROM d").is_err());
        db.close()?;
        std::fs::remove_file(path)?;
        Ok(())
    }

    fn target() -> InsertTarget {
        InsertTarget {
            name: QualifiedName::new("memory", "main", "d"),
            oid: 1,
            fields: vec![Field::new("i", LogicalType::Integer)].into(),
        }
    }

    fn chunk(i: i32) -> Chunk {
        Chunk::new(vec![Vector::from_values(LogicalType::Integer, &[Value::Integer(i)]).unwrap()])
            .unwrap()
    }

    #[test]
    fn an_initial_load_rejects_a_stale_target_oid_before_opening_the_writer() -> Result<()> {
        let path = load_path("stale");
        let db = database(&path)?;
        db.execute("CREATE TABLE d(i INTEGER)")?;
        let writer = db.shared.writing();
        let mut state = db.shared.write();
        let mut target = target();
        target.oid = state.catalog.table(&target.name)?.oid();
        let file = db.shared.load_file(&mut state, &target.name, Some(&target))?.unwrap();
        target.oid += 1;
        let table = state.catalog.table(&target.name)?;
        let Err(error) = file.start(&target, table, &Memory::unlimited()) else {
            panic!("opened a writer for a stale target");
        };
        assert_eq!(error.message(), "load target changed");
        drop(state);
        drop(writer);
        db.close()?;
        std::fs::remove_file(path)?;
        Ok(())
    }

    #[test]
    fn an_initial_load_rejects_the_same_table_name_in_another_schema() {
        let mut target = target();
        let file = LoadFile {
            store: Arc::new(brew_storage_cask::CaskStore::new()),
            path: PathBuf::new(),
            name: target.name.clone(),
            create_new_file: true,
            existing_oid: None,
        };
        let table = TableMeta::new(target.name.clone(), target.fields.to_vec()).unwrap();
        target.name.schema = "another".into();
        let Err(error) = file.start(&target, &table, &Memory::unlimited()) else {
            panic!("opened a writer for a different target");
        };
        assert_eq!(error.message(), "load target changed");
    }

    fn seal_one(
        file: LoadFile,
        target: &InsertTarget,
    ) -> Result<(PendingLoad, Arc<InsertGlobalState>)> {
        let table = TableMeta::new(target.name.clone(), target.fields.to_vec())?;
        let (load, global) = file.start(target, &table, &Memory::unlimited())?;
        let lease = Lease::alone();
        global.prepare(&lease)?;
        let mut local = global.local();
        global.sink(&chunk(42), &mut local)?;
        global.combine(local)?;
        global.finalize(&lease)?;
        assert_eq!(global.received(), 1);
        Ok((load, global))
    }

    #[test]
    fn initial_load_rechecks_waiting_catalog_calls_after_the_file_switch() -> Result<()> {
        let path = load_path("waiting");
        let db = database(&path)?;
        let target = target();
        let reader = crate::Database { shared: db.shared.another() };
        let editor = crate::Database { shared: db.shared.another() };
        let ready = std::sync::Barrier::new(3);
        std::thread::scope(|threads| -> Result<()> {
            let writer = db.shared.writing();
            let mut state = db.shared.write();
            let file = db.shared.load_file(&mut state, &target.name, None)?.unwrap();
            let (load, global) = seal_one(file, &target)?;
            let read = threads.spawn(|| {
                ready.wait();
                reader.try_with_catalog(|_| panic!("read stale catalog"))
            });
            let edit = threads.spawn(|| {
                ready.wait();
                editor.try_with_catalog_mut(|_| panic!("changed stale catalog"))
            });
            ready.wait();
            *db.shared.instance.load_fault.lock().unwrap() = Some(Fault::Unknown);
            let error = load
                .publish(&db.shared, &mut state, &global, &brew_common::Cancel::new())
                .unwrap_err();
            drop(state);
            drop(writer);
            assert!(error.message().contains("outcome unknown"));
            assert_eq!(read.join().unwrap().unwrap_err().message(), error.message());
            assert_eq!(edit.join().unwrap().unwrap_err().message(), error.message());
            Ok(())
        })?;
        drop(reader);
        drop(editor);
        assert!(db.close().is_err());
        let reopened = database(&path)?;
        assert_eq!(reopened.value("SELECT i FROM d")?, Value::Integer(42));
        reopened.close()?;
        std::fs::remove_file(path)?;
        Ok(())
    }

    #[test]
    fn a_sealed_load_can_abort_but_a_reopen_error_does_not_unpublish_it() -> Result<()> {
        use brew_common::Cancel;
        use brew_storage_cask::CaskStore;

        let path =
            std::env::temp_dir().join(format!("brew-load-publication-{}.brew", std::process::id()));
        let moved = path.with_extension("unavailable");
        let _ = std::fs::remove_file(&path);
        let _ = std::fs::remove_file(&moved);
        let target = target();
        let state = DatabaseState::new();
        let db = crate::Database::open(path.to_str().unwrap())?;
        let shared = &db.shared;
        let store = Arc::new(CaskStore::new());
        let seal = || -> Result<_> {
            let file =
                LoadFile::candidate(store.clone(), &path, &state, &target.name, None)?.unwrap();
            let (load, global) = seal_one(file, &target)?;
            assert!(!path.exists(), "sealing must not publish the target");
            Ok((load, global))
        };
        let (load, global) = seal()?;
        let cancel = Cancel::new();
        cancel.cancel();
        assert!(load.publish(shared, &mut shared.write(), &global, &cancel).is_err());
        drop(global);
        assert!(!path.exists());

        let (load, global) = seal()?;
        let published =
            LoadFile::candidate(store.clone(), &path, &state, &target.name, None)?.unwrap();
        assert_eq!(load.publish(shared, &mut shared.write(), &global, &Cancel::new())?, 1);
        drop(global);
        std::fs::rename(&path, &moved).unwrap();
        assert!(published.reopen().is_err());
        assert_eq!(db.value("SELECT i FROM d")?, Value::Integer(42));
        std::fs::rename(&moved, &path).unwrap();
        let snapshot = published.reopen()?;
        assert_eq!(snapshot.row_count(), 1);
        assert_eq!(snapshot.table_name(), target.name.table);
        drop(snapshot);
        drop(db);
        std::fs::remove_file(path).unwrap();
        Ok(())
    }

    #[test]
    fn concurrent_executions_seal_and_release_only_their_own_rows() {
        let target = target();
        let memory = Memory::unlimited();
        std::thread::scope(|threads| {
            for value in 0..4 {
                let memory = &memory;
                let target = target.clone();
                threads.spawn(move || {
                    let ordered = Ordered::new(memory, None, false);
                    let state = InsertGlobalState::new(target, ordered.clone());
                    let lease = Lease::alone();
                    state.prepare(&lease).unwrap();
                    assert!(state.prepare(&lease).is_err());
                    let mut local = state.local();
                    state.sink(&chunk(value), &mut local).unwrap();
                    assert!(state.finalize(&lease).is_err());
                    state.combine(local).unwrap();
                    assert!(ordered.take(&state).is_err());
                    state.finalize(&lease).unwrap();
                    assert!(Ordered::new(memory, None, false).take(&state).is_err());
                    let batch = ordered.take(&state).unwrap();
                    assert_eq!(batch.chunks[0].value_at(0, 0), Value::Integer(value));
                    assert!(ordered.take(&state).is_err());
                    assert!(state.finalize(&lease).is_err());
                });
            }
        });
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn exceeding_the_budget_releases_the_unpublished_prefix() {
        let first = chunk(1);
        let memory = Memory::with_limit(first.footprint() as u64);
        let ordered = Ordered::new(&memory, None, false);
        let state = InsertGlobalState::new(target(), ordered.clone());
        state.prepare(&Lease::alone()).unwrap();
        let mut local = state.local();
        state.sink(&first, &mut local).unwrap();
        assert!(state.sink(&chunk(2), &mut local).is_err());
        drop(local);
        assert_eq!(memory.used(), 0);
        assert!(ordered.take(&state).is_err());
    }
}
