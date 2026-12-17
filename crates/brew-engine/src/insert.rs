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
use brew_catalog::{DEFAULT_CATALOG, Key, QualifiedName};
use brew_common::{
    Clustering, Error, Field, Memory, Reservation, Result, Session, Value,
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
    persisted::{ColumnarSnapshot, Constraints, PersistedDatabaseStore, StreamWriteSpec},
};
use brew_txn::TableAppend;
use brew_vector::{Chunk, Form, VECTOR_SIZE, Vector};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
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
        let shared = self.shared;
        let Some(path) = shared.instance.path.as_ref() else { return Ok(None) };
        if !shared.instance.writable
            || shared.conn.txn.transacting()
            || !self.name.catalog.eq_ignore_ascii_case(DEFAULT_CATALOG)
            || self.checks.is_some()
            || !self.state.catalog.table(self.name)?.foreign().is_empty()
        {
            return Ok(None);
        }
        shared.land_flight(self.state)?;
        let (table, storage) = self.state.table_and_storage(self.name)?;
        if !storage.rows().is_empty() || table.clustering().is_some_and(|c| c.parent().is_some()) {
            return Ok(None);
        }
        let Some(file) =
            LoadFile::candidate(crate::persisted_store(), path, self.state, self.name)?
        else {
            return Ok(None);
        };
        file.start(target, table.clustering().cloned(), &table.guards(), shared.budget().memory)
            .map(Some)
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
                let (pending, global) =
                    ParallelWrite::bind(target, storage.create_writer(&txn)?, None)?;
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
        conflict: Option<brew_logical_planner::bind::Conflict>,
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
                let file = load.publish(global, &self.write_context(global.received()))?;
                shared.conn.txn.unlogged();
                let reader = file.reopen()?;
                let count = reader.row_count();
                self.state.row_storage_mut(self.name)?.commit_snapshot(reader)?;
                InsertOutcome { count, written: Vec::new() }
            }
            Destination::Ordered(ordered) => {
                let batch = ordered.take(global)?;
                if let Some(conflict) = conflict {
                    let (count, written) = shared.upsert(
                        self.sql,
                        self.state,
                        self.place()?,
                        self.name,
                        (conflict, self.checks.as_deref_mut()),
                        batch,
                    )?;
                    let oid = self.state.catalog.table(self.name)?.oid();
                    query_context.reads().record(brew_txn::ReadSetEntry::table(oid));
                    shared.conn.txn.opaque(oid);
                    InsertOutcome { count, written }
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
        let host = brew_exec_vectorized::scan_driver(plan, &tables);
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
            let mut total = shared.instance.switches.lock().unwrap_or_else(PoisonError::into_inner);
            total.result += switches.result;
            total.aggregate += switches.aggregate;
            total.build += switches.build;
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
        let outcome = self.complete(&global, pending, conflict, capture)?;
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
    fn place(&self) -> Result<(&'a QueryContext<'a>, &'a Settings, &'a Session)> {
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

fn key_constraints(keys: &[Key]) -> Result<Constraints> {
    let mut stored = Constraints::default();
    for key in keys {
        let columns = key
            .columns
            .iter()
            .map(|&column| u16::try_from(column))
            .collect::<std::result::Result<Vec<u16>, _>>()
            .map_err(|_| Error::internal("a key over a column past what a file can name"))?;
        stored.keys.push((columns, key.primary));
    }
    Ok(stored)
}

/// The store, path and table selected under the state guard must also be
/// used to reopen the published snapshot. CTAS has no catalog entry yet.
pub(crate) struct LoadFile {
    store: Arc<dyn PersistedDatabaseStore>,
    path: PathBuf,
    name: QualifiedName,
    create_new_file: bool,
}

impl LoadFile {
    pub(crate) fn candidate(
        store: Arc<dyn PersistedDatabaseStore>,
        path: &Path,
        state: &DatabaseState,
        name: &QualifiedName,
    ) -> Result<Option<Self>> {
        let create_new_file = !path.exists()
            && state.catalog.stored_tables().all(|table| {
                table.name() == name || state.row_storage_by_oid(table.oid()).is_none()
            });
        if !create_new_file && !appendable(store.as_ref(), path, state, name)? {
            return Ok(None);
        }
        Ok(Some(Self { store, path: path.to_owned(), name: name.clone(), create_new_file }))
    }

    pub(crate) fn start(
        self,
        target: &InsertTarget,
        clustering: Option<Clustering>,
        keys: &[Key],
        memory: &Memory,
    ) -> Result<(PendingLoad, Arc<InsertGlobalState>)> {
        if self.name != target.name {
            return Err(Error::internal("load target changed"));
        }
        let spec = StreamWriteSpec {
            target: self.path.clone(),
            table_name: self.name.table.clone(),
            fields: target.fields.to_vec(),
            clustering,
            constraints: key_constraints(keys)?,
            memory_limit: memory.limit(),
            create_new_file: self.create_new_file,
        };
        let writer = self.store.open_stream_writer(spec)?;
        let (write, global) = ParallelWrite::bind(target, writer, Some((keys, memory)))?;
        Ok((PendingLoad { write, file: self }, global))
    }

    pub(crate) fn reopen(&self) -> Result<Arc<dyn ColumnarSnapshot>> {
        self.store.open_catalog(&self.path, None)?.table(&self.name.table)
    }
}

pub(crate) struct PendingLoad {
    write: ParallelWrite,
    file: LoadFile,
}

impl PendingLoad {
    /// Once the writer succeeds there is nothing left to abort, even when
    /// installing the snapshot in the in-memory catalog subsequently fails.
    pub(crate) fn publish(
        self,
        global: &InsertGlobalState,
        ctx: &WriteContext<'_>,
    ) -> Result<LoadFile> {
        self.write.publish(global, ctx)?;
        Ok(self.file)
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
        checks: Option<(&[Key], &Memory)>,
    ) -> Result<(Self, Arc<InsertGlobalState>)> {
        let writer = PendingWriter::Open(Some(writer));
        let mut workers = writer.workers()?;
        if let Some((keys, memory)) = checks
            && (!keys.is_empty() || target.fields.iter().any(|f| f.not_null))
        {
            workers = Arc::new(CheckedWrite::new(target.clone(), workers, key_specs(keys), memory));
        }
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
mod tests {
    use super::*;
    use brew_common::LogicalType;
    use brew_pipeline::{Lease, Sink};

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
    fn an_initial_load_rejects_the_same_table_name_in_another_schema() {
        let mut target = target();
        let file = LoadFile {
            store: Arc::new(brew_storage_cask::CaskStore::new()),
            path: PathBuf::new(),
            name: target.name.clone(),
            create_new_file: true,
        };
        target.name.schema = "another".into();
        let Err(error) = file.start(&target, None, &[], &Memory::unlimited()) else {
            panic!("opened a writer for a different target");
        };
        assert_eq!(error.message(), "load target changed");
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
        let store = Arc::new(CaskStore::new());
        let memory = Memory::unlimited();
        let seal = || -> Result<_> {
            let file = LoadFile::candidate(store.clone(), &path, &state, &target.name)?.unwrap();
            let (load, global) = file.start(&target, None, &[], &memory)?;
            let lease = Lease::alone();
            global.prepare(&lease)?;
            let mut local = global.local();
            global.sink(&chunk(42), &mut local)?;
            global.combine(local)?;
            global.finalize(&lease)?;
            assert_eq!(global.received(), 1);
            assert!(!path.exists(), "sealing must not publish the target");
            Ok((load, global))
        };
        let (load, global) = seal()?;
        let cancel = Cancel::new();
        cancel.cancel();
        assert!(
            load.publish(&global, &WriteContext { rows: 1, max_threads: 1, cancel: &cancel })
                .is_err()
        );
        drop(global);
        assert!(!path.exists());

        let (load, global) = seal()?;
        let published = load
            .publish(&global, &WriteContext { rows: 1, max_threads: 1, cancel: &Cancel::new() })?;
        drop(global);
        std::fs::rename(&path, &moved).unwrap();
        assert!(published.reopen().is_err());
        std::fs::rename(&moved, &path).unwrap();
        let snapshot = published.reopen()?;
        assert_eq!(snapshot.row_count(), 1);
        assert_eq!(snapshot.table_name(), target.name.table);
        drop(snapshot);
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
