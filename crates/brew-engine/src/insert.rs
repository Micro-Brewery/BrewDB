//! Bind one transaction to one terminal physical Insert. The worker never holds the
//! exclusive database borrow used here for constraints, journaling and publication.

use crate::{
    LoadTarget,
    database::Shared,
    execution::nanos,
    foreign,
    persistence::appendable,
    query::Query,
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
        LocalTableWriter, TableStorage, TableWriter, TxnContext, TxnId, WriteCapabilities,
        WriteContext, WriteWorkers,
    },
    key_set::Seen,
    persisted::{Constraints, StreamWriteSpec},
};
use brew_vector::{Chunk, Form, VECTOR_SIZE, Vector};
use std::path::Path;
use std::sync::{Arc, Mutex, PoisonError, atomic::Ordering};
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
        if let Some(open) = self.open().as_ref() {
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
        scope: &Query<'_>,
    ) -> Result<()> {
        self.check_insert_access(target)?;
        let writing = (!self.transacting()).then(|| self.writing());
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
            scope.check()?;
            let session = scope.session(self.session());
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
                query: scope,
                expressions: Some((&seams, &session)),
            };
            let chunks = match input {
                Input::Chunks(chunks) => chunks,
                Input::Rows(rows) => {
                    let table = env.state.catalog.table(name)?;
                    // Borrowed values cannot escape the call. Any conversion, bound
                    // expression or non-row store needs the ordered batch consumer.
                    if !generated
                        && self.instance.path.is_none()
                        && env.checks.is_none()
                        && table.foreign().is_empty()
                        && table.clustering().is_none()
                        && env.state.row_storage(name).is_ok()
                        && rows.iter().all(|row| {
                            row.len() == target.columns().len()
                                && row
                                    .iter()
                                    .zip(target.columns())
                                    .all(|(v, f)| v.is_null() || v.is_of(&f.ty))
                        })
                    {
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
                let mut delivery = brew_pipeline::OrderedDelivery::prepare(global.as_ref(), scope)?;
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
    Load(ParallelWrite),
}

impl InsertOperation<'_> {
    fn initial_load(
        &mut self,
        target: &InsertTarget,
    ) -> Result<Option<(ParallelWrite, Arc<InsertGlobalState>)>> {
        let shared = self.shared;
        let Some(path) = shared.instance.path.as_ref() else { return Ok(None) };
        if !shared.instance.writable
            || shared.transacting()
            || !self.name.catalog.eq_ignore_ascii_case(DEFAULT_CATALOG)
            || self.checks.is_some()
            || self.state.row_storage(self.name).is_err()
            || !self.state.catalog.table(self.name)?.foreign().is_empty()
        {
            return Ok(None);
        }
        shared.land_flight(self.state)?;
        let (table, storage) = self.state.table_and_storage(self.name)?;
        if !storage.rows().is_empty() || table.clustering().is_some_and(|c| c.parent().is_some()) {
            return Ok(None);
        }
        let alone = !path.exists()
            && self
                .state
                .catalog
                .stored_tables()
                .filter(|t| self.state.row_storage_by_oid(t.oid()).is_some())
                .count()
                == 1;
        if !alone && !appendable(path, self.state, self.name)? {
            return Ok(None);
        }
        ParallelWrite::load(
            path,
            target,
            table.clustering().cloned(),
            &table.guards(),
            shared.budget().memory,
            alone,
        )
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
        let ordered = if self.state.row_storage(self.name).is_err() {
            if shared.transacting() || conflict {
                return Err(Error::not_implemented(
                    "table writer cannot roll back a published INSERT in a transaction",
                ));
            }
            let txn = TxnContext::read_write(
                TxnId(shared.instance.transactions.fetch_add(1, Ordering::Relaxed) + 1),
                brew_catalog::revision_now(),
            );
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
        let cancel = self.query;
        cancel.check()?;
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
                let path = shared
                    .instance
                    .path
                    .as_ref()
                    .ok_or_else(|| Error::internal("missing load path"))?;
                load.publish(global, &self.write_context(global.received()))?;
                shared.unlogged();
                let reader =
                    crate::persisted_store().open_catalog(path, None)?.table(&self.name.table)?;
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
                    cancel.reads().note_table(oid);
                    shared.wrote(oid, |written, _| written.opaque());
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
        let (cancel, seams, session) = self.place()?;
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
        cancel.note(plan, &state.catalog);
        let execution = cancel.execution(shared.budget(), session);
        let mut metrics = cancel.document(self.sql);
        let host = brew_exec_vectorized::scan_driver(plan, &state);
        let compiled = if shared.config_snapshot().engine == COMPILED_ENGINE {
            match brew_exec_compiled::compile_insert(
                &physical,
                plan,
                Some(&host),
                cancel,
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
            let ctx = brew_exec_vectorized::BuildContext::new(&state, execution, seams, &report);
            let query = brew_exec_vectorized::build_insert(plan, &physical, global.clone(), ctx)?;
            metrics.timing.physical_ns = nanos(started.elapsed());
            if matches!(pending, Destination::Load(_)) {
                query.run_loading(cancel, shared.budget().pool)?;
            } else {
                query.run(cancel, shared.budget().pool)?;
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
    pub query: &'a Query<'a>,
    /// Only a statement with bound expressions needs a session snapshot.
    pub expressions: Option<(&'a Settings, &'a Session)>,
}
impl<'a> InsertOperation<'a> {
    fn place(&self) -> Result<(&'a Query<'a>, &'a Settings, &'a Session)> {
        let (seams, session) =
            self.expressions.ok_or_else(|| Error::internal("Insert needs bound expressions"))?;
        Ok((self.query, seams, session))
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
    fn conflicts(&self, rows: &[Chunk]) -> Result<()> {
        self.shared.refuse_keys_since(self.state, self.name, rows)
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
        WriteContext { rows, max_threads: self.shared.budget().pool.threads(), cancel: self.query }
    }
    fn written(&mut self) -> Result<()> {
        self.state.catalog.table_appending(self.name)?;
        Ok(())
    }
    fn stage(&mut self, input: TableAppend<'_>, effect: InsertEffect) -> Result<()> {
        let shared = self.shared;
        let name = self.name;
        let tx = effect == InsertEffect::Append && shared.transacting();
        let log = effect == InsertEffect::Append && shared.journals(name);
        let mut staged = None;
        let mut noted = None;
        let mut values = None;
        match &input {
            TableAppend::Chunks(chunks) => {
                if log {
                    let fields = self.state.catalog.table(name)?.columns();
                    staged = shared
                        .journal()
                        .as_ref()
                        .map(|journal| journal.encode(&name.schema, &name.table, fields, chunks));
                }
                if tx {
                    noted = Some(chunks.clone());
                }
            }
            TableAppend::Rows(rows) => {
                if tx {
                    let refs = rows.iter().map(Vec::as_slice).collect::<Vec<_>>();
                    shared.refuse_row_keys_since(self.state, name, &refs)?;
                }
                if tx || log {
                    values = Some(std::borrow::Cow::Borrowed(*rows));
                }
            }
            TableAppend::Single(row) => {
                if tx {
                    shared.refuse_row_keys_since(self.state, name, &[*row])?;
                }
                if tx || log {
                    values = Some(std::borrow::Cow::Owned(vec![row.to_vec()]));
                }
            }
        }
        let (meta, storage) = self.state.table_appending(name)?;
        input.apply(storage, shared.budget().pool.threads())?;
        if let Some(rows) = values {
            if log {
                shared.stage_rows(name, meta.columns(), &rows);
            }
            if tx {
                shared.wrote(meta.oid(), |written, _| {
                    written.appended_values(meta.columns(), rows.into_owned())
                });
            }
        }
        if let Some(noted) = noted {
            shared.wrote(meta.oid(), |written, _| written.appended(noted));
        }
        if let Some(payload) = staged
            && let Some(journal) = shared.journal().as_mut()
        {
            journal.stage(payload);
        }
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

/// Keep the abort guard until all producer borrows have ended and commit succeeds.
pub(crate) struct ParallelWrite {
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

    pub(crate) fn load(
        path: &Path,
        target: &InsertTarget,
        clustering: Option<Clustering>,
        keys: &[Key],
        memory: &Memory,
        create_new_file: bool,
    ) -> Result<(Self, Arc<InsertGlobalState>)> {
        let spec = StreamWriteSpec {
            target: path.to_path_buf(),
            table_name: target.name.table.clone(),
            fields: target.fields.to_vec(),
            clustering,
            constraints: key_constraints(keys)?,
            memory_limit: memory.limit(),
            create_new_file,
        };
        let writer = crate::persisted_store().open_stream_writer(spec)?;
        Self::bind(target, writer, Some((keys, memory)))
    }

    pub(crate) fn publish(
        mut self,
        global: &InsertGlobalState,
        ctx: &WriteContext<'_>,
    ) -> Result<()> {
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

/// One atomic row-store mutation. Only owned column batches can outlive
/// the call. A prepared single row can be consumed without materialization.
#[derive(Debug)]
pub(crate) enum TableAppend<'a> {
    /// The sealed output of the sink.
    Chunks(Vec<Chunk>),
    /// An embedding client already has a slice of correctly typed rows.
    Rows(&'a [Vec<Value>]),
    /// A prepared statement's directly bound row.
    Single(&'a [Value]),
}

impl TableAppend<'_> {
    /// Apply all rows in a single storage call after the transaction has admitted them.
    ///
    /// # Errors
    /// Propagates constraint violations and storage failures.
    fn apply(self, storage: &mut dyn brew_storage::RowStorageMut, workers: usize) -> Result<()> {
        match self {
            Self::Chunks(chunks) => storage.append_all(chunks, workers),
            Self::Rows(rows) => storage.append_rows(rows),
            Self::Single(row) => storage.append_row(row),
        }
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

/// How the transaction coordinator records newly inserted rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum InsertEffect {
    /// Ordinary appends have individual key claims and WAL records.
    Append,
    /// ON CONFLICT has classified the rows against its snapshot. The enclosing
    /// operation records a single opaque change and detects conflicts at commit.
    Upsert,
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
        env.stage(rows, InsertEffect::Append)?;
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
        let (batch, effect) = match self {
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
            Self::Batches(batch) => (batch, InsertEffect::Append),
            Self::Selected(batch) => (batch, InsertEffect::Upsert),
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
            if effect == InsertEffect::Append {
                env.conflicts(&chunks)?;
            }
            env.project(&chunks)?;
            env.stage(TableAppend::Chunks(chunks), effect)?;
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
