//! Bind one transaction to one terminal physical Insert. The worker never holds the
//! exclusive database borrow used here for constraints, journaling and publication.
mod parallel;
mod write;

use crate::{
    LoadTarget, database::Shared, execution::nanos, foreign, persistence::appendable, query::Query,
    settings::COMPILED_ENGINE, state::DatabaseState,
};
use brew_catalog::{DEFAULT_CATALOG, QualifiedName};
use brew_common::{
    Error, Field, Result, Session, Value,
    metrics::{Document, Operator, Report},
    seam::Settings,
};
use brew_logical_planner::{
    InsertTarget, Plan,
    bind::{Checks, Parameters, bind_checks, bind_insert_batches},
};
use brew_physical_planner::InsertGlobalState;
use brew_storage::engine::{TxnContext, TxnId, WriteContext};
use brew_vector::{Chunk, VECTOR_SIZE, Vector};
pub(crate) use parallel::ParallelWrite;
use std::sync::{Arc, PoisonError, atomic::Ordering};
use std::time::Instant;
pub(crate) use write::{InsertBatch, InsertInput};
use write::{InsertEffect, InsertOutcome, Ordered, TableAppend};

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
