//! Turning a bound plan into the pipelines that run it.
//!
//! Stored scan/filter/project fragments are selected by the common physical planner and lowered
//! into bindings of those same executable operators. Remaining relation and expression scopes use the explicit
//! R20 adapters below until their physical families are migrated.
//!
//! The pipelines borrow the plan and the catalog for as long as they exist. A scan reads its rows
//! out of the catalog's table rather than copying them, and an expression reads its constants, its
//! function names and its types out of the plan's arena, so a plan that outlives the query it built
//! is the whole of the lifetime story here.
//!
//! # How a tree becomes a list
//!
//! The walk is the same one it always was, down from the root, and what changed is what it carries
//! back up. A node returns a [`Segment`], which is a source with the streaming operators stacked on
//! it so far, and a node that is a pipeline breaker closes the segment under it into a finished
//! [`Pipeline`] and starts a new segment over the buffer that breaker finalises into. So a plan with
//! two breakers in it comes back as three pipelines, and they are pushed onto the list in the order
//! they have to run, because a breaker's own pipeline is closed before the walk returns to whatever
//! is above it.
//!
//! A node with two inputs closes the side that has to finish first and then walks the side that uses
//! it, which is the same order the ids are handed out in and the same order the work happens in.
//!
//! # Where the measurement comes from
//!
//! Every operator this module makes is wrapped in [`Watched`] before it goes into a pipeline, and
//! the counters it reports into are registered with the [`Report`] the caller passed in. That is the
//! only place the wrapping happens, which is what makes it impossible for an operator to be left
//! out: an arm that forgets to wrap is an arm that does not compile, because the id it was handed
//! has to go somewhere.
//!
//! A breaker's counters go around two objects rather than one. The sink is the operator, and the
//! buffer the next pipeline sources from is where its rows come back out, so both are wrapped in the
//! same counters and a sort's row count is the rows it produced rather than zero.
//!
//! Neither the ids nor the pipeline numbers are worked out here. They come from [`Shape`], which is
//! one walk over the plan in `brew-plan`, because `EXPLAIN` prints the same numbering and the same
//! decomposition without building anything, and two versions of that rule would be right on the day
//! they were written and disagree some time after. What this module does is ask which operator a
//! node is and wrap it.

use brew_logical_planner as logical;
mod table_scan;
mod pipeline_builder;

pub use pipeline_builder::explain as physical_explain;

use std::collections::HashMap;
use std::hash::BuildHasherDefault;
use std::sync::Arc;

use brew_storage::engine::TableStorage;
use brew_storage::{CodedRows, Parent, Rows, SystemTableContext};
use brew_common::{Cancel, Error, Field, LogicalType, Memory, Result, Rule, Session, Value};
use brew_pipeline::{BufferId, PipelineId};
use brew_pipeline::{GlobalOperatorState, GlobalSinkState, GlobalSourceState};
use brew_pipeline::{Pipeline, Watched, root, root_in_order};
use brew_functions::TableFunction;
use brew_functions::aggregate::Accumulator;
use brew_common::metrics::{Counters, Driver, Report};
use brew_common::bounds::{Bound, Op};
use brew_logical_planner::{
    AggregateExpr, BuildSide, CastExpr, ColumnBinding, ColumnExpr, CompareExpr, CompareOp,
    ConjunctionExpr, ConjunctionOp, ConstantExpr, ExprRef, FunctionExpr, JoinKind, NodeRef,
    PipelineRef, Plan, ROOT, Shape, Slice, seams_of,
};
use brew_common::seam::Settings;
use brew_vector::{Chunk, Data, NO_ROW, VECTOR_SIZE, Vector};

use crate::scan::buffer::Buffered;
use crate::aggregate::consistent::{Answer, Collect, Reduction};
use crate::scan::contents::{bloom_probe, contents, parquet_tables};
use crate::aggregate::cutoff::{self, Cutoff};
use crate::system::devicecard::device_card;
use crate::system::enginenames::{
    dialects, extensions, grammar_extensions, optimizers, platform, user_agent, version,
};
use crate::scan::fetch::{Fetch, TableFetch};
use crate::join::gather::{Gather, Keep};
use crate::aggregate::group::{Aggregate, Distinct};
use crate::join::join::{Broadcast, CrossProduct, Gathered, Join, Marking, Padding, Probe};
use crate::scan::jsonwalk::LateralJson;
use crate::sort::key::{Digest, Key, RowMap};
use crate::system::keywords::keywords;
use crate::join::lateral::LateralSeries;
use crate::join::linkjoin::{LinkJoin, Resolve, Tested};
use crate::sort::percent::{LimitPercent, Portion};
use crate::query::Query;
use crate::join::recursive::{Fixpoint, Fold};
use crate::register::registries;
use crate::schema::Schema;
use crate::scan::setop::SetOp;
use crate::system::settingnames::{preparednames, settingnames, variablenames};
use crate::join::siblings::{Children, Siblings, Walk};
use crate::join::sideways::{self, Exact, Keyed, Sideways, Stored};
use crate::sort::sort::Sort;
use crate::scan::source::{
    CaskScanCursor, DataSourceScanCursor, Dummy, FileScan, Filters, Frequencies,
    ProjectionDistinct, Pushdown, Series, Summary, Values,
};
use crate::system::metadata::Metadata;
use crate::system::strategies::strategies;
use crate::scan::stream::{Edge, Limit};
use crate::sort::topn::TopN;
use crate::scan::unnest::LateralUnnest;
use crate::scan::window::{Window, Written};
use crate::system::writemetrics::{codec_metrics, statement_metrics, write_metrics};
use brew_physical_planner::{Prepared, Scratch};

/// Parameters describing one `EXPLAIN` execution handed by [`ExplainSource`] to [`ExplainHost`].
#[derive(Debug, Clone)]
pub struct ExplainRequest<'a> {
    /// Bound and optimized logical plan rooted at `logical::Explain`.
    pub plan: &'a Plan,
    /// Root logical node of the explained inner query (`logical::Explain::input`).
    pub input: NodeRef,
    /// Whether to execute the inner query and include actual measurements.
    pub analyze: bool,
    /// Whether to print planner statistics provenance and usage.
    pub statistics: bool,
    /// Whether to print compiled-engine codegen details.
    pub codegen: bool,
    /// PostgreSQL `EXPLAIN` options, when PostgreSQL explain formatting is active.
    pub postgres: Option<brew_logical_planner::explain::Options>,
    /// Pre-formatted physical plan description for plain Brew `EXPLAIN`.
    pub physical_plan: Option<String>,
}

/// Engine-owned host executing and formatting an `EXPLAIN` operator for `brew-exec-vectorized`.
///
/// Keeps `brew-exec-vectorized` free of `brew-catalog`, `brew-pgtypes`, and `brew-exec-compiled`
/// while allowing `physical::Explain` to run through the standard vectorized pipeline path.
pub trait ExplainHost: std::fmt::Debug + Send + Sync {
    /// Executes (if `analyze`) and formats the explain output for `request`.
    ///
    /// # Errors
    /// Returns any execution or formatting error encountered while answering `EXPLAIN`.
    fn explain(&self, request: &ExplainRequest<'_>) -> Result<brew_logical_planner::ExplainOutput>;
}

pub use brew_storage::TableResolver;

/// Execution-time context passed to [`build_with_context`] when lowering a logical/physical plan
/// into vectorized pipelines.
///
/// Keeps table resolution ([`TableResolver`]) cleanly separated from statement-level runtime
/// hooks such as [`ExplainHost`], cancellation, memory budgets, and seam settings.
#[derive(Debug)]
pub struct BuildContext<'a, 'b> {
    /// Table and virtual system-table resolver.
    pub resolver: &'b dyn TableResolver<'a>,
    /// Cancellation, memory budget, and session snapshot shared with the compiled backend.
    pub execution: brew_pipeline::Execution<'b>,
    /// Operator seam settings controlling execution strategies.
    pub seams: &'b Settings,
    /// Per-query operator timing and pipeline report.
    pub report: &'b Report,
    /// Optional [`ExplainHost`] used only when lowering `physical::Explain` operators.
    pub explain: Option<Arc<dyn ExplainHost + 'a>>,
}

impl<'a, 'b> BuildContext<'a, 'b> {
    /// Creates a build context with no `EXPLAIN` host attached.
    #[must_use]
    pub fn new(
        resolver: &'b dyn TableResolver<'a>,
        execution: brew_pipeline::Execution<'b>,
        seams: &'b Settings,
        report: &'b Report,
    ) -> Self {
        Self { resolver, execution, seams, report, explain: None }
    }

    /// Attaches an [`ExplainHost`] for lowering `physical::Explain` operators.
    #[must_use]
    pub fn with_explain(mut self, host: Option<Arc<dyn ExplainHost + 'a>>) -> Self {
        self.explain = host;
        self
    }
}

/// Vectorized pipeline source executing a `physical::Explain` operator through [`ExplainHost`].
///
/// Reports `morsels() -> Some(1)` so `Pool::lease(1)` runs it synchronously on the calling thread
/// with zero worker threads occupied, avoiding any deadlock when `EXPLAIN ANALYZE` runs the inner
/// query on the same pool (including under `SET threads = 1`).
#[derive(Debug)]
pub(crate) struct ExplainSource<'a> {
    host: Arc<dyn ExplainHost + 'a>,
    request: ExplainRequest<'a>,
    schema: Schema,
    one: crate::scan::source::Handout,
    chunks: std::sync::Mutex<Option<std::collections::VecDeque<Chunk>>>,
}

impl<'a> ExplainSource<'a> {
    pub(crate) fn new(
        host: Arc<dyn ExplainHost + 'a>,
        request: ExplainRequest<'a>,
        schema: Schema,
    ) -> Self {
        Self {
            host,
            request,
            schema,
            one: crate::scan::source::Handout::new(1),
            chunks: std::sync::Mutex::new(None),
        }
    }
}

fn build_explain_chunks(
    output: &brew_logical_planner::ExplainOutput,
) -> Result<std::collections::VecDeque<Chunk>> {
    use brew_logical_planner::ExplainColumns;
    use std::collections::VecDeque;

    match &output.columns {
        ExplainColumns::KeyValue { key } => {
            let key_vec =
                Vector::from_values(LogicalType::Varchar, &[Value::Varchar((*key).to_owned())])?;
            let val_vec =
                Vector::from_values(LogicalType::Varchar, &[Value::Varchar(output.text.clone())])?;
            Ok(VecDeque::from([Chunk::new(vec![key_vec, val_vec])?]))
        }
        ExplainColumns::SingleColumn { ty, split_lines, .. } => {
            let values: Vec<Value> = if *split_lines {
                output.text.lines().map(|line| Value::Varchar(line.to_owned())).collect()
            } else {
                vec![Value::Varchar(output.text.clone())]
            };
            let mut chunks = VecDeque::with_capacity(values.len().div_ceil(VECTOR_SIZE).max(1));
            for slice in values.chunks(VECTOR_SIZE) {
                let vector = Vector::from_values(ty.clone(), slice)?;
                chunks.push_back(Chunk::new(vec![vector])?);
            }
            Ok(chunks)
        }
    }
}

impl GlobalSourceState for ExplainSource<'_> {
    fn morsel(&self) -> Option<brew_pipeline::Morsel> {
        self.one.take()
    }

    fn morsels(&self, _threads: usize, _weight: usize) -> Option<usize> {
        Some(1)
    }

    fn read(
        &self,
        morsel: &mut brew_pipeline::Morsel,
        out: &mut Chunk,
    ) -> Result<brew_pipeline::Progress> {
        use std::sync::PoisonError;

        let mut guard = self.chunks.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.is_none() {
            drop(guard);
            let output = self.host.explain(&self.request)?;
            let built = build_explain_chunks(&output)?;
            guard = self.chunks.lock().unwrap_or_else(PoisonError::into_inner);
            *guard = Some(built);
        }
        let queue = guard.as_mut().expect("explain chunks initialized");
        match queue.pop_front() {
            Some(chunk) => {
                *out = chunk;
                if queue.is_empty() {
                    morsel.advance(1);
                    Ok(brew_pipeline::Progress::Done)
                } else {
                    Ok(brew_pipeline::Progress::More)
                }
            }
            None => {
                *out = Chunk::empty(&self.schema.types());
                morsel.advance(1);
                Ok(brew_pipeline::Progress::Done)
            }
        }
    }
}

#[cfg(test)]
#[derive(Debug, Default)]
pub(crate) struct TestStore {
    catalog: brew_catalog::Catalog,
    tables: HashMap<(String, String, String), brew_storage_native::CaskTable>,
    custom: HashMap<(String, String, String), Arc<dyn TableStorage>>,
}

#[cfg(test)]
impl TestStore {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    fn key(catalog: &str, schema: &str, table: &str) -> (String, String, String) {
        (
            catalog.to_ascii_lowercase(),
            schema.to_ascii_lowercase(),
            table.to_ascii_lowercase(),
        )
    }

    pub(crate) fn create_table(
        &mut self,
        name: brew_catalog::QualifiedName,
        columns: Vec<Field>,
    ) -> Result<()> {
        let key = Self::key(&name.catalog, &name.schema, &name.table);
        let cask = brew_storage_native::CaskTable::new(
            name.catalog.clone(),
            name.schema.clone(),
            name.table.clone(),
            columns.clone(),
        )?;
        self.catalog.create_table(name, columns)?;
        self.tables.insert(key, cask);
        Ok(())
    }

    pub(crate) fn create_native_table(
        &mut self,
        reader: Arc<dyn brew_storage::persisted::PersistedTable>,
    ) -> Result<()> {
        let name = brew_catalog::QualifiedName::new("memory", "main", reader.table_name());
        let key = Self::key(&name.catalog, &name.schema, &name.table);
        let columns = reader.fields().to_vec();
        let cask = brew_storage_native::CaskTable::from_persisted(
            name.catalog.clone(),
            name.schema.clone(),
            name.table.clone(),
            reader,
            Vec::new(),
            Vec::new(),
        )?;
        self.catalog.create_table(name, columns)?;
        self.tables.insert(key, cask);
        Ok(())
    }

    pub(crate) fn create_view(&mut self, view: brew_catalog::View) -> Result<()> {
        self.catalog.create_view(view)
    }

    pub(crate) fn table_mut(
        &mut self,
        name: &brew_catalog::QualifiedName,
    ) -> Result<&mut brew_storage_native::CaskTable> {
        let key = Self::key(&name.catalog, &name.schema, &name.table);
        self.tables.get_mut(&key).ok_or_else(|| {
            Error::catalog(format!("Table with name {} does not exist!", name.table))
        })
    }

    pub(crate) fn insert_storage(
        &mut self,
        name: brew_catalog::QualifiedName,
        storage: Arc<dyn TableStorage>,
    ) -> Result<()> {
        let key = Self::key(&name.catalog, &name.schema, &name.table);
        let columns = storage.schema().to_vec();
        self.catalog.create_table(name, columns)?;
        self.custom.insert(key, storage);
        Ok(())
    }
}

#[cfg(test)]
#[derive(Debug, Clone, Copy)]
pub(crate) struct TestCatalog<'a>(pub &'a TestStore);

#[cfg(test)]
impl<'a> TableResolver<'a> for TestCatalog<'a> {
    fn resolve_table(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
    ) -> Result<&'a dyn TableStorage> {
        let key = TestStore::key(catalog, schema, table);
        if let Some(cask) = self.0.tables.get(&key) {
            return Ok(cask as &'a dyn TableStorage);
        }
        if let Some(custom) = self.0.custom.get(&key) {
            return Ok(custom.as_ref());
        }
        Err(Error::catalog(format!("Table with name {table} does not exist!")))
    }

    fn share(&self) -> Arc<dyn TableResolver<'a> + 'a> {
        Arc::new(*self)
    }
}

/// Builds the pipelines for a plan's root, for a query nothing will stop.
///
/// Every seam is left at its default, which is what a caller with no session behind it wants and is
/// what the tests in this crate are written against.
///
/// # Errors
///
/// If the plan names a table or a column the catalog does not have, if an expression is malformed
/// in a way [`Plan::validate`] would have caught, or anything an operator's construction reports.
pub fn build<'a>(plan: &'a Plan, catalog: &dyn TableResolver<'a>) -> Result<Query<'a>> {
    build_with(plan, catalog, &Cancel::new(), &Memory::unlimited(), &Settings::new())
}

/// Builds the pipelines for a plan's root, stoppable through this token and held to this budget.
///
/// The token is checked once per chunk by the driver, so the query stops at the first chunk boundary
/// after the token says to. It is one check in one place rather than a decision per operator,
/// because a decision per operator is a decision somebody gets wrong when they add the twentieth
/// one. What the driver cannot see is work an operator does inside one call, and the join is the one
/// that can: its nested loop runs to the end inside a single push, and a hundred thousand left rows
/// against thirty thousand right ones is a minute with nothing looking at the token, so that loop
/// holds the token as well and checks it once per left row.
///
/// The budget is not uniform, and that is the difference between the two. A streaming operator holds
/// one chunk and gives it away again, so charging every operator would count the same megabyte once
/// per level. Only the operators that buffer without bound take a reservation, and
/// [`brew_common::Memory`] lists which ones those are.
///
/// The measurement still happens. It goes into a report nobody reads, because the alternative is two
/// builders that drift apart, and a pair of clock readings per chunk is not a cost worth avoiding by
/// having a second one.
///
/// The seam settings are the session's with the statement's hints on top, and they are read here
/// rather than looked up later, because a choice made while the query is built is a choice `EXPLAIN`
/// can print before the query runs. An operator that sits on a seam chooses once, in its
/// constructor, and holds what it chose.
///
/// # Errors
///
/// The same as [`build`].
pub fn build_with<'a>(
    plan: &'a Plan,
    catalog: &dyn TableResolver<'a>,
    cancel: &Cancel,
    memory: &Memory,
    seams: &Settings,
) -> Result<Query<'a>> {
    build_measured(plan, catalog, cancel, memory, seams, &Session::new(), &Report::new())
}

/// Builds the pipelines, reporting what every operator in them did into `report`.
///
/// The report is what the caller keeps. Once the query has been run, [`Report::fill`] turns it into
/// the operator and pipeline rows of a metrics document, and that document is the same one
/// `EXPLAIN ANALYZE` prints and `--metrics` writes.
///
/// The session is what `SET` has left the settings at, and the only thing that reads it is
/// `duckdb_settings()`. It is a separate argument from the seam settings because the seams are a
/// choice an operator makes while it is built and the settings are rows in a table. [`build`] and
/// [`build_with`] pass an empty one, which reports every value as null, since a caller with no
/// database behind it has no settings to report.
///
/// # Errors
///
/// The same as [`build`].
pub fn build_measured<'a>(
    plan: &'a Plan,
    catalog: &dyn TableResolver<'a>,
    cancel: &Cancel,
    memory: &Memory,
    seams: &Settings,
    session: &Session,
    report: &Report,
) -> Result<Query<'a>> {
    build_measured_with_sink(
        plan,
        catalog,
        BuildUnder { cancel, memory, seams, session, report, cutoff: None, explain: None },
        None,
        None,
        Vec::new(),
    )
}

/// Builds vectorized pipelines from `plan` using an explicit [`BuildContext`].
///
/// # Errors
/// The same errors as [`build_measured`].
pub fn build_with_context<'a>(plan: &'a Plan, ctx: BuildContext<'a, '_>) -> Result<Query<'a>> {
    build_measured_with_sink(
        plan,
        ctx.resolver,
        BuildUnder {
            cancel: ctx.execution.cancel,
            memory: ctx.execution.budget.memory,
            seams: ctx.seams,
            session: ctx.execution.session,
            report: ctx.report,
            cutoff: None,
            explain: ctx.explain,
        },
        None,
        None,
        Vec::new(),
    )
}

/// Build using the statement inputs shared with the compiled backend.
///
/// # Errors
/// The same errors as [`build_measured`].
pub fn build_execution<'a>(
    plan: &'a Plan,
    catalog: &dyn TableResolver<'a>,
    execution: brew_pipeline::Execution<'_>,
    seams: &Settings,
    report: &Report,
) -> Result<Query<'a>> {
    build_with_context(plan, BuildContext::new(catalog, execution, seams, report))
}

/// Builds the pipelines with their root connected to a caller supplied sink.
///
/// This is the write path counterpart of [`build_measured`]. It lets an `INSERT ... SELECT`
/// consume chunks as the producing pipeline runs instead of first collecting the whole result in
/// the root queue.
///
/// # Errors
///
/// The same as [`build_measured`].
pub fn build_measured_into<'a>(
    plan: &'a Plan,
    catalog: &dyn TableResolver<'a>,
    cancel: &Cancel,
    memory: &Memory,
    seams: &Settings,
    session: &Session,
    sink: Arc<dyn GlobalSinkState + 'a>,
) -> Result<Query<'a>> {
    let report = Report::new();
    build_measured_with_sink(
        plan,
        catalog,
        BuildUnder { cancel, memory, seams, session, report: &report, cutoff: None, explain: None },
        Some(sink),
        None,
        Vec::new(),
    )
}

/// [`build_measured_into`] over a plan whose root is a filter straight on a stored table, where the
/// filter only tells the scan which parts its zone maps rule out and is not applied to a row.
///
/// Every row of every part the zone maps leave alive goes to `sink`, filtered or not, so the sink
/// has to run the predicate itself. The compiled engine is the caller: its body runs the filter as
/// part of the pipeline, and what it wants from the vectorized engine is only to not be handed the parts
/// that cannot hold a row it keeps. A filter that ran here as well would be compared twice, which on
/// ClickBench cost the queries whose filter keeps most rows 10 to 25%.
///
/// # Errors
///
/// The same as [`build_measured`], and a root that is not a filter.
pub fn build_pruned_into<'a>(
    plan: &'a Plan,
    catalog: &dyn TableResolver<'a>,
    cancel: &Cancel,
    memory: &Memory,
    seams: &Settings,
    session: &Session,
    sink: Arc<dyn GlobalSinkState + 'a>,
) -> Result<Query<'a>> {
    if !{ (plan.node(plan.root())).is::<logical::Filter>() } {
        return Err(Error::internal("a pruned scan whose root is not a filter"));
    }
    let report = Report::new();
    build_measured_with_sink(
        plan,
        catalog,
        BuildUnder { cancel, memory, seams, session, report: &report, cutoff: None, explain: None },
        Some(sink),
        Some(plan.root()),
        Vec::new(),
    )
}

/// [`build_measured_into`], or [`build_pruned_into`] when `pruned`, with the scan skipping the
/// parts that `cut` rules out as the top N the caller runs over its rows fills up.
///
/// # Errors
///
/// The same as [`build_pruned_into`] when `pruned`, and as [`build_measured_into`] otherwise.
#[allow(clippy::too_many_arguments)]
pub fn build_cut_into<'a>(
    plan: &'a Plan,
    catalog: &dyn TableResolver<'a>,
    cancel: &Cancel,
    memory: &Memory,
    seams: &Settings,
    session: &Session,
    sink: Arc<dyn GlobalSinkState + 'a>,
    pruned: bool,
    cut: &TopCut,
) -> Result<Query<'a>> {
    if pruned && !{ (plan.node(plan.root())).is::<logical::Filter>() } {
        return Err(Error::internal("a pruned scan whose root is not a filter"));
    }
    let report = Report::new();
    let cutoff = Some(Arc::clone(&cut.0));
    build_measured_with_sink(
        plan,
        catalog,
        BuildUnder { cancel, memory, seams, session, report: &report, cutoff, explain: None },
        Some(sink),
        pruned.then(|| plan.root()),
        Vec::new(),
    )
}

/// [`build_cut_into`] with the cut optional, and the scan reading only the rows `handoffs` leave,
/// the first as its own and the rest as set aside, the way a scan on the driving side of joins
/// reads the handoffs of the joins above it.
///
/// The compiled engine is the caller. It runs a join's build side itself, so it fills each handoff
/// from the keys its own table holds, before the scan is built, and the scan reads it as it would
/// read one the vectorized engine's build side filled. See [`Handoff`].
///
/// # Errors
///
/// The same as [`build_cut_into`].
#[allow(clippy::too_many_arguments)]
pub fn build_handed_into<'a>(
    plan: &'a Plan,
    catalog: &dyn TableResolver<'a>,
    cancel: &Cancel,
    memory: &Memory,
    seams: &Settings,
    session: &Session,
    sink: Arc<dyn GlobalSinkState + 'a>,
    pruned: bool,
    cut: Option<&TopCut>,
    handoffs: &[Handoff<'a>],
) -> Result<Query<'a>> {
    if pruned && !{ (plan.node(plan.root())).is::<logical::Filter>() } {
        return Err(Error::internal("a pruned scan whose root is not a filter"));
    }
    let report = Report::new();
    let cutoff = cut.map(|cut| Arc::clone(&cut.0));
    build_measured_with_sink(
        plan,
        catalog,
        BuildUnder { cancel, memory, seams, session, report: &report, cutoff, explain: None },
        Some(sink),
        pruned.then(|| plan.root()),
        handoffs.iter().map(|handoff| Arc::clone(&handoff.0)).collect(),
    )
}

/// What a join's build side holds, for a scan on its driving side to read only the rows that can
/// match, when the caller runs the build side itself.
///
/// The same edge the vectorized engine arms between a join and the scan under it, see
/// `crate::join::sideways`. It is armed from the scan's column alone: the column's stored link says
/// which parent its values name, and that parent's key map turns the keys into parents and the
/// link turns those into the scan's rows. A key the map does not hold sends it back to the filter
/// over the key values, as it does in the vectorized engine.
#[derive(Debug)]
pub struct Handoff<'a>(Arc<Sideways<'a>>);

impl<'a> Handoff<'a> {
    /// A handoff about column `column` of the `Get` at `get` in `plan`, one of several below the
    /// scan's own when `aside`. See [`build_handed_into`].
    #[must_use]
    pub fn for_scan(
        plan: &'a Plan,
        catalog: &dyn TableResolver<'a>,
        session: &Session,
        get: NodeRef,
        column: u32,
        aside: bool,
    ) -> Self {
        let sideways = Sideways::new();
        if let Some(logical::Get { index, .. }) =
            (plan.node(get)).downcast_ref::<logical::Get>().copied()
        {
            let binding = ColumnBinding { table: index, column };
            if session.rules().enabled(Rule::GraphReduction)
                && let Some(exact) = exact(plan, catalog, None, get, binding)
            {
                sideways.exactly(exact);
            }
            sideways.keying(Keyed::Made);
            sideways.about(binding);
        }
        if aside {
            sideways.set_aside();
        }
        Self(sideways)
    }

    /// Fills this from the keys the build side holds, read as `ty`, which is the type of the
    /// scan's column. Left empty for a type that is not a signed integer, which the scan reads as
    /// a join that could not hand anything over.
    ///
    /// # Errors
    ///
    /// When the link or the key map fails to read.
    // Each key was read out of a column of `ty`, so it fits it and the casts are exact.
    #[allow(clippy::cast_possible_truncation)]
    pub fn fill(&self, ty: &LogicalType, keys: &[i64]) -> Result<()> {
        let mut chunks = Vec::with_capacity(keys.len().div_ceil(VECTOR_SIZE));
        for keys in keys.chunks(VECTOR_SIZE) {
            let data = match ty {
                LogicalType::TinyInt => Data::Int8(keys.iter().map(|&key| key as i8).collect()),
                LogicalType::SmallInt => Data::Int16(keys.iter().map(|&key| key as i16).collect()),
                LogicalType::Integer => Data::Int32(keys.iter().map(|&key| key as i32).collect()),
                LogicalType::BigInt => Data::Int64(keys.to_vec().into()),
                _ => return Ok(()),
            };
            chunks.push(Chunk::new(vec![Vector::flat(ty.clone(), data)?])?);
        }
        let sideways = &self.0;
        sideways.found(sideways::found_for(
            &Keyed::Made,
            sideways.exact(),
            &chunks,
            false,
            sideways.placed(),
        )?);
        Ok(())
    }
}

/// The values of the aggregate `node` of `plan`, when every one of them can be read from the
/// statistics of the table under it the way the vectorized engine answers such an aggregate without
/// reading a row, and `None` when one of them needs the rows.
///
/// # Errors
///
/// When the table fails to say what it knows.
pub fn summarized(plan: &Plan, catalog: &dyn TableResolver<'_>, node: NodeRef) -> Result<Option<Vec<Value>>> {
    let Some(logical::Aggregate { input, groups, aggregates, .. }) =
        (plan.node(node)).downcast_ref::<logical::Aggregate>().copied()
    else {
        return Ok(None);
    };
    stored_summary(plan, catalog, input, groups, aggregates)
}

/// The cutoff of a top N that runs outside the vectorized engine, over the rows of a scan the first
/// engine builds with [`build_cut_into`]. See `crate::aggregate::cutoff` for why a scan may skip the parts
/// it rules out.
#[derive(Debug)]
pub struct TopCut(Arc<Cutoff>);

impl TopCut {
    /// The cutoff for the top N `top` of `plan`, when its first key reads a column of a scan
    /// below it and puts nulls last, and `None` otherwise.
    #[must_use]
    pub fn of(plan: &Plan, top: NodeRef) -> Option<TopCut> {
        let logical::TopN { input, keys, .. } =
            (plan.node(top)).downcast_ref::<logical::TopN>().copied()?;
        let cutoff = Cutoff::new();
        cutoff::arm(&cutoff, plan, input, keys)?;
        Some(TopCut(cutoff))
    }

    /// Says that the caller holds a full set of candidates whose worst first key is `value`. A
    /// value no bound compares with says nothing.
    pub fn reached(&self, value: &Value) {
        if let Some(bound) = Bound::of_value(value) {
            self.0.reached(bound);
        }
    }
}

struct BuildUnder<'a, 'b> {
    cancel: &'b Cancel,
    memory: &'b Memory,
    seams: &'b Settings,
    session: &'b Session,
    report: &'b Report,
    /// A cutoff from a top N the caller runs, for the scan at the bottom of the plan.
    cutoff: Option<Arc<Cutoff>>,
    /// Optional statement-level `EXPLAIN` host for `physical::Explain` operators.
    explain: Option<Arc<dyn ExplainHost + 'a>>,
}

#[derive(Clone, Copy, Default)]
struct AggregateBound {
    max_groups: Option<usize>,
    /// How many groups a count descending TopN above can observe, and which call it ranks them by.
    top_counts: Option<(usize, usize)>,
    having_count: Option<(usize, i64)>,
    /// A call and the least raw answer a group needs to pass a `HAVING` above, see
    /// [`total_having_aggregate`].
    having_total: Option<(usize, i128)>,
}

fn build_measured_with_sink<'a>(
    plan: &'a Plan,
    catalog: &dyn TableResolver<'a>,
    under: BuildUnder<'a, '_>,
    sink: Option<Arc<dyn GlobalSinkState + 'a>>,
    pruning_only: Option<NodeRef>,
    handoffs: Vec<Arc<Sideways<'a>>>,
) -> Result<Query<'a>> {
    build_from(plan, catalog, under, sink, pruning_only, handoffs, plan.root(), Vec::new())
}

/// One round of a recursive definition: the part of `plan` under `root`, built as a query of its
/// own whose rows go into `sink`.
///
/// `held` is every materialisation the part can read, already filled, with the rows the round
/// before made last so that a read of the definition's own number finds them first.
pub(crate) fn build_round<'a>(
    round: &Round<'a>,
    report: &Report,
    held: Vec<(u32, Buffered)>,
    sink: Arc<dyn GlobalSinkState + 'a>,
) -> Result<Query<'a>> {
    let under = BuildUnder {
        cancel: &round.cancel,
        memory: &round.memory,
        seams: &round.seams,
        session: &round.session,
        report,
        cutoff: None,
        explain: None,
    };
    let held = held.into_iter().map(|(cte, chunks)| Held { cte, chunks, filling: None }).collect();
    let (plan, catalog, top) = (round.plan, round.catalog.as_ref(), round.recursive);
    build_from(plan, catalog, under, Some(sink), None, Vec::new(), top, held)
}

/// Whether anything under `at` reads the materialisation numbered `cte`.
fn reads_cte(plan: &Plan, at: NodeRef, cte: u32) -> bool {
    let node = plan.node(at);
    node.downcast_ref::<logical::CteScan>().is_some_and(|scan| scan.cte == cte)
        || node.inputs().any(|child| reads_cte(plan, child, cte))
}

/// What a recursive definition needs to build its rounds with, taken from the build of the query
/// it is in.
#[derive(Debug)]
pub(crate) struct Round<'a> {
    pub(crate) plan: &'a Plan,
    pub(crate) catalog: Arc<dyn TableResolver<'a> + 'a>,
    /// The side that runs once per round.
    pub(crate) recursive: NodeRef,
    /// The number its reads of the round before go by.
    pub(crate) cte: u32,
    /// The number its `recurring.` reads go by, when it has any.
    pub(crate) recurring: Option<u32>,
    /// Whether the side reads neither the round before nor `recurring.`, so that it makes the
    /// same rows every time and one round is all it runs.
    pub(crate) once: bool,
    pub(crate) cancel: Cancel,
    pub(crate) memory: Memory,
    pub(crate) seams: Settings,
    pub(crate) session: Session,
    /// The materialisations outside the definition that it can read, which are filled before it
    /// starts.
    pub(crate) outer: Vec<(u32, Buffered)>,
}

#[allow(clippy::too_many_arguments)]
fn build_from<'a>(
    plan: &'a Plan,
    catalog: &dyn TableResolver<'a>,
    under: BuildUnder<'a, '_>,
    sink: Option<Arc<dyn GlobalSinkState + 'a>>,
    pruning_only: Option<NodeRef>,
    handoffs: Vec<Arc<Sideways<'a>>>,
    top: NodeRef,
    held: Vec<Held>,
) -> Result<Query<'a>> {
    let BuildUnder { cancel, memory, seams, session, report, cutoff, explain } = under;
    let shape = Shape::under(plan, top);
    for pipeline in shape.all() {
        report.pipeline(pipeline);
        for waits_for in shape.waits_for(pipeline) {
            report.depends(pipeline, *waits_for);
        }
    }
    let mut handoffs = handoffs.into_iter();
    let mut building = Building {
        plan,
        catalog,
        cancel,
        memory,
        seams,
        session,
        report,
        explain,
        shape,
        done: Vec::new(),
        reads: false,
        drivers: Vec::new(),
        pruning: Vec::new(),
        needles: Vec::new(),
        pushing: None,
        sideways: handoffs.next(),
        above: handoffs.collect(),
        armed: Vec::new(),
        cutoff,
        top_counts: Vec::new(),
        marking: None,
        pruning_only,
        held,
    };
    let segment = building.prepare_root(top)?;
    let schema = segment.schema.clone();
    // A query whose rows come out of a sort or a top n is already in the order somebody asked for,
    // and holding chunks back to restore the source order would only add latency to an order nobody
    // is going to look at. Everything else gets the root that puts them back, because the moment
    // several threads read the same file a plain `SELECT` would otherwise come back in a different
    // order on every run. It costs nothing to decide here and it means the scheduler never has to.
    let reader = if let Some(sink) = sink {
        building.close(segment, ROOT, sink);
        None
    } else {
        let (sink, reader) = if ordered(plan, top) {
            root(BufferId(0), None)
        } else {
            root_in_order(BufferId(0), None)
        };
        building.close(segment, ROOT, Arc::new(sink));
        Some(reader)
    };
    let Building { done, drivers, reads, .. } = building;
    Ok(Query::new(done, drivers, reader, schema)?.reading(reads))
}

/// Whether the rows reaching the root are already in an order the plan chose.
///
/// A sort and a top n both decide one. Everything between them and the root either keeps the order
/// it was given or is not a node that can sit there, and the walk stops at the first node that is
/// neither. A `DISTINCT ON` runs as one instance and gives the rows it keeps in the order it read
/// them, so it keeps the order. A plain `DISTINCT` runs in parallel and does not.
fn ordered(plan: &Plan, node: NodeRef) -> bool {
    {
        let matched_relation = plan.node(node);

        if (matched_relation.is::<logical::Sort>()) || (matched_relation.is::<logical::TopN>()) {
            true
        } else if let Some((input,)) = matched_relation
            .downcast_ref::<logical::Project>()
            .copied()
            .map(|logical::Project { input, .. }| (input,))
            .or_else(|| {
                matched_relation
                    .downcast_ref::<logical::Filter>()
                    .copied()
                    .map(|logical::Filter { input, .. }| (input,))
            })
            .or_else(|| {
                matched_relation
                    .downcast_ref::<logical::Limit>()
                    .copied()
                    .map(|logical::Limit { input, .. }| (input,))
            })
            .or_else(|| {
                matched_relation
                    .downcast_ref::<logical::LimitPercent>()
                    .copied()
                    .map(|logical::LimitPercent { input, .. }| (input,))
            })
            .or_else(|| {
                matched_relation
                    .downcast_ref::<logical::LimitTies>()
                    .copied()
                    .map(|logical::LimitTies { input, .. }| (input,))
            })
            .or_else(|| {
                matched_relation
                    .downcast_ref::<logical::Fetch>()
                    .copied()
                    .map(|logical::Fetch { input, .. }| (input,))
            })
            .or_else(|| {
                matched_relation.downcast_ref::<logical::Distinct>().copied().and_then(
                    |logical::Distinct { input, on }| (!on.is_empty()).then_some((input,)),
                )
            })
        {
            ordered(plan, input)
        } else {
            false
        }
    }
}

/// The aggregate under a TopN whose only key is a COUNT result descending, and which call that is.
///
/// Keeping the local prefix from every radix partition is sufficient for the global prefix: a
/// group excluded behind `k` groups in its own partition cannot enter the first `k` overall. The
/// regular TopN remains in the plan and settles the small union, so this only reduces aggregate
/// output and does not replace ordering semantics.
///
/// The call index comes back because an aggregate that is not one of the counting shapes holds one
/// accumulator per call, and the one to rank the groups by is whichever of them the TopN sorts on.
fn count_top_aggregate(plan: &Plan, input: NodeRef, keys: Slice) -> Option<(NodeRef, usize)> {
    let [key] = plan.sort_key_list(keys) else { return None };
    if !key.descending {
        return None;
    }
    let Some(&ColumnExpr { binding: ordered }) = plan.expr_as::<ColumnExpr>(key.expr) else {
        return None;
    };
    let mut aggregate = input;
    let mut output = ordered;
    'count_top_aggregate_loop: loop {
        {
            let matched_relation = plan.node(aggregate);

            if let Some(logical::Project { input, index, exprs, .. }) =
                matched_relation.downcast_ref::<logical::Project>().copied()
                && (output.table == index)
            {
                {
                    let projected = *plan.expr_list(exprs).get(output.column as usize)?;
                    let Some(&ColumnExpr { binding: next }) = plan.expr_as::<ColumnExpr>(projected)
                    else {
                        return None;
                    };
                    output = next;
                    aggregate = input;
                }
            } else if let Some(logical::Aggregate { index, .. }) =
                matched_relation.downcast_ref::<logical::Aggregate>().copied()
                && (output.table == index)
            {
                break 'count_top_aggregate_loop;
            } else {
                return None;
            }
        }
    }
    let logical::Aggregate { index, groups, aggregates, .. } =
        (plan.node(aggregate)).downcast_ref::<logical::Aggregate>().copied()?;
    if output.table != index {
        return None;
    }
    let call = (output.column as usize).checked_sub(plan.expr_list(groups).len())?;
    let aggregate_call = *plan.expr_list(aggregates).get(call)?;
    let Some(&AggregateExpr { name, args, distinct, filter }) =
        plan.expr_as::<AggregateExpr>(aggregate_call)
    else {
        return None;
    };
    let count_star = plan.string(name) == "count_star"
        && plan.expr_list(args).is_empty()
        && !distinct
        && filter.is_none();
    let distinct_count = plan.string(name) == "count"
        && plan.expr_list(args).len() == 1
        && distinct
        && filter.is_none();
    (count_star || distinct_count).then_some((aggregate, call))
}

/// A direct aggregate under `input` and the COUNT(*) call constrained by a simple lower bound.
///
/// The Filter remains in the pipeline and checks the predicate again. Recognizing only this narrow
/// shape therefore changes how many aggregate rows are materialized and not which rows are valid.
fn count_having_aggregate(
    plan: &Plan,
    input: NodeRef,
    predicate: ExprRef,
) -> Option<(NodeRef, usize, i64)> {
    let logical::Aggregate { index, groups, aggregates, .. } =
        (plan.node(input)).downcast_ref::<logical::Aggregate>().copied()?;
    let Some(&CompareExpr { op, left, right }) = plan.expr_as::<CompareExpr>(predicate) else {
        return None;
    };
    let Some(&ColumnExpr { binding: column }) = plan.expr_as::<ColumnExpr>(left) else {
        return None;
    };
    let Some(&ConstantExpr { value }) = plan.expr_as::<ConstantExpr>(right) else { return None };
    let Value::BigInt(value) = *plan.value(value) else { return None };
    if column.table != index {
        return None;
    }
    let call = (column.column as usize).checked_sub(plan.expr_list(groups).len())?;
    let aggregate = *plan.expr_list(aggregates).get(call)?;
    let Some(&AggregateExpr { name, args, distinct, filter }) =
        plan.expr_as::<AggregateExpr>(aggregate)
    else {
        return None;
    };
    if plan.string(name) != "count_star"
        || !plan.expr_list(args).is_empty()
        || distinct
        || filter.is_some()
    {
        return None;
    }
    let minimum = match op {
        CompareOp::Greater => value.checked_add(1)?,
        CompareOp::GreaterOrEqual => value,
        _ => return None,
    };
    Some((input, call, minimum))
}

/// A direct aggregate under `input`, and the call and least raw answer a group needs to pass
/// `predicate`, when that is a call compared with a constant from above.
///
/// The raw answer is the integer the call's answer is made of, so the constant has to be in the
/// same terms: an integer for an integer answer and a decimal at the answer's scale for a decimal
/// one. A strict bound is one more than the constant. Anything else is not recognized, and the
/// Filter stays in the pipeline either way, so this only decides how many groups are made.
fn total_having_aggregate(
    plan: &Plan,
    input: NodeRef,
    predicate: ExprRef,
) -> Option<(NodeRef, usize, i128)> {
    let logical::Aggregate { index, groups, aggregates, .. } =
        (plan.node(input)).downcast_ref::<logical::Aggregate>().copied()?;
    let Some(&CompareExpr { op, left, right }) = plan.expr_as::<CompareExpr>(predicate) else {
        return None;
    };
    let Some(&ColumnExpr { binding: column }) = plan.expr_as::<ColumnExpr>(left) else {
        return None;
    };
    let Some(&ConstantExpr { value }) = plan.expr_as::<ConstantExpr>(right) else { return None };
    if column.table != index {
        return None;
    }
    let call = (column.column as usize).checked_sub(plan.expr_list(groups).len())?;
    let aggregate = *plan.expr_list(aggregates).get(call)?;
    let raw = match (plan.expr_type(aggregate), plan.value(value)) {
        (LogicalType::Decimal { scale, .. }, Value::Decimal { unscaled, scale: at, .. })
            if scale == at =>
        {
            *unscaled
        }
        (LogicalType::BigInt | LogicalType::HugeInt, Value::BigInt(value)) => i128::from(*value),
        (LogicalType::BigInt | LogicalType::HugeInt, Value::HugeInt(value)) => *value,
        _ => return None,
    };
    let minimum = match op {
        CompareOp::Greater => raw.checked_add(1)?,
        CompareOp::GreaterOrEqual => raw,
        _ => return None,
    };
    Some((input, call, minimum))
}

fn mark_binding(plan: &Plan, right: NodeRef, kind: JoinKind) -> Option<usize> {
    if kind != JoinKind::Mark {
        return None;
    }
    let logical::Project { exprs, names, .. } =
        (plan.node(right)).downcast_ref::<logical::Project>().copied()?;
    let positions: Vec<usize> = plan
        .expr_list(exprs)
        .iter()
        .enumerate()
        .filter_map(|(position, &expr)| {
            let Some(&ConstantExpr { value }) = plan.expr_as::<ConstantExpr>(expr) else {
                return None;
            };
            (*plan.value(value) == Value::Boolean(true)).then_some(position)
        })
        .collect();
    let position = match positions.as_slice() {
        [position] => *position,
        _ => plan
            .name_list(names)
            .iter()
            .enumerate()
            .rev()
            .find_map(|(position, &name)| (plan.string(name) == "mark").then_some(position))?,
    };
    Some(position)
}

struct NativePairFrequencies {
    entries: Vec<(Vec<Value>, u64)>,
}

/// The one anchored host expression and aggregate state certified by a native snapshot.
fn native_host_groups(
    plan: &Plan,
    catalog: &dyn TableResolver<'_>,
    input: NodeRef,
    groups: Slice,
    aggregates: Slice,
    having: Option<(usize, i64)>,
) -> Result<Option<Vec<Vec<Value>>>> {
    let Some((1, minimum)) = having else { return Ok(None) };
    let Ok(minimum) = u64::try_from(minimum) else { return Ok(None) };
    let Some(logical::Filter { input: source, predicate }) =
        (plan.node(input)).downcast_ref::<logical::Filter>().copied()
    else {
        return Ok(None);
    };
    let Some(logical::Get { catalog: database, schema, table, index, columns, .. }) =
        (plan.node(source)).downcast_ref::<logical::Get>().copied()
    else {
        return Ok(None);
    };
    let [group] = plan.expr_list(groups) else { return Ok(None) };
    let Some(&FunctionExpr { name, args }) = plan.expr_as::<FunctionExpr>(*group) else {
        return Ok(None);
    };
    if plan.string(name) != "regexp_replace" {
        return Ok(None);
    }
    let [subject, pattern, replacement] = plan.expr_list(args) else { return Ok(None) };
    let Some(&ColumnExpr { binding }) = plan.expr_as::<ColumnExpr>(*subject) else {
        return Ok(None);
    };
    if binding.table != index {
        return Ok(None);
    }
    let (Some(&ConstantExpr { value: pattern }), Some(&ConstantExpr { value: replacement })) =
        (plan.expr_as::<ConstantExpr>(*pattern), plan.expr_as::<ConstantExpr>(*replacement))
    else {
        return Ok(None);
    };
    if plan.value(pattern) != &Value::Varchar("^https?://(?:www\\.)?([^/]+)/.*$".into())
        || plan.value(replacement) != &Value::Varchar("\\1".into())
    {
        return Ok(None);
    }
    let Some(&CompareExpr { op: CompareOp::NotEqual, left, right }) =
        plan.expr_as::<CompareExpr>(predicate)
    else {
        return Ok(None);
    };
    let filtered = if let (Some(col), Some(val)) =
        (plan.expr_as::<ColumnExpr>(left), plan.expr_as::<ConstantExpr>(right))
        && plan.value(val.value) == &Value::Varchar(String::new())
    {
        col.binding
    } else if let (Some(val), Some(col)) =
        (plan.expr_as::<ConstantExpr>(left), plan.expr_as::<ColumnExpr>(right))
        && plan.value(val.value) == &Value::Varchar(String::new())
    {
        col.binding
    } else {
        return Ok(None);
    };
    if filtered != binding {
        return Ok(None);
    }
    let [average, count, minimum_value] = plan.expr_list(aggregates) else { return Ok(None) };
    let check = |reference: &ExprRef, wanted: &str, argument: Option<ExprRef>| {
        let Some(&AggregateExpr { name, args, distinct: false, filter: None }) =
            plan.expr_as::<AggregateExpr>(*reference)
        else {
            return false;
        };
        plan.string(name) == wanted
            && match argument {
                None => plan.expr_list(args).is_empty(),
                Some(argument) => plan.expr_list(args) == [argument],
            }
    };
    if !check(count, "count_star", None) || !check(minimum_value, "min", Some(*subject)) {
        return Ok(None);
    }
    let Some(&AggregateExpr { name, args, distinct: false, filter: None }) =
        plan.expr_as::<AggregateExpr>(*average)
    else {
        return Ok(None);
    };
    if plan.string(name) != "avg" || plan.expr_list(args).len() != 1 {
        return Ok(None);
    }
    let mut length = plan.expr_list(args)[0];
    if let Some(&CastExpr { input, try_cast: false }) = plan.expr_as::<CastExpr>(length) {
        length = input;
    }
    let Some(&FunctionExpr { name, args }) = plan.expr_as::<FunctionExpr>(length) else {
        return Ok(None);
    };
    if plan.string(name) != "strlen" || plan.expr_list(args) != [*subject] {
        return Ok(None);
    }
    let Some(field) = plan.field_list(columns).get(binding.column as usize) else {
        return Ok(None);
    };
    let table = catalog.resolve_table(plan.string(database), plan.string(schema), plan.string(table))?;
    let Some(column) = table.column_index(&field.name) else { return Ok(None) };
    let Some(table_rows) = crate::cask_rows(table) else { return Ok(None) };
    let Some(entries) = table_rows.host_groups(column, minimum)? else { return Ok(None) };
    let mut records = Vec::with_capacity(entries.len());
    for entry in entries {
        let count = i64::try_from(entry.count)
            .map_err(|_| Error::internal("a stored host count exceeds BIGINT"))?;
        records.push(vec![
            Value::Varchar(entry.host),
            Accumulator::exact_avg(entry.bytes_sum, count, &LogicalType::Double).finish()?,
            Value::BigInt(count),
            Value::Varchar(entry.minimum),
        ]);
    }
    Ok(Some(records))
}

/// The leading groups of a one column count, read out of the column's frequency synopsis.
///
/// The synopsis lists the most common values of the column with the exact number of rows holding
/// each, and bounds every value it left out. So the `n` largest groups of `GROUP BY c` with a
/// `COUNT(*)` are all in the list whenever the `n`th count in it is strictly above that bound, and
/// then the answer is the list, with no row read and no table of a million groups built to throw
/// all but ten of them away. Every listed value that ties the `n`th count comes along, so the TopN
/// above still decides the ties the way it would have over the whole table.
fn native_value_frequencies(
    plan: &Plan,
    catalog: &dyn TableResolver<'_>,
    input: NodeRef,
    groups: Slice,
    aggregates: Slice,
    top: usize,
) -> Result<Option<NativePairFrequencies>> {
    let Some((table, index, columns)) = whole_table(plan, catalog, input)? else {
        return Ok(None);
    };
    let [group] = plan.expr_list(groups) else { return Ok(None) };
    let Some(&ColumnExpr { binding }) = plan.expr_as::<ColumnExpr>(*group) else {
        return Ok(None);
    };
    let [aggregate] = plan.expr_list(aggregates) else { return Ok(None) };
    let Some(&AggregateExpr { name, args, distinct, filter }) =
        plan.expr_as::<AggregateExpr>(*aggregate)
    else {
        return Ok(None);
    };
    if top == 0
        || binding.table != index
        || plan.string(name) != "count_star"
        || !plan.expr_list(args).is_empty()
        || distinct
        || filter.is_some()
    {
        return Ok(None);
    }
    let Some(field) = plan.field_list(columns).get(binding.column as usize) else {
        return Ok(None);
    };
    let Some(column) = table.column_index(&field.name) else { return Ok(None) };
    if table.schema().get(column).map(|stored| &stored.ty) != Some(plan.expr_type(*group)) {
        return Ok(None);
    }
    let Some(table_rows) = crate::cask_rows(table) else { return Ok(None) };
    let Some(prefix) = table_rows.frequency_prefix(column)? else { return Ok(None) };
    let mut counts = prefix.entries.iter().map(|(_, count)| *count).collect::<Vec<_>>();
    if counts.len() < top {
        return Ok(None);
    }
    counts.select_nth_unstable_by(top - 1, |left, right| right.cmp(left));
    let boundary = counts[top - 1];
    if boundary <= prefix.omitted_max {
        return Ok(None);
    }
    let entries = prefix
        .entries
        .into_iter()
        .filter(|(_, count)| *count >= boundary)
        .map(|(value, count)| (vec![value], count))
        .collect();
    Ok(Some(NativePairFrequencies { entries }))
}

/// Exact two-key counts over bounded heavy-hitter rows, certified against the omitted maximum.
fn native_pair_frequencies(
    plan: &Plan,
    catalog: &dyn TableResolver<'_>,
    input: NodeRef,
    groups: Slice,
    aggregates: Slice,
    top: usize,
) -> Result<Option<NativePairFrequencies>> {
    let Some(logical::Get { catalog: database, schema, table, index, columns, .. }) =
        (plan.node(input)).downcast_ref::<logical::Get>().copied()
    else {
        return Ok(None);
    };
    let [first_expr, second_expr] = plan.expr_list(groups) else { return Ok(None) };
    let Some(&ColumnExpr { binding: first }) = plan.expr_as::<ColumnExpr>(*first_expr) else {
        return Ok(None);
    };
    let Some(&ColumnExpr { binding: second }) = plan.expr_as::<ColumnExpr>(*second_expr) else {
        return Ok(None);
    };
    if first.table != index
        || second.table != index
        || plan.expr_type(*first_expr) != &LogicalType::BigInt
        || plan.expr_type(*second_expr) != &LogicalType::Varchar
    {
        return Ok(None);
    }
    let [aggregate] = plan.expr_list(aggregates) else { return Ok(None) };
    let Some(&AggregateExpr { name, args, distinct, filter }) =
        plan.expr_as::<AggregateExpr>(*aggregate)
    else {
        return Ok(None);
    };
    if top == 0
        || plan.string(name) != "count_star"
        || !plan.expr_list(args).is_empty()
        || distinct
        || filter.is_some()
    {
        return Ok(None);
    }
    let fields = plan.field_list(columns);
    let Some(first_field) = fields.get(first.column as usize) else { return Ok(None) };
    let Some(second_field) = fields.get(second.column as usize) else { return Ok(None) };
    let table = catalog.resolve_table(plan.string(database), plan.string(schema), plan.string(table))?;
    let Some(first_column) = table.column_index(&first_field.name) else { return Ok(None) };
    let Some(second_column) = table.column_index(&second_field.name) else { return Ok(None) };
    let Some(table_rows) = crate::cask_rows(table) else { return Ok(None) };
    if let Some(entries) = table_rows.top_pair_frequencies(first_column, second_column, top)? {
        return Ok(Some(NativePairFrequencies { entries }));
    }
    let Some(occurrences) = table_rows.frequency_occurrences(first_column)? else {
        return Ok(None);
    };
    let (anchors, anchor_indices, second_values, dictionary) = if !occurrences
        .anchor_indices
        .is_empty()
        && occurrences.anchor_indices.len() == occurrences.ordinals.len()
    {
        let Some((second_values, dictionary)) =
            table_rows.stable_codes_at(second_column, &occurrences.ordinals)?
        else {
            return Ok(None);
        };
        if occurrences.anchors.iter().any(|value| !matches!(value, Value::BigInt(_) | Value::Null))
            || occurrences
                .anchor_indices
                .iter()
                .any(|&entry| entry as usize >= occurrences.anchors.len())
        {
            return Err(Error::internal("a BIGINT frequency anchor has another type"));
        }
        (occurrences.anchors, occurrences.anchor_indices, second_values, dictionary)
    } else {
        let Some(rows) = table_rows.stable_pair_codes_at(
            first_column,
            second_column,
            &occurrences.ordinals,
        )?
        else {
            return Ok(None);
        };
        let mut anchors = Vec::new();
        let mut by_anchor = HashMap::<Option<i64>, u16, BuildHasherDefault<Digest>>::default();
        let mut anchor_indices = Vec::with_capacity(rows.first.len());
        for value in rows.first {
            let value = value
                .map(|value| {
                    i64::try_from(value).map_err(|_| {
                        Error::internal("a BIGINT frequency occurrence is out of range")
                    })
                })
                .transpose()?;
            let entry = match by_anchor.get(&value) {
                Some(&entry) => entry,
                None => {
                    let entry = u16::try_from(anchors.len())
                        .map_err(|_| Error::internal("too many frequency anchors"))?;
                    anchors.push(value.map_or(Value::Null, Value::BigInt));
                    by_anchor.insert(value, entry);
                    entry
                }
            };
            anchor_indices.push(entry);
        }
        (anchors, anchor_indices, rows.second, rows.dictionary)
    };
    if anchor_indices.len() != second_values.len() {
        return Err(Error::internal("a stable pair fetch returned columns of different lengths"));
    }
    let mut counts = HashMap::<(u16, Option<u32>), u64, BuildHasherDefault<Digest>>::default();
    for (anchor, second) in anchor_indices.into_iter().zip(second_values) {
        *counts.entry((anchor, second)).or_default() += 1;
    }
    let mut boundaries = counts.values().copied().collect::<Vec<_>>();
    if boundaries.len() < top {
        return Ok(None);
    }
    boundaries.select_nth_unstable_by(top - 1, |left, right| right.cmp(left));
    let boundary = boundaries[top - 1];
    if boundary <= occurrences.omitted_max {
        return Ok(None);
    }
    let mut entries = Vec::new();
    for ((anchor, second), count) in counts {
        if count < boundary {
            continue;
        }
        let first = anchors
            .get(anchor as usize)
            .cloned()
            .ok_or_else(|| Error::internal("a frequency anchor index is outside its values"))?;
        let second = match second {
            Some(code) => Value::Varchar(
                dictionary
                    .try_text_at(code as usize)?
                    .ok_or_else(|| Error::internal("a string frequency code is null"))?
                    .to_owned(),
            ),
            None => Value::Null,
        };
        entries.push((vec![first, second], count));
    }
    Ok(Some(NativePairFrequencies { entries }))
}

/// Any `wanted` whole groups of a count under a limit with no order, taken from the rows of the
/// values one key's frequency synopsis kept rows for.
///
/// A limit with no order may answer any of the groups, and a group holding one of those values has
/// every one of its rows among the kept rows, so its count is exact once the rows of its value are
/// read. The values are read one at a time from the one held by the fewest rows, and the rest of
/// the table is never read once enough groups are whole.
fn native_any_groups(
    plan: &Plan,
    catalog: &dyn TableResolver<'_>,
    input: NodeRef,
    groups: Slice,
    aggregates: Slice,
    wanted: usize,
) -> Result<Option<NativePairFrequencies>> {
    if wanted == 0 {
        return Ok(None);
    }
    let Some(anchored) = Anchored::new(plan, catalog, input, groups, aggregates)? else {
        return Ok(None);
    };
    let occurrences = &anchored.occurrences;
    let mut counts = RowMap::<u64>::default();
    if occurrences.anchor_indices.len() == occurrences.ordinals.len() {
        let values = occurrences.anchor_indices.iter().copied().max().map_or(0, usize::from);
        let mut rows = vec![Vec::new(); values + 1];
        for (&ordinal, &anchor) in occurrences.ordinals.iter().zip(&occurrences.anchor_indices) {
            rows[usize::from(anchor)].push(ordinal);
        }
        for ordinals in rows.iter().rev() {
            anchored.count(ordinals, &mut counts)?;
            if counts.len() >= wanted {
                break;
            }
        }
    } else {
        anchored.count(&occurrences.ordinals, &mut counts)?;
    }
    if counts.len() < wanted {
        return Ok(None);
    }
    let entries = counts.into_iter().take(wanted).map(|(key, count)| (key.0, count)).collect();
    Ok(Some(NativePairFrequencies { entries }))
}

/// The most rows [`native_coded_counts`] fetches, a quarter of what the synopsis of a numeric
/// column keeps the ordinals of, since these are found by reading the codes of every part first.
const CODED_ROWS: u64 = 32_768;

/// The leading groups of a count grouped by a string column with a frequency synopsis and a signed
/// integer column, counted over only the rows of the string values that synopsis lists.
///
/// A group holds no more rows than the value of the string key it has, and a filter only takes
/// rows away, so a group whose value the synopsis left out holds no more rows than the synopsis
/// bound. The rows of the listed values are found by their codes, the integer is read beside them
/// in the same pass, and the answer stands when the `n`th count is strictly above that bound. On
/// ClickBench 15 that is about twelve thousand rows of a million, where the aggregate it replaces
/// scattered the hundred and thirty thousand rows the filter kept into a hundred thousand groups.
///
/// The filter has to be equality tests of the string key and nothing else, `SearchPhrase <> ''`
/// there, since those are settled by leaving the values they reject out and no row is evaluated.
/// One key is left to the aggregate, which counts codes as fast as the scan here reads them.
fn native_coded_counts(
    plan: &Plan,
    catalog: &dyn TableResolver<'_>,
    input: NodeRef,
    groups: Slice,
    aggregates: Slice,
    top: usize,
) -> Result<Option<NativePairFrequencies>> {
    let (source, predicate) = {
        if let Some(logical::Filter { input, predicate }) =
            (plan.node(input)).downcast_ref::<logical::Filter>().copied()
        {
            (input, Some(predicate))
        } else {
            (input, None)
        }
    };
    let Some((table, index, columns)) = whole_table(plan, catalog, source)? else {
        return Ok(None);
    };
    let [aggregate] = plan.expr_list(aggregates) else { return Ok(None) };
    let Some(&AggregateExpr { name, args, distinct, filter }) =
        plan.expr_as::<AggregateExpr>(*aggregate)
    else {
        return Ok(None);
    };
    let keys = plan.expr_list(groups);
    if top == 0
        || keys.is_empty()
        || plan.string(name) != "count_star"
        || !plan.expr_list(args).is_empty()
        || distinct
        || filter.is_some()
    {
        return Ok(None);
    }
    let fields = plan.field_list(columns);
    let mut stored = Vec::with_capacity(fields.len());
    for field in fields {
        let Some(column) = table.column_index(&field.name) else { return Ok(None) };
        stored.push(column);
    }
    let mut found = None;
    for &key in keys {
        if let Some(&ColumnExpr { binding }) = plan.expr_as::<ColumnExpr>(key)
            && binding.table == index
            && plan.expr_type(key) == &LogicalType::Varchar
            && let Some(&column) = stored.get(binding.column as usize)
            && let Some(codes) = crate::cask_rows(table).and_then(|r| r.frequency_codes(column).transpose()).transpose()?
        {
            found = Some((binding, column, codes));
            break;
        }
    }
    let Some((binding, column, codes)) = found else { return Ok(None) };
    let Some(table_rows) = crate::cask_rows(table) else { return Ok(None) };
    let Some(prefix) = table_rows.frequency_prefix(column)? else { return Ok(None) };
    if prefix.entries.len() != codes.entries.len() {
        return Ok(None);
    }
    // The values the filter tests the key against, each with whether it keeps rows equal to it.
    let mut tests = Vec::new();
    let mut untested = false;
    if let Some(predicate) = predicate {
        let conjuncts = match plan.expr_as::<ConjunctionExpr>(predicate) {
            Some(&ConjunctionExpr { op: ConjunctionOp::And, children }) => plan.expr_list(children),
            _ => std::slice::from_ref(&predicate),
        };
        for &conjunct in conjuncts {
            let Some(&CompareExpr { op, left, right }) = plan.expr_as::<CompareExpr>(conjunct)
            else {
                continue;
            };
            let keeps = match op {
                CompareOp::Equal => true,
                CompareOp::NotEqual => false,
                _ => continue,
            };
            let value = if let (Some(col), Some(val)) =
                (plan.expr_as::<ColumnExpr>(left), plan.expr_as::<ConstantExpr>(right))
                && col.binding == binding
            {
                plan.value(val.value)
            } else if let (Some(val), Some(col)) =
                (plan.expr_as::<ConstantExpr>(left), plan.expr_as::<ColumnExpr>(right))
                && col.binding == binding
            {
                plan.value(val.value)
            } else {
                continue;
            };
            // Only a string is compared the way the filter will compare it.
            if !matches!(value, Value::Varchar(_)) {
                continue;
            }
            tests.push((value, keeps));
        }
        untested = tests.len() < conjuncts.len();
    }
    let mut bound = codes.omitted_max;
    let mut wanted = Vec::new();
    let mut held = Vec::new();
    for ((value, _), &(code, count)) in prefix.entries.iter().zip(&codes.entries) {
        // A null is rejected by any comparison, and a value by a test it fails.
        if (!tests.is_empty() && value.is_null())
            || tests.iter().any(|&(against, keeps)| (value == against) != keeps)
        {
            continue;
        }
        match code {
            Some(code) => {
                wanted.push(code);
                held.push(count);
            }
            // Its rows are not found by a code, so it is left out and bounds what it could hold.
            None => bound = bound.max(count),
        }
    }
    // No group holds more rows than its value, so too few values above the bound is too few
    // groups that could be.
    let rows = held.iter().sum::<u64>();
    let leaders = held.iter().filter(|&&count| count > bound).count();
    if leaders < top || rows > CODED_ROWS {
        return Ok(None);
    }
    // A small integer beside the string, with a filter the tests above already settle, is read in
    // the same pass as the codes, and the groups are counted without making a string of either.
    let signed = match keys {
        &[left, right] if !untested => {
            let (other, first) =
                if is_binding(plan, left, binding) { (right, false) } else { (left, true) };
            match plan.expr_as::<ColumnExpr>(other) {
                Some(&ColumnExpr { binding: beside })
                    if beside.table == index
                        && beside != binding
                        && matches!(
                            plan.expr_type(other),
                            LogicalType::TinyInt
                                | LogicalType::SmallInt
                                | LogicalType::Integer
                                | LogicalType::BigInt
                        ) =>
                {
                    stored.get(beside.column as usize).map(|&at| (at, plan.expr_type(other), first))
                }
                _ => None,
            }
        }
        _ => None,
    };
    let Some((other, ty, first)) = signed else { return Ok(None) };
    let Some(found) = crate::cask_rows(table).and_then(|r| r.coded_rows(column, other, &wanted).transpose()).transpose()? else {
        return Ok(None);
    };
    // The synopsis counts are exact, so any other number of rows means the codes are not the ones
    // the parts carry, and the answer is left to the rows.
    if found.codes.len() as u64 != rows {
        return Ok(None);
    }
    signed_coded_counts(&found, ty, first, bound, top)
}

/// Whether `expr` is the column `binding` names.
fn is_binding(plan: &Plan, expr: ExprRef, binding: ColumnBinding) -> bool {
    plan.expr_as::<ColumnExpr>(expr).is_some_and(|held| held.binding == binding)
}

/// The groups of [`native_coded_counts`] when the other key is a signed integer read beside the
/// codes, counted by the pair of the two and named as values only for the groups that lead.
fn signed_coded_counts(
    found: &CodedRows,
    ty: &LogicalType,
    first: bool,
    bound: u64,
    top: usize,
) -> Result<Option<NativePairFrequencies>> {
    let Some(dictionary) = &found.dictionary else { return Ok(None) };
    if found.others.len() != found.codes.len() {
        return Ok(None);
    }
    let mut counts = HashMap::<(Option<i128>, u32), u64, BuildHasherDefault<Digest>>::default();
    for (&other, &code) in found.others.iter().zip(&found.codes) {
        *counts.entry((other, code)).or_default() += 1;
    }
    let mut boundaries = counts.values().copied().collect::<Vec<_>>();
    if boundaries.len() < top {
        return Ok(None);
    }
    boundaries.select_nth_unstable_by(top - 1, |left, right| right.cmp(left));
    let boundary = boundaries[top - 1];
    if boundary <= bound {
        return Ok(None);
    }
    let mut entries = Vec::new();
    for ((other, code), count) in counts {
        if count < boundary {
            continue;
        }
        let other = match other {
            Some(value) => signed_value(ty, value)?,
            None => Value::Null,
        };
        let text = Value::Varchar(
            dictionary
                .try_text_at(code as usize)?
                .ok_or_else(|| Error::internal("a string frequency code is null"))?
                .to_owned(),
        );
        let key = if first { vec![other, text] } else { vec![text, other] };
        entries.push((key, count));
    }
    Ok(Some(NativePairFrequencies { entries }))
}

/// A signed integer read out of a column, as the value of the column's type.
fn signed_value(ty: &LogicalType, value: i128) -> Result<Value> {
    let range = || Error::internal("a signed column value is out of its type's range");
    Ok(match ty {
        LogicalType::TinyInt => Value::TinyInt(i8::try_from(value).map_err(|_| range())?),
        LogicalType::SmallInt => Value::SmallInt(i16::try_from(value).map_err(|_| range())?),
        LogicalType::Integer => Value::Integer(i32::try_from(value).map_err(|_| range())?),
        LogicalType::BigInt => Value::BigInt(i64::try_from(value).map_err(|_| range())?),
        _ => return Err(Error::internal("a signed key has a type that is not a signed integer")),
    })
}

/// A count grouped by keys one of which is a column whose frequency synopsis kept the rows of its
/// leading values, ready to count the groups over any of those rows.
struct Anchored<'a> {
    rows: &'a Rows,
    types: Vec<LogicalType>,
    stored: Vec<usize>,
    prepared: Prepared,
    occurrences: brew_storage::persisted::FrequencyOccurrences,
}

impl<'a> Anchored<'a> {
    fn new(
        plan: &Plan,
        catalog: &dyn TableResolver<'a>,
        input: NodeRef,
        groups: Slice,
        aggregates: Slice,
    ) -> Result<Option<Self>> {
        let Some((table, index, columns)) = whole_table(plan, catalog, input)? else {
            return Ok(None);
        };
        let [aggregate] = plan.expr_list(aggregates) else { return Ok(None) };
        let Some(&AggregateExpr { name, args, distinct, filter }) =
            plan.expr_as::<AggregateExpr>(*aggregate)
        else {
            return Ok(None);
        };
        let keys = plan.expr_list(groups);
        if keys.is_empty()
            || plan.string(name) != "count_star"
            || !plan.expr_list(args).is_empty()
            || distinct
            || filter.is_some()
        {
            return Ok(None);
        }
        let fields = plan.field_list(columns);
        let mut stored = Vec::with_capacity(fields.len());
        for field in fields {
            let Some(column) = table.column_index(&field.name) else { return Ok(None) };
            stored.push(column);
        }
        let Some(rows) = crate::cask_rows(table) else { return Ok(None) };
        let mut anchored = None;
        for &key in keys {
            if let Some(&ColumnExpr { binding: column }) = plan.expr_as::<ColumnExpr>(key)
                && column.table == index
                && let Some(&at) = stored.get(column.column as usize)
                && let Some(occurrences) = rows.frequency_occurrences(at)?
            {
                anchored = Some(occurrences);
                break;
            }
        }
        let Some(occurrences) = anchored else { return Ok(None) };
        let schema = Schema::numbered(fields.to_vec(), index);
        let Ok(prepared) = Prepared::new(plan, keys, &schema) else { return Ok(None) };
        let types = fields.iter().map(|field| field.ty.clone()).collect();
        Ok(Some(Self { rows, types, stored, prepared, occurrences }))
    }

    /// Adds the rows at `ordinals` to the count of the group each of them falls in.
    fn count(&self, ordinals: &[u64], counts: &mut RowMap<u64>) -> Result<()> {
        let mut scratch = Scratch::default();
        let mut vectors = Vec::with_capacity(self.stored.len());
        for ordinals in ordinals.chunks(VECTOR_SIZE) {
            let chunk = self.rows.rows_at(&self.types, &self.stored, ordinals)?;
            vectors.clear();
            self.prepared.evaluate(&chunk, &mut scratch, &mut vectors)?;
            for row in 0..ordinals.len() {
                let key =
                    vectors.iter().map(|vector| vector.try_value_at(row)).collect::<Result<_>>()?;
                *counts.entry(Key(key)).or_default() += 1;
            }
        }
        Ok(())
    }
}

/// One end of a limit, ready to run.
///
/// A number the binder worked out comes over as it is. One it could not is an expression over the
/// limit's own input, because the binder put the value in a column of every row that reaches here,
/// and it is compiled now so that the first chunk has nothing to do but evaluate it.
fn edge(plan: &Plan, bound: brew_logical_planner::Bound, input: &Schema) -> Result<Edge> {
    Ok(match bound {
        brew_logical_planner::Bound::All => Edge::All,
        brew_logical_planner::Bound::Rows(rows) => Edge::Rows(rows),
        brew_logical_planner::Bound::Read(expr) => Edge::Read(Box::new(Prepared::one(plan, expr, input)?)),
    })
}

/// The share of a limit written as a percentage, ready to run, and the same rule as [`edge`].
fn portion(plan: &Plan, share: brew_logical_planner::Share, input: &Schema) -> Result<Portion> {
    Ok(match share {
        brew_logical_planner::Share::Percent(percent) => Portion::Percent(percent),
        brew_logical_planner::Share::Read(expr) => Portion::Read(Box::new(Prepared::one(plan, expr, input)?)),
    })
}

/// The stored table one node reads straight through, with no filter and nothing else in the way.
///
/// Everything below answers questions about a whole table, so a node that drops rows or invents
/// them has to stop the search here. A `Get` is the only node that reads a table and changes
/// nothing about it.
///
/// Either kind of table, because both keep statistics now. A file has a directory per stripe and a
/// table in memory has a zone map per chunk and a sketch and a tally per column, and the questions
/// below are asked of `Rows` rather than of one or the other, so a table that cannot answer one of
/// them says so and the caller goes and reads the rows.
fn whole_table<'a>(
    plan: &Plan,
    catalog: &dyn TableResolver<'a>,
    node: NodeRef,
) -> Result<Option<(&'a dyn TableStorage, u32, Slice)>> {
    let Some(logical::Get { catalog: database, schema, table, index, columns, .. }) =
        (plan.node(node)).downcast_ref::<logical::Get>().copied()
    else {
        return Ok(None);
    };
    let table = catalog.resolve_table(plan.string(database), plan.string(schema), plan.string(table))?;
    Ok(Some((table, index, columns)))
}

/// The stored table one node under `node` reads, found by the table index its columns are bound to.
///
/// A link join's child is a scan and may be a scan under a filter, because a row id survives a
/// filter as the selection is applied to the sequence that carries it. So the search is down the
/// tree rather than at the top of it, and what it matches on is the index the join's own condition
/// named, which is the only thing that says which scan is the one the link is indexed by.
fn scanned<'a>(
    plan: &Plan,
    catalog: &dyn TableResolver<'a>,
    node: NodeRef,
    index: u32,
) -> Result<Option<(&'a dyn TableStorage, Slice)>> {
    if let Some((table, found, columns)) = whole_table(plan, catalog, node)?
        && found == index
    {
        return Ok(Some((table, columns)));
    }
    for child in plan.node(node).inputs() {
        if let Some(found) = scanned(plan, catalog, child, index)? {
            return Ok(Some(found));
        }
    }
    Ok(None)
}

/// What turns a join's build side into exact driving rows, when the join is over a stored link, or
/// into an exact test of the driving column when the parent has a key map and there is no link.
///
/// docs/specs/graph/05-execution.md section 5.4, and the conditions that make it exact rather than
/// approximately right. The build side's key has to be the parent's stored key column, read as it
/// is, so that every key on that side is a key the parent's key map holds. It can come up through
/// joins as well as filters and projections, which is the shape of Q3 and Q5 where `orders` is
/// joined to a filtered `customer` before `lineitem` is joined to it, because a key the map does not
/// hold sends the join back to the filter and so the walk only has to find which table the values
/// were read from, not prove that every one of them is still a row of it. The driving column has
/// to be the child's stored column the link was built over, so that the link says which parent
/// every driving row's value names. And both tables have to be one committed file each, so that a
/// row's position in the scan is its `rid`. The join kind and the null rule were settled by the
/// operator before this was asked, the same as for the filter.
///
/// `None` on anything else, which is a join that gets the Bloom filter it always got. A catalog
/// error is `None` as well rather than a failed query, because the only thing lost is a faster path.
fn exact(
    plan: &Plan,
    catalog: &dyn TableResolver<'_>,
    parent: Option<(NodeRef, ExprRef)>,
    driving: NodeRef,
    binding: ColumnBinding,
) -> Option<Exact> {
    let parent = match parent {
        Some((parent, key)) => {
            let Some(&ColumnExpr { binding: key }) = plan.expr_as::<ColumnExpr>(key) else {
                return None;
            };
            Some((parent, key))
        }
        None => None,
    };
    let (child_table, child_columns) = scanned(plan, catalog, driving, binding.table).ok()??;
    let child_column = stored_column(plan, child_table, binding.table, child_columns, binding)?;
    let keyed = parent.and_then(|(parent, key)| {
        let key = traced(plan, parent, key)?;
        let (parent_table, parent_columns) = scanned(plan, catalog, parent, key.table).ok()??;
        let parent_rows = crate::cask_rows(parent_table)?.stored()?;
        let parent_column = stored_column(plan, parent_table, key.table, parent_columns, key)?;
        parent_rows.holds_key_map(parent_column).then_some((parent_table, parent_column))
    });
    let Some((parent_table, parent_column)) =
        keyed.or_else(|| linked_parent(catalog, child_table, child_column))
    else {
        // A build side that is not a stored parent, joined to the driving table's own unique key,
        // is turned into driving rows by that key's map. See `sideways::owned`.
        let child_rows = crate::cask_rows(child_table)?.stored_arc()?;
        return (parent.is_some() && child_rows.holds_key_map(child_column))
            .then(|| Exact::own(child_rows, child_column));
    };
    let parent_rows = crate::cask_rows(parent_table)?.stored_arc()?;
    // No link is a join that still has the key map, and the key map alone is enough for an exact
    // test of the driving column's values, see `sideways::Domain`. A link over the budget is not in
    // the file, and neither is one for a child that is not one committed file. Both are read when
    // the build side first asks, see `sideways::Exact`.
    let child = crate::cask_rows(child_table).and_then(Rows::stored_arc).map(|child_rows| {
        let edge = brew_storage::graph_model::Edge {
            child: child_table.table_name().to_owned(),
            child_column,
            parent: parent_table.table_name().to_owned(),
            parent_column,
        };
        (child_rows, edge)
    });
    Some(Exact::stored(Stored { parent: parent_rows, column: parent_column, child }))
}

/// The parent the driving column's stored link points into, when that parent has a key map over
/// the column the link was built against.
///
/// This is how a build side whose key is not a parent's key column gets an exact set all the same.
/// On TPC-H q21 the build side is lines of `lineitem` and the driving side is `lineitem` again,
/// joined on `l_orderkey`. Neither side is `orders`, but every value either side holds is an order
/// key, and the driving column's link says which order each driving row names. So the build side's
/// keys go through the key map of `orders` to a set of orders and that set goes through the link to
/// the driving rows, the same as when the build side is `orders` itself. A build key that is not a
/// key of the parent is not in the key map, and the lookup that finds that out sends the join back
/// to the filter, see `sideways::held_parents`, so nothing here has to prove that the build side's
/// values are parent keys.
///
/// A column whose forward link did not fit the budget can still have its backward adjacency, and
/// that names the parent the same way. TPC-H q20 is the case: the semi join of `lineitem` to the
/// pairs of `partsupp` has `partsupp` on its build side, whose key map is over no single column, and
/// the link from `l_partkey` to `part` was over the budget. The adjacency was in the file, and
/// without it the 2,127 parts the build side holds tested about a million rows of `lineitem` read
/// for the year, where the adjacency lists the 63,832 rows they reach.
fn linked_parent<'a>(
    catalog: &dyn TableResolver<'a>,
    child: &dyn TableStorage,
    child_column: usize,
) -> Option<(&'a dyn TableStorage, usize)> {
    let rows = crate::cask_rows(child)?.stored()?;
    let (name, column) = rows.link_parent(child_column).or_else(|| rows.adjacency_parent(child_column))?;
    let parent = catalog.resolve_table(child.catalog_name(), child.schema_name(), &name).ok()?;
    crate::cask_rows(parent)?.stored()?.holds_key_map(column).then_some((parent, column))
}

/// The most children one parent may have for a join to walk to its siblings.
///
/// Every row of the chunk becomes a pair per sibling, so a parent with thousands of children turns
/// one chunk into millions of pairs, which a hash join would have matched up without making. The
/// bound is on the parent with the most, as the file measured it, because one of those in a chunk
/// is enough.
const MOST_SIBLINGS: u64 = 64;

/// Whether a semi or an anti join of `plan` is one the vectorized engine answers by walking each row
/// to its siblings through a link, with `GRAPH_REDUCTION` on. The compiled engine has no walk yet,
/// and the hash join it would run instead reads the whole child table a second time.
#[must_use]
pub fn walks_siblings(plan: &Plan, catalog: &dyn TableResolver<'_>) -> bool {
    fn walks(plan: &Plan, catalog: &dyn TableResolver<'_>, node: NodeRef) -> bool {
        if let Some(logical::Join { right, kind, conditions, .. }) =
            (plan.node(node)).downcast_ref::<logical::Join>().copied()
            && walk(plan, catalog, kind, right, conditions).is_some()
        {
            return true;
        }
        plan.node(node).inputs().any(|child| walks(plan, catalog, child))
    }
    walks(plan, catalog, plan.root())
}

/// The scans of `plan` that the vectorized engine answers by walking each row to its siblings, each as
/// its table index and the names of the columns the walk reads in its place.
///
/// The walk reads the columns its tests read and never the key it follows, which the link and the
/// key map answer. A page pool told the columns a statement reads twice holds a decoded part for
/// the second read, and counted off the plan alone the order key of TPC-H q21 is read three times
/// when it is read once. See `brew_storage_native::PagePool::rereads`.
#[must_use]
pub fn sibling_reads(plan: &Plan, catalog: &dyn TableResolver<'_>, session: &Session) -> Vec<(u32, Vec<String>)> {
    fn reads(plan: &Plan, catalog: &dyn TableResolver<'_>, node: NodeRef, out: &mut Vec<(u32, Vec<String>)>) {
        if let Some(logical::Join { right, kind, conditions, .. }) =
            (plan.node(node)).downcast_ref::<logical::Join>().copied()
            && let Some(walk) = walk(plan, catalog, kind, right, conditions)
        {
            out.push((walk.index, walk.read.into_iter().map(|(_, _, field)| field.name).collect()));
        }
        for child in plan.node(node).inputs() {
            reads(plan, catalog, child, out);
        }
    }
    let mut out = Vec::new();
    if session.rules().enabled(Rule::GraphReduction) {
        reads(plan, catalog, plan.root(), &mut out);
    }
    out
}

/// A semi or an anti join that can be answered by walking each row to its siblings, when it is one.
///
/// The other side has to be a scan of a stored child table under nothing but filters, and one of
/// the equalities has to hold that table's linked column equal to a column of the rows the join
/// keeps or drops. That link has to reach every child, since a child with no parent is one the
/// walk cannot find, and the parent has to have a key map over the column the link was built
/// against. The rest of the conditions and the filters over the child have to be more than that one
/// equality, because a join of equalities alone is a link join already and costs less, with one
/// exception: the one equality over the child table read whole, which only asks whether the row's
/// parent has a child at all.
/// See `crate::join::siblings`.
///
/// `None` on anything else, including a catalog error, because the join it falls back to is the
/// same hash join it always was.
fn walk(
    plan: &Plan,
    catalog: &dyn TableResolver<'_>,
    kind: JoinKind,
    right: NodeRef,
    conditions: Slice,
) -> Option<Walk> {
    if !matches!(kind, JoinKind::Semi | JoinKind::Anti) {
        return None;
    }
    let conditions = plan.expr_list(conditions);
    let mut tests = Vec::new();
    let mut node = right;
    while let Some(logical::Filter { input, predicate }) =
        (plan.node(node)).downcast_ref::<logical::Filter>().copied()
    {
        tests.push(predicate);
        node = input;
    }
    // The one equality over the child read whole is a test of whether the row's parent has a child
    // at all, which the link or the adjacency answers without the child table being read. TPC-H q22
    // asks for customers with no orders this way, and the hash join read all of `orders` for it.
    let bare = conditions.len() == 1 && tests.is_empty();
    // A filter on the child is a test the link cannot answer, the same as a condition of the join's
    // own. TPC-H q04 keeps an order when one of its lines came in after it was committed, and the
    // hash join gathered the orders of a quarter, read their lines through the reduction, took each
    // line's order key back from the link and the key map, and looked it up to mark the order.
    if !bare
        && tests.is_empty()
        && conditions.iter().all(|&condition| equated(plan, condition).is_some())
    {
        return None;
    }
    let (table, index, columns) = whole_table(plan, catalog, node).ok()??;
    let rows = crate::cask_rows(table)?.stored()?;
    // The equality the walk follows, which the siblings hold by construction and so is not tested.
    let (at, key, child_column) = conditions.iter().enumerate().find_map(|(at, &condition)| {
        let [first, second] = equated(plan, condition)?;
        let (child, other) = match (first.table == index, second.table == index) {
            (true, false) => (first, second),
            (false, true) => (second, first),
            _ => return None,
        };
        Some((at, other, stored_column(plan, table, index, columns, child)?))
    })?;
    let (parent, parent_column) = linked_parent(catalog, table, child_column)?;
    let parent_rows = crate::cask_rows(parent)?.stored()?;
    let edge = brew_storage::graph_model::Edge {
        child: table.table_name().to_owned(),
        child_column,
        parent: parent.table_name().to_owned(),
        parent_column,
    };
    let link = rows.shared_link(parent_rows, &edge)?;
    if link.linked() != link.children() {
        return None;
    }
    // No pair is made when there is nothing to test, so a parent with many children costs nothing.
    if !bare && rows.stored_degrees(child_column)?.highest() > MOST_SIBLINGS {
        return None;
    }
    let children = if link.form() == brew_storage::graph_model::link::Form::Monotone {
        Children::Runs(link)
    } else {
        Children::Listed(rows.shared_adjacency(parent_rows, &edge)?)
    };
    let keys = parent_rows.shared_key_map(parent_column)?;
    tests.extend(conditions.iter().enumerate().filter(|&(other, _)| other != at).map(|(_, &c)| c));
    // The columns of the table the tests read, each once, in the order they are first read.
    let fields = plan.field_list(columns);
    let mut read: Vec<(u32, usize, Field)> = Vec::new();
    let mut stored = true;
    for &test in &tests {
        plan.read_columns(test, &mut |_, binding| {
            if binding.table != index || read.iter().any(|&(column, ..)| column == binding.column) {
                return;
            }
            let found = stored_column(plan, table, index, columns, binding)
                .zip(fields.get(binding.column as usize));
            match found {
                Some((at, field)) => read.push((binding.column, at, field.clone())),
                None => stored = false,
            }
        });
    }
    let walk_rows = crate::cask_rows(table)?.clone();
    stored.then(|| Walk {
        kind,
        keys,
        children,
        rows: walk_rows,
        index,
        read,
        key,
        tests,
    })
}

/// The stored column under `node` that `binding` reads, through anything that passes it along.
///
/// A projection renames, so the binding becomes the column in its position, and an expression there
/// ends the walk because the values it makes are not a column's. Every other node either passes its
/// children's bindings through unchanged or makes a table of its own, and a binding into a table a
/// node made is found under none of its children, since a table index names one node in a plan. So
/// the walk goes into whichever child the binding turns up in and stops at the scan that made it.
fn traced(plan: &Plan, node: NodeRef, binding: ColumnBinding) -> Option<ColumnBinding> {
    {
        let matched_relation = plan.node(node);

        if let Some(logical::Get { index, .. }) =
            matched_relation.downcast_ref::<logical::Get>().copied()
        {
            (binding.table == index).then_some(binding)
        } else if let Some(logical::Project { input, index, exprs, .. }) =
            matched_relation.downcast_ref::<logical::Project>().copied()
        {
            {
                let binding = if binding.table == index {
                    let at = *plan.expr_list(exprs).get(binding.column as usize)?;
                    let Some(&ColumnExpr { binding: inner }) = plan.expr_as::<ColumnExpr>(at)
                    else {
                        return None;
                    };
                    inner
                } else {
                    binding
                };
                traced(plan, input, binding)
            }
        } else {
            plan.node(node).inputs().find_map(|child| traced(plan, child, binding))
        }
    }
}

/// The two columns one condition holds equal, when it is an equality between two columns.
///
/// Anything else is `None`, including one equality between a column and something computed, because
/// a link is indexed by a column and an expression over one is not that column.
fn equated(plan: &Plan, condition: ExprRef) -> Option<[ColumnBinding; 2]> {
    let Some(&CompareExpr { op: CompareOp::Equal, left, right }) =
        plan.expr_as::<CompareExpr>(condition)
    else {
        return None;
    };
    match (plan.expr_as::<ColumnExpr>(left), plan.expr_as::<ColumnExpr>(right)) {
        (Some(left), Some(right)) => Some([left.binding, right.binding]),
        _ => None,
    }
}

/// Which column of the stored table a binding into `index` names, by name rather than by position.
fn stored_column(
    plan: &Plan,
    table: &dyn TableStorage,
    index: u32,
    columns: Slice,
    binding: ColumnBinding,
) -> Option<usize> {
    if binding.table != index {
        return None;
    }
    let field = plan.field_list(columns).get(binding.column as usize)?;
    table.column_index(&field.name)
}

/// The stored column a grouping with no aggregates puts a whole table into groups by.
///
/// This is the shape `COUNT(DISTINCT column)` is planned as: one grouping that throws the rows away
/// and keeps the distinct values, with a count of those values over it. The one column it produces
/// is the group, so a binding into it names position zero and nothing else.
fn grouped_column<'a>(
    plan: &Plan,
    catalog: &dyn TableResolver<'a>,
    node: NodeRef,
) -> Result<Option<(&'a dyn TableStorage, u32, usize)>> {
    let Some(logical::Aggregate { input, index: produced, groups, aggregates }) =
        (plan.node(node)).downcast_ref::<logical::Aggregate>().copied()
    else {
        return Ok(None);
    };
    if !plan.expr_list(aggregates).is_empty() {
        return Ok(None);
    }
    let [group] = plan.expr_list(groups) else { return Ok(None) };
    let Some(&ColumnExpr { binding }) = plan.expr_as::<ColumnExpr>(*group) else {
        return Ok(None);
    };
    let Some((table, index, columns)) = whole_table(plan, catalog, input)? else {
        return Ok(None);
    };
    Ok(stored_column(plan, table, index, columns, binding).map(|column| (table, produced, column)))
}

/// A filter over a stored table whose rows the file can count without reading any of them.
///
/// The shape is one equality or inequality against a constant, over a column the file wrote a
/// frequency synopsis for. That synopsis is the leading distinct values of the column with an exact
/// count each and a bound on every value it left out, so which values the predicate keeps and how
/// many rows hold them are both already known for the values it lists, and the whole of
/// `WHERE AdvEngineID <> 0` is a walk over fourteen entries rather than a million.
///
/// A complete synopsis can give the row count for a filter. Grouped output still reads rows.
///
/// An incomplete one still answers when the constant is one of the values it lists. The rows that
/// equal it are its exact count, and the rows that differ from it are every row that is neither
/// null nor equal to it. That is the case that matters, because the synopsis keeps only the two
/// leading values of a column it saw whole, so `AdvEngineID <> 0` never had a complete list to walk.
struct CertainFilter {
    /// The leading values of the column the predicate names, with their exact row counts.
    entries: Vec<(Value, u64)>,
    /// How many rows any value outside `entries` can hold, and zero when there are none.
    omitted_max: u64,
    /// The constant the predicate compares against, never null.
    against: Value,
    /// Whether the predicate keeps the rows that differ rather than the ones that match.
    differs: bool,
    /// Every row of the table.
    rows: u64,
    /// The null rows of the column, when the file counted them.
    nulls: Option<u64>,
}

impl CertainFilter {
    /// How many rows the predicate keeps, or `None` if any entry cannot be decided.
    ///
    /// A listed constant needs only its own count. Anything else needs the complete list, since a
    /// value the synopsis left out is a value whose rows are missing from the sum, and a row count
    /// that is quietly short is worse than no row count at all.
    fn rows(&self) -> Option<u64> {
        if let Some((_, count)) = self.entries.iter().find(|(value, _)| value == &self.against) {
            if !self.differs {
                return Some(*count);
            }
            return self.rows.checked_sub(self.nulls?)?.checked_sub(*count);
        }
        if self.omitted_max != 0 {
            return None;
        }
        let mut kept = 0_u64;
        for (value, count) in &self.entries {
            if self.keeps(value)? {
                kept = kept.checked_add(*count)?;
            }
        }
        Some(kept)
    }

    /// Whether the predicate keeps the rows holding one value.
    ///
    /// `Value`'s `PartialEq` is Rust equality rather than SQL equality, and it says so, so leaning on
    /// it here needs an argument. The two places they differ are nulls, which it calls equal and SQL
    /// calls unknown, and NaNs, which it calls equal and SQL does not. Neither can arrive: a null is
    /// answered above without being compared, a null constant is turned away when the filter is
    /// recognised, and a float column never has a synopsis at all. What is left is integers, dates,
    /// timestamps and strings of one declared type, and for those two the two equalities are the same
    /// relation.
    fn keeps(&self, value: &Value) -> Option<bool> {
        // A null row answers unknown to both comparisons and a filter keeps neither, which is the one
        // thing a count over the entries would get wrong if it just compared.
        if value.is_null() {
            return Some(false);
        }
        if value.logical_type() != self.against.logical_type() {
            return None;
        }
        Some((value == &self.against) != self.differs)
    }
}

/// The filter above a stored table that [`CertainFilter`] can answer, if this node is one.
fn certain_filter(plan: &Plan, catalog: &dyn TableResolver<'_>, node: NodeRef) -> Result<Option<CertainFilter>> {
    let Some(logical::Filter { input, predicate }) =
        (plan.node(node)).downcast_ref::<logical::Filter>().copied()
    else {
        return Ok(None);
    };
    let Some((table, index, columns)) = whole_table(plan, catalog, input)? else {
        return Ok(None);
    };
    let Some(&CompareExpr { op, left, right }) = plan.expr_as::<CompareExpr>(predicate) else {
        return Ok(None);
    };
    let differs = match op {
        CompareOp::Equal => false,
        CompareOp::NotEqual => true,
        _ => return Ok(None),
    };
    // Written either way round is the same question, since neither side depends on the other.
    let (binding, constant) = if let (Some(col), Some(val)) =
        (plan.expr_as::<ColumnExpr>(left), plan.expr_as::<ConstantExpr>(right))
    {
        (col.binding, val.value)
    } else if let (Some(val), Some(col)) =
        (plan.expr_as::<ConstantExpr>(left), plan.expr_as::<ColumnExpr>(right))
    {
        (col.binding, val.value)
    } else {
        return Ok(None);
    };
    let against = plan.value(constant).clone();
    // A null constant makes the comparison unknown for every row whatever the column holds, so the
    // answer is no rows and it is not worth a shape of its own. The operator says so already.
    if against.is_null() {
        return Ok(None);
    }
    let Some(column) = stored_column(plan, table, index, columns, binding) else {
        return Ok(None);
    };
    let Some(table_rows) = crate::cask_rows(table) else { return Ok(None) };
    let Some(prefix) = table_rows.frequency_prefix(column)? else { return Ok(None) };
    let (entries, omitted_max) = (prefix.entries, prefix.omitted_max);
    let rows = table_rows.len() as u64;
    let nulls = table_rows.null_count(column)?;
    Ok(Some(CertainFilter { entries, omitted_max, against, differs, rows, nulls }))
}

/// A catalog ceiling for a scan through operators that can only keep or remove rows. Joins and
/// expanding operators have no ceiling here, so their counts retain the general spilling table.
fn count_scan_bound(plan: &Plan, catalog: &dyn TableResolver<'_>, node: NodeRef) -> Result<Option<u64>> {
    {
        let matched_relation = plan.node(node);

        if matched_relation.is::<logical::Get>() {
            known_rows(plan, catalog, node)
        } else if let Some((input,)) = matched_relation
            .downcast_ref::<logical::Filter>()
            .copied()
            .map(|logical::Filter { input, .. }| (input,))
            .or_else(|| {
                matched_relation
                    .downcast_ref::<logical::Project>()
                    .copied()
                    .map(|logical::Project { input, .. }| (input,))
            })
        {
            count_scan_bound(plan, catalog, input)
        } else {
            Ok(None)
        }
    }
}

/// How many rows a node produces, when that can be known without producing them.
///
/// A `Get` knows because the file wrote down its row count. A grouping with no aggregates knows when
/// the file knows how many distinct values the grouping column has, which for a string column of
/// this format it does exactly, because the dictionary holds every distinct value once and holds
/// nothing else. That is the difference between reading the answer and building a hash table with a
/// hundred thousand rows in it.
///
/// A filter knows when it is one comparison against a constant over a column with a complete
/// frequency synopsis, because then the file already holds how many rows every value has and the
/// predicate only has to pick which of them count.
///
/// `None` means go and count them.
fn known_rows(plan: &Plan, catalog: &dyn TableResolver<'_>, node: NodeRef) -> Result<Option<u64>> {
    if let Some((table, _, _)) = whole_table(plan, catalog, node)? {
        return Ok(crate::cask_rows(table).map(|r| r.len() as u64));
    }
    if let Some(filter) = certain_filter(plan, catalog, node)? {
        return Ok(filter.rows());
    }
    let Some((table, _, column)) = grouped_column(plan, catalog, node)? else { return Ok(None) };
    let Some(table_rows) = crate::cask_rows(table) else { return Ok(None) };
    let Some(distinct) = table_rows.distinct_values(column)? else { return Ok(None) };
    // A grouping puts every null in a group of its own and a distinct count does not count it, so a
    // column with a null in it has one group more than it has distinct values. Both numbers are
    // exact, so adding them is exact too, and a file that answers the second answers the first.
    let Some(table_rows) = crate::cask_rows(table) else { return Ok(None) };
    let Some(nulls) = table_rows.null_count(column)? else { return Ok(None) };
    Ok(Some(distinct.saturating_add(u64::from(nulls > 0))))
}

/// Every aggregate of a whole table aggregation, answered from the statistics of the table.
///
/// `None` the moment one of them cannot be, because a query that reads the rows for one aggregate
/// may as well read them for all of them. What is answerable here is deliberately small and exact.
/// A count is a number the table wrote down, a distinct count is the size of a dictionary that holds
/// every distinct value once, the extremes of a string column are the two ends of the order written
/// beside that dictionary, and the extremes and the total of an integer column are the per chunk or
/// per stripe ranges added up. None of these is a sketch and none of them is a bound that is allowed
/// to be wide, so none of them can be off by one.
///
/// A table in memory answers the counts, the extremes and the total out of the zone map it builds as
/// each chunk arrives, and a native file answers all of those and the two that need a persisted
/// synopsis. Neither path decides anything here: the question goes to `Rows` and a table that cannot
/// answer it says so, which is what sends the query off to read the rows.
///
/// The one thing this does not do is decide differently from the operators. A sum and an average
/// finish through the state a grouped aggregation would have built, so the rounding, the overflow
/// and the answer for a column with no rows in it are the operator's rather than a second opinion.
fn stored_summary(
    plan: &Plan,
    catalog: &dyn TableResolver<'_>,
    input: NodeRef,
    groups: Slice,
    aggregates: Slice,
) -> Result<Option<Vec<Value>>> {
    if !plan.expr_list(groups).is_empty() || plan.expr_list(aggregates).is_empty() {
        return Ok(None);
    }
    let below = whole_table(plan, catalog, input)?;
    let mut values = Vec::with_capacity(plan.expr_list(aggregates).len());
    for &aggregate in plan.expr_list(aggregates) {
        let Some(&AggregateExpr { name, args, distinct, filter: None }) =
            plan.expr_as::<AggregateExpr>(aggregate)
        else {
            return Ok(None);
        };
        let call = plan.string(name);
        let args = plan.expr_list(args);
        // `COUNT(DISTINCT c)` that the distinct rewrite left where it was, which is the one column
        // `BIGINT` shape `brew-optimizer`'s `already_cheap` hands to the operator's inline integer state
        // rather than staging into a grouping. It never becomes the grouping the arm further down
        // reads, so without this the column type most likely to be a key is the one type a whole
        // table distinct count cannot be answered for.
        if distinct {
            if call != "count" {
                return Ok(None);
            }
            let [only] = args else { return Ok(None) };
            let Some(&ColumnExpr { binding }) = plan.expr_as::<ColumnExpr>(*only) else {
                return Ok(None);
            };
            let Some((table, index, columns)) = below else { return Ok(None) };
            let Some(column) = stored_column(plan, table, index, columns, binding) else {
                return Ok(None);
            };
            let Some(counted) = crate::cask_rows(table).and_then(|r| r.distinct_values(column).transpose()).transpose()? else { return Ok(None) };
            values.push(count(counted)?);
            continue;
        }
        if call == "count_star" && args.is_empty() {
            let Some(rows) = known_rows(plan, catalog, input)? else { return Ok(None) };
            values.push(count(rows)?);
            continue;
        }
        let [only] = args else { return Ok(None) };
        let Some(&ColumnExpr { binding }) = plan.expr_as::<ColumnExpr>(*only) else {
            return Ok(None);
        };
        // Counting the one column a grouping produced is counting its distinct values, which is the
        // other half of how `COUNT(DISTINCT column)` is planned. The count drops the null group and
        // the distinct count never had it, so the two agree.
        if call == "count"
            && let Some((table, produced, column)) = grouped_column(plan, catalog, input)?
            && binding.table == produced
            && binding.column == 0
        {
            let Some(distinct) = crate::cask_rows(table).and_then(|r| r.distinct_values(column).transpose()).transpose()? else {
                return Ok(None);
            };
            values.push(count(distinct)?);
            continue;
        }
        let Some((table, index, columns)) = below else { return Ok(None) };
        let Some(column) = stored_column(plan, table, index, columns, binding) else {
            return Ok(None);
        };
        match call {
            // Counting a column is counting the rows that are not null, and both of those numbers
            // are written down.
            "count" => {
                let Some(table_rows) = crate::cask_rows(table) else { return Ok(None) };
    let Some(nulls) = table_rows.null_count(column)? else { return Ok(None) };
                values.push(count(table_rows.len() as u64 - nulls)?);
            }
            "min" | "max" => {
                let Some(value) = extreme(table, column, call == "min")? else { return Ok(None) };
                values.push(value);
            }
            // Adding a column up is adding its stripe totals up, and dividing that by the rows that
            // went into it is the average. Both finish through the same state the operator would
            // have built, so a file that answers this cannot answer it differently.
            "sum" | "avg" => {
                let Some(field) = table.schema().get(column) else { return Ok(None) };
                if !field.ty.is_integer() {
                    return Ok(None);
                }
                let Some((total, rows)) = crate::cask_rows(table).and_then(|r| r.exact_sum(column).transpose()).transpose()? else { return Ok(None) };
                let returns = plan.expr_type(aggregate);
                let state = if call == "sum" {
                    Accumulator::exact_sum(total, rows > 0, returns)
                } else {
                    let Ok(seen) = i64::try_from(rows) else { return Ok(None) };
                    Accumulator::exact_avg(total, seen, returns)
                };
                values.push(state.finish()?);
            }
            _ => return Ok(None),
        }
    }
    Ok(Some(values))
}

/// What an ungrouped aggregation produces, worked out from the plan rather than from its input.
///
/// With no groups the output is one field per aggregate, named after the call and typed by what the
/// binder decided it returns, and none of that depends on the rows underneath. That is what lets a
/// summary answer without building the operators below it, which is the whole point: an input that
/// gets built also gets run.
fn summary_schema(plan: &Plan, index: u32, aggregates: Slice) -> Result<Schema> {
    let mut fields = Vec::with_capacity(plan.expr_list(aggregates).len());
    for &reference in plan.expr_list(aggregates) {
        let Some(&AggregateExpr { name, .. }) = plan.expr_as::<AggregateExpr>(reference) else {
            return Err(Error::internal("an aggregate list holds something that is not a call"));
        };
        fields.push(Field::new(plan.string(name).to_string(), plan.expr_type(reference).clone()));
    }
    Ok(Schema::numbered(fields, index))
}

/// A native row-preserving projection usable for a bound grouped distinct aggregate.
///
/// The lookup uses column bindings and the current table generation. SQL spelling, aliases,
/// ordering, and limits do not enter the decision. Unsupported plans keep the regular aggregate.
fn covering_grouped_distinct<'a>(
    plan: &Plan,
    catalog: &dyn TableResolver<'a>,
    input: NodeRef,
    groups: Slice,
    aggregates: Slice,
) -> Result<Option<(&'a dyn brew_storage::persisted::PersistedTable, usize, usize, LogicalType)>> {
    let Some((table, index, columns)) = whole_table(plan, catalog, input)? else {
        return Ok(None);
    };
    let [group] = plan.expr_list(groups) else { return Ok(None) };
    let Some(&ColumnExpr { binding: group_binding }) = plan.expr_as::<ColumnExpr>(*group) else {
        return Ok(None);
    };
    let [aggregate] = plan.expr_list(aggregates) else { return Ok(None) };
    let Some(&AggregateExpr { name, args, distinct: true, filter: None }) =
        plan.expr_as::<AggregateExpr>(*aggregate)
    else {
        return Ok(None);
    };
    if plan.string(name) != "count" {
        return Ok(None);
    }
    let [argument] = plan.expr_list(args) else { return Ok(None) };
    let Some(&ColumnExpr { binding: order_binding }) = plan.expr_as::<ColumnExpr>(*argument) else {
        return Ok(None);
    };
    let (Some(group_column), Some(order_column)) = (
        stored_column(plan, table, index, columns, group_binding),
        stored_column(plan, table, index, columns, order_binding),
    ) else {
        return Ok(None);
    };
    let group_type = plan.expr_type(*group).clone();
    if !matches!(group_type, LogicalType::TinyInt | LogicalType::SmallInt | LogicalType::Integer) {
        return Ok(None);
    }
    let Some(reader) = crate::cask_rows(table).and_then(Rows::stored) else { return Ok(None) };
    if !reader.has_run_projection(order_column, group_column)? {
        return Ok(None);
    }
    Ok(Some((reader, order_column, group_column, group_type)))
}

/// One end of a stored column, from the two places a file keeps one.
///
/// The dictionary is asked first, because a string column keeps its values in sorted order and the
/// two ends of that order are the answer with nothing to walk and nothing to convert. Everything
/// else comes from the stripe ranges, which are only an answer when every stripe wrote ends it had
/// really looked at rather than ends it was allowed to widen.
fn extreme(table: &dyn TableStorage, column: usize, smallest: bool) -> Result<Option<Value>> {
    let Some(table_rows) = crate::cask_rows(table) else { return Ok(None) };
    if let Some((low, high)) = table_rows.text_extremes(column)? {
        return Ok(Some(if smallest { low } else { high }));
    }
    let Some((low, high)) = table_rows.exact_extremes(column)? else { return Ok(None) };
    let Some(field) = table.schema().get(column) else { return Ok(None) };
    Ok(if smallest { low } else { high }.into_value(&field.ty))
}

/// A row count as the BIGINT every count aggregate produces.
fn count(rows: u64) -> Result<Value> {
    Ok(Value::BigInt(
        i64::try_from(rows).map_err(|_| Error::internal("a stored row count exceeds BIGINT"))?,
    ))
}

/// A pipeline being built from the bottom up.
///
/// It is not a [`Pipeline`] yet because it has no sink. What ends it is whichever node above it
/// turns out to be a pipeline breaker, or the root of the plan, and neither is known until the walk
/// gets back there.
struct Segment<'a> {
    source: Arc<dyn GlobalSourceState + 'a>,
    /// In the order they run, nearest the source first.
    streams: Vec<Arc<dyn GlobalOperatorState + 'a>>,
    /// What the segment produces as it stands, which changes as streams are added.
    schema: Schema,
    /// The pipelines this one cannot start before.
    after: Vec<PipelineRef>,
    /// Whether the source reads a stored table or a file.
    reads: bool,
}

impl<'a> Segment<'a> {
    /// A segment that is just its source.
    fn new(source: Arc<dyn GlobalSourceState + 'a>, schema: Schema) -> Self {
        Self { source, streams: Vec::new(), schema, after: Vec::new(), reads: false }
    }

    /// A segment reading what a pipeline breaker finalised into.
    fn reading(
        source: Arc<dyn GlobalSourceState + 'a>,
        schema: Schema,
        after: PipelineRef,
    ) -> Self {
        Self { source, streams: Vec::new(), schema, after: vec![after], reads: false }
    }

    /// The same segment, marked as reading a stored table or a file.
    fn reads(mut self) -> Self {
        self.reads = true;
        self
    }

    /// Puts a streaming operator on the end, which becomes what the segment produces.
    fn then(mut self, stream: Arc<dyn GlobalOperatorState + 'a>, schema: Schema) -> Self {
        self.streams.push(stream);
        self.schema = schema;
        self
    }
}

/// What the walk down the plan carries with it.
struct Building<'a, 'b> {
    plan: &'a Plan,
    catalog: &'b dyn TableResolver<'a>,
    cancel: &'b Cancel,
    memory: &'b Memory,
    seams: &'b Settings,
    /// What `SET` has left the settings at, which only `duckdb_settings()` reads.
    session: &'b Session,
    report: &'b Report,
    explain: Option<Arc<dyn ExplainHost + 'a>>,
    shape: Shape,
    /// The pipelines closed so far, in the order they have to run.
    done: Vec<Pipeline<'a>>,
    /// Whether a pipeline closed so far reads a stored table or a file.
    reads: bool,
    /// One per entry of `done`, in the same order.
    drivers: Vec<Arc<Driver>>,
    /// The bounds tests the filter arm worked out for the scan it is about to walk into.
    ///
    /// A scan is built before the filter above it, because the filter needs the schema the scan
    /// produces, so by the time there is a filter to read there is already a scan that cannot be
    /// told anything. This carries the tests the other way, down the one step from a filter to its
    /// own input, and the scan arm takes them. It is empty every other time it is read, and empty
    /// means hand out every row group, which is what every scan did before pruning existed.
    pruning: Vec<(usize, Op, Bound)>,
    /// The text the `LIKE` conjuncts of that same filter need every row to hold, travelling the same
    /// one step down and cleared everywhere `pruning` is.
    needles: Vec<(usize, Vec<u8>)>,
    /// The whole filter, offered to the scan directly below it to apply rather than only to prune
    /// with.
    ///
    /// Travels the same one step down as `pruning` and answers a different question. Pruning is
    /// always worth handing over, because a test the scan cannot use costs nothing. This is only
    /// handed over when the scan can apply all of it, since a scan applying some of a filter and no
    /// filter running above it is rows that should have gone and did not, so the filter arm offers it
    /// and then reads whether it was taken. Taken is the scan arm leaving `None` here, and that is
    /// the arm's way of saying the operator above it is not needed.
    pushing: Option<Pushdown>,
    /// The runtime filter of the join whose driving side is being walked into, for the scan at the
    /// bottom of it.
    ///
    /// The same one step down that `pruning` is, except that it survives more than one step: a scan
    /// under a filter under a join is the shape this is worth the most on. What it does not survive
    /// is anything that decides which rows come out by counting rather than by value, because a scan
    /// that drops rows under a `LIMIT` changes which rows reach the limit. [`Builder::node`] clears
    /// it for every node that is not a scan, a filter or a projection.
    sideways: Option<Arc<Sideways<'a>>>,
    /// The runtime filters of joins further up, for the same scan.
    ///
    /// A join's own filter stops at the next join down, and these are the ones that went on through
    /// it because that join lets a driving row's columns through unchanged. See
    /// [`sideways::through`] for which joins do. Cleared by every node that `sideways` is cleared
    /// by and that is not such a join.
    above: Vec<Arc<Sideways<'a>>>,
    /// Every join's runtime filter, in the order the joins were built.
    ///
    /// A join reads the ones its driving side added to narrow its own table. See
    /// [`crate::join::join::Probe::narrowed_by`].
    armed: Vec<Arc<Sideways<'a>>>,
    /// The cutoff of the TopN whose input is being walked into, for the scan at the bottom of it.
    ///
    /// The same walk `sideways` survives, minus the table function: a file scan prunes by row group
    /// of somebody else's file rather than by part of ours, so there is nothing down there for a
    /// cutoff to be measured against yet. See [`crate::aggregate::cutoff`].
    cutoff: Option<Arc<Cutoff>>,
    /// Aggregates whose parent TopN orders by COUNT descending, its count plus offset, and which
    /// call of the aggregate that count is.
    top_counts: Vec<(NodeRef, usize, usize)>,
    /// The filter directly under an aggregate that reads a marked chunk, for the filter arm to tell
    /// the scan or the filter operator to mark the rows it keeps rather than cut them. See
    /// [`marks_through`].
    marking: Option<NodeRef>,
    /// The filter that only prunes the scan under it, for [`build_pruned_into`].
    pruning_only: Option<NodeRef>,
    /// The materialisations whose bodies are being walked, innermost last.
    held: Vec<Held>,
}

/// What a link join reads out of the catalog, gathered before either input is built.
struct Linked {
    by: Resolve,
    parent: Arc<Parent>,
    /// The stored position and the type of each parent column the join projects, in output order.
    projected: Vec<(usize, LogicalType)>,
    /// Those same columns as the schema the bindings above this join resolve against.
    parent_schema: Schema,
    /// The equalities the join is on, each as the child's column and the parent's.
    keys: Vec<(ColumnBinding, ColumnBinding)>,
    /// The filters the parent's scan was under, when there were any.
    tested: Option<Tested>,
}

/// A materialised `WITH` that has been built, for the reads of it under the body being walked.
struct Held {
    /// The number the plan pairs a read with what it reads by.
    cte: u32,
    /// What the definition filled, which every read takes a reader of its own on.
    chunks: Buffered,
    /// The pipeline that fills it, which every pipeline a read is in has to wait for, or none for
    /// rows that were filled before the query was built.
    filling: Option<PipelineRef>,
}

/// Whether this statement asked for a CPU column on every operator's row.
///
/// It is off by default and that is a performance decision rather than a policy one. The number
/// comes from `CLOCK_THREAD_CPUTIME_ID`, which has no vDSO entry on Linux, so reading it is a real
/// system call, and the shim reads it twice per operator per chunk. On chunks of a thousand rows
/// that came to more than the operators themselves: a count over twenty million rows was fourteen
/// times slower with the reading than without it. Wall time per operator stays on, because the wall
/// clock does come out of the vDSO, and CPU time per pipeline and per worker stays on because those
/// spans are taken once per pipeline rather than once per chunk.
///
/// The two ways to ask are `EXPLAIN ANALYZE`, which sets this for its own run, and
/// `PRAGMA enable_profiling`, which sets it for every statement after it until
/// `PRAGMA disable_profiling`. The second writes the sentinel the settings layer uses for a null
/// back, which is why the value is compared against it rather than merely being present.
fn profiling(session: &Session) -> bool {
    session.get("enable_profiling").is_some_and(|format| format != brew_functions::UNSET)
}

/// The one table name a pragma was called with.
///
/// The binder folds the two column describing pragmas into a `VALUES` while it binds them, so their
/// name never reaches here. `pragma_storage_info` is the one that does, because its rows are read
/// off the file and there are as many of them as the table has parts times columns, which is not
/// something to fold into a plan.
///
/// A name that is not a constant is refused rather than evaluated, which is the same answer the
/// binder gives the other two and for the same missing piece: there is no constant folding in front
/// of this, so `pragma_storage_info('l' || 'ineitem')` is an expression at this point and not a
/// name.
fn pragma_name(plan: &Plan, args: Slice) -> Result<String> {
    let [argument] = plan.expr_list(args) else {
        return Err(Error::internal("a pragma that resolved to more than one name"));
    };
    let Some(&ConstantExpr { value: reference }) = plan.expr_as::<ConstantExpr>(*argument) else {
        return Err(Error::not_implemented(
            "pragma_storage_info() given a name that is not a constant",
        ));
    };
    match plan.value(reference) {
        Value::Varchar(name) => Ok(name.clone()),
        Value::Null => Ok("NULL".to_string()),
        other => Err(Error::internal(format!("a pragma name bound as VARCHAR arrived as {other}"))),
    }
}

impl<'a> Building<'a, '_> {
    /// The id of the operator holding the side of this node that has to finish first.
    ///
    /// # Panics
    ///
    /// If the node has one input, which is a node whose arm below should not have called this.
    fn gathered(&self, node: NodeRef) -> u32 {
        self.shape.gathered(node).expect("a node with two inputs has a second operator")
    }

    /// Ends a segment with a sink and puts the finished pipeline on the list.
    fn close(
        &mut self,
        segment: Segment<'a>,
        id: PipelineRef,
        sink: Arc<dyn GlobalSinkState + 'a>,
    ) {
        self.reads |= segment.reads;
        let mut pipeline = Pipeline::new(PipelineId(id), segment.source, sink);
        for stream in segment.streams {
            pipeline = pipeline.then(stream);
        }
        for after in segment.after {
            pipeline = pipeline.after(PipelineId(after));
        }
        self.done.push(pipeline);
        self.drivers.push(self.report.driving(id));
    }

    /// The counters for one operator, registered with the report.
    ///
    /// The row records what this operator picked at each seam it sits on, which is `seams_of` on
    /// its plan node crossed with what is registered and what the statement pinned. That is the
    /// same three things `EXPLAIN` puts its reference marker from, and it is read here rather than
    /// asserted here for a reason worth writing down: this used to mark every operator as a
    /// reference implementation unconditionally, so every ClickBench run said 41 of 41 operators
    /// ran the slow path no matter what had actually run, and the fold that reported it was read as
    /// if it meant something.
    ///
    /// An operator that sits on no registered seam records nothing and stays marked as a reference,
    /// because there is one implementation of it and that one is the obvious correct one. The
    /// marker comes off by itself on the day a seam under it has something else registered and
    /// chosen, with nothing to remember to change here.
    ///
    /// This is also where the shim around the operator is told whether to read the thread clock, for
    /// the reason [`profiling`] gives. It is decided here because this is the one place that can see
    /// the session the statement is running under, and once per operator rather than once per chunk.
    fn watch(
        &self,
        node: NodeRef,
        id: u32,
        pipeline: u32,
        kind: &str,
        detail: Option<&str>,
    ) -> Arc<Counters> {
        self.watch_doing(node, None, id, pipeline, kind, detail)
    }

    /// The same, for an operator that is also doing the work of a node that got no operator.
    ///
    /// A scan that took a filter into itself sits on that filter's seams as well as its own, and it
    /// is the only row in the document where they can be reported, since the filter has no row. Left
    /// out, pinning a compaction strategy and then reading the document to see whether it ran gives
    /// the answer no on every query whose filter moved down, which is most of ClickBench.
    ///
    /// The two nodes are different kinds, so their seam lists do not overlap and neither entry is
    /// written twice. Two nodes of a kind would be a different arrangement than this one.
    fn watch_doing(
        &self,
        node: NodeRef,
        also: Option<NodeRef>,
        id: u32,
        pipeline: u32,
        kind: &str,
        detail: Option<&str>,
    ) -> Arc<Counters> {
        let mut counters = Counters::new(id, pipeline, kind)
            .charging_cpu(profiling(self.session))
            .under(self.consumer(id, also));
        if let Some(detail) = detail {
            counters = counters.detailed(detail);
        }
        for node in std::iter::once(node).chain(also) {
            for seam in seams_of(self.plan.node(node)) {
                if let Some(running) = registries().running(*seam, self.seams) {
                    counters = counters.chose(seam.name(), &running.name, running.is_reference);
                }
            }
        }
        self.report.watch(counters)
    }

    /// Which operator's row this one's rows go into, skipping any node it swallowed.
    ///
    /// A node folded into another gets no row of its own, so a scan that took a filter into itself
    /// is the only row either of them has and it produces what the filter would have, to whoever
    /// was reading the filter. Naming the filter would leave a parent id pointing at nothing, and a
    /// reader checking an operator's input against what fed it would find a gap where the chain
    /// should be.
    fn consumer(&self, id: u32, also: Option<NodeRef>) -> Option<u32> {
        let swallowed = also.map(|node| self.shape.operator(node));
        let mut parent = self.shape.consumer(id);
        while parent.is_some() && parent == swallowed {
            parent = self.shape.consumer(parent?);
        }
        parent
    }

    /// Every call that stands where a table goes, which is a file scan, a metadata table or a
    /// series.
    ///
    /// Its own function for the reason [`Self::join`] is: [`Self::node`] recurses once per plan
    /// node and a debug frame carries every local of every arm. This arm is a match of its own
    /// with a couple of dozen branches under it, none of which can recurse, so it is pure weight
    /// on a frame that every deep plan pays for.
    ///
    /// It reads the node again rather than being handed the six fields, because six more
    /// arguments is a signature nobody can call correctly and the read is a slice index.
    fn table_function(&mut self, reference: NodeRef) -> Result<Segment<'a>> {
        let plan = self.plan;
        let id = self.shape.operator(reference);
        let pipeline = self.shape.pipeline(reference);
        let Some(logical::TableFunction {
            index,
            function,
            args,
            options,
            settings,
            columns,
            ordinality,
        }) = (plan.node(reference)).downcast_ref::<logical::TableFunction>().copied()
        else {
            return Err(Error::internal("a table function was built from a node that is not one"));
        };
        let name = plan.string(function);
        // Taken here rather than inside the file scan arm so that a table function that is
        // not one leaves nothing behind for whatever is built next.
        let runtime = self.sideways.take();
        self.above.clear();
        Ok(match TableFunction::lookup(name) {
            Some(
                function @ (TableFunction::ReadParquet
                | TableFunction::ReadCsv
                | TableFunction::ReadJson
                | TableFunction::ReadNdjson
                | TableFunction::ReadJsonObjects
                | TableFunction::ReadNdjsonObjects
                | TableFunction::ReadSingleJsonFile),
            ) => {
                let counters = self.watch(reference, id, pipeline, "FileScan", Some(name));
                let tests = std::mem::take(&mut self.pruning);
                self.needles.clear();
                let scan = FileScan::new(
                    plan, index, function, args, options, settings, columns, tests, runtime,
                )?
                .watched(counters.clone());
                let schema = scan.schema().clone();
                Segment::new(Arc::new(Watched::new(scan, counters)), schema)
            }
            // A call where a table goes with nothing to its left is the lateral one over the
            // single row of a `FROM` with nothing in it, which is what its arguments read.
            Some(TableFunction::Unnest) => {
                let dummy = Dummy::new();
                let below = dummy.schema().clone();
                let unnest = LateralUnnest::new(
                    plan,
                    &below,
                    index,
                    args,
                    columns,
                    ordinality,
                    self.cancel,
                )?
                .in_session(self.session);
                let schema = unnest.schema().clone();
                let counters = self.watch(reference, id, pipeline, "Unnest", None);
                Segment::new(Arc::new(dummy), below)
                    .then(Arc::new(Watched::new(unnest, counters)), schema)
            }
            Some(function @ (TableFunction::JsonEach | TableFunction::JsonTree)) => {
                let dummy = Dummy::new();
                let below = dummy.schema().clone();
                let walk = LateralJson::new(
                    plan,
                    &below,
                    index,
                    function.name(),
                    args,
                    columns,
                    ordinality,
                    self.cancel,
                )?
                .in_session(self.session);
                let schema = walk.schema().clone();
                let counters = self.watch(reference, id, pipeline, "JsonWalk", Some(name));
                Segment::new(Arc::new(dummy), below)
                    .then(Arc::new(Watched::new(walk, counters)), schema)
            }
            Some(TableFunction::PragmaStorageInfo) => {
                let written = pragma_name(plan, args)?;
                let table = self.catalog_system_table(
                    TableFunction::PragmaStorageInfo.name(),
                    Some(&written),
                    plan,
                    index,
                    columns,
                )?;
                let schema = table.schema().clone();
                let counters = self.watch(
                    reference,
                    id,
                    pipeline,
                    "Metadata",
                    Some(TableFunction::PragmaStorageInfo.name()),
                );
                Segment::new(Arc::new(Watched::new(table, counters)), schema)
            }
            Some(
                function
                @ (TableFunction::ReadText | TableFunction::ReadBlob | TableFunction::Glob),
            ) => {
                let table = contents(function, plan, args, index, columns)?;
                let schema = table.schema().clone();
                let counters = self.watch(reference, id, pipeline, "Metadata", Some(name));
                Segment::new(Arc::new(Watched::new(table, counters)), schema)
            }
            Some(
                function @ (TableFunction::ParquetMetadata
                | TableFunction::ParquetSchema
                | TableFunction::ParquetKvMetadata
                | TableFunction::ParquetFileMetadata
                | TableFunction::ParquetFullMetadata),
            ) => {
                let kind = match function {
                    TableFunction::ParquetMetadata => {
                        brew_storage::format::ParquetMetadataKind::Columns
                    }
                    TableFunction::ParquetSchema => {
                        brew_storage::format::ParquetMetadataKind::Schema
                    }
                    TableFunction::ParquetKvMetadata => {
                        brew_storage::format::ParquetMetadataKind::KeyValue
                    }
                    TableFunction::ParquetFileMetadata => {
                        brew_storage::format::ParquetMetadataKind::File
                    }
                    TableFunction::ParquetFullMetadata => {
                        brew_storage::format::ParquetMetadataKind::Full
                    }
                    _ => return Err(Error::internal("a parquet table with no footer table")),
                };
                let zone = self.session.session_time_zone();
                let table = parquet_tables(function, kind, plan, args, index, columns, zone)?;
                let schema = table.schema().clone();
                let counters = self.watch(reference, id, pipeline, "Metadata", Some(name));
                Segment::new(Arc::new(Watched::new(table, counters)), schema)
            }
            Some(TableFunction::ParquetBloomProbe) => {
                let zone = self.session.session_time_zone();
                let table = bloom_probe(plan, args, index, columns, zone)?;
                let schema = table.schema().clone();
                let counters = self.watch(reference, id, pipeline, "Metadata", Some(name));
                Segment::new(Arc::new(Watched::new(table, counters)), schema)
            }
            Some(TableFunction::BrewDeviceCard) => {
                let table = device_card(plan, args, index, columns)?;
                let schema = table.schema().clone();
                let counters = self.watch(
                    reference,
                    id,
                    pipeline,
                    "Metadata",
                    Some(TableFunction::BrewDeviceCard.name()),
                );
                Segment::new(Arc::new(Watched::new(table, counters)), schema)
            }
            Some(
                function @ (TableFunction::BrewStrategies
                | TableFunction::BrewLinks
                | TableFunction::BrewWriteMetrics
                | TableFunction::BrewCodecMetrics
                | TableFunction::BrewStatementMetrics
                | TableFunction::DuckdbKeywords
                | TableFunction::DuckdbTypes
                | TableFunction::DuckdbFunctions
                | TableFunction::DuckdbSettings
                | TableFunction::DuckdbDatabases
                | TableFunction::DuckdbSchemas
                | TableFunction::DuckdbTables
                | TableFunction::DuckdbViews
                | TableFunction::DuckdbTriggers
                | TableFunction::DuckdbSequences
                | TableFunction::DuckdbIndexes
                | TableFunction::DuckdbDependencies
                | TableFunction::DuckdbConstraints
                | TableFunction::DuckdbColumns
                | TableFunction::DuckdbExtensions
                | TableFunction::DuckdbOptimizers
                | TableFunction::DuckdbDialects
                | TableFunction::DuckdbGrammarExtensions
                | TableFunction::DuckdbVariables
                | TableFunction::DuckdbPreparedStatements
                | TableFunction::PragmaVersion
                | TableFunction::PragmaPlatform
                | TableFunction::PragmaUserAgent
                | TableFunction::PragmaDatabaseSize
                | TableFunction::PragmaShowTables
                | TableFunction::PragmaShowDatabases
                | TableFunction::PragmaShowTablesExpanded),
            ) => {
                let table = match function {
                    TableFunction::BrewLinks
                    | TableFunction::DuckdbTypes
                    | TableFunction::DuckdbFunctions
                    | TableFunction::DuckdbDatabases
                    | TableFunction::DuckdbSchemas
                    | TableFunction::DuckdbTables
                    | TableFunction::DuckdbViews
                    | TableFunction::DuckdbTriggers
                    | TableFunction::DuckdbSequences
                    | TableFunction::DuckdbIndexes
                    | TableFunction::DuckdbDependencies
                    | TableFunction::DuckdbConstraints
                    | TableFunction::DuckdbColumns
                    | TableFunction::PragmaDatabaseSize
                    | TableFunction::PragmaShowTables
                    | TableFunction::PragmaShowDatabases
                    | TableFunction::PragmaShowTablesExpanded => self.catalog_system_table(
                        function.name(),
                        None,
                        plan,
                        index,
                        columns,
                    )?,
                    TableFunction::BrewWriteMetrics => write_metrics(plan, index, columns)?,
                    TableFunction::BrewCodecMetrics => codec_metrics(plan, index, columns)?,
                    TableFunction::BrewStatementMetrics => statement_metrics(plan, index, columns)?,
                    TableFunction::DuckdbKeywords => keywords(plan, index, columns)?,
                    TableFunction::DuckdbSettings => {
                        settingnames(self.session, plan, index, columns)?
                    }
                    TableFunction::DuckdbExtensions => extensions(plan, index, columns)?,
                    TableFunction::DuckdbOptimizers => optimizers(plan, index, columns)?,
                    TableFunction::DuckdbDialects => dialects(plan, index, columns)?,
                    TableFunction::DuckdbGrammarExtensions => {
                        grammar_extensions(plan, index, columns)?
                    }
                    TableFunction::DuckdbVariables => {
                        variablenames(self.session, plan, index, columns)?
                    }
                    TableFunction::DuckdbPreparedStatements => {
                        preparednames(self.session, plan, index, columns)?
                    }
                    TableFunction::PragmaVersion => version(plan, index, columns)?,
                    TableFunction::PragmaPlatform => platform(plan, index, columns)?,
                    TableFunction::PragmaUserAgent => user_agent(plan, index, columns)?,
                    _ => strategies(plan, index, columns)?,
                };
                let schema = table.schema().clone();
                // `EXPLAIN` names the table rather than the operator, because every one of
                // these is the same operator and a plan that said `Metadata` four times
                // would not say which four tables it read.
                let counters =
                    self.watch(reference, id, pipeline, "Metadata", Some(function.name()));
                Segment::new(Arc::new(Watched::new(table, counters)), schema)
            }
            _ => {
                let time_zone = self.session.session_time_zone();
                let plan_errors = self.session.semantics().plan_errors();
                let series = Series::new(
                    plan,
                    index,
                    name,
                    args,
                    columns,
                    time_zone,
                    ordinality,
                    plan_errors,
                )?;
                let schema = series.schema().clone();
                let counters = self.watch(reference, id, pipeline, "Series", Some(name));
                Segment::new(Arc::new(Watched::new(series, counters)), schema)
            }
        })
    }

    /// Everything a link join needs out of the catalog, or the reason it cannot be built.
    ///
    /// The edge is derived here rather than carried in the plan, and the derivation is the reason
    /// `Plan::check` insists on one equality per key column. Each equality names two columns, each
    /// of them a binding into a table index, and a table index reaches the `Get` that introduced
    /// it, and a `Get` names a stored table whose columns have positions. So the four fields of the
    /// [`brew_storage_native::graph::Edge`] a stored link is looked up by are read out of the plan rather
    /// than written into it, and there is no second spelling of the relationship that could
    /// disagree with the first.
    ///
    /// Every failure here is internal, because the rule that wrote the node is the one that checked
    /// all of this. The checks stay anyway: what they defend against is a link written against a
    /// table that has since been rewritten, and section 3.1 says a graph section may only change
    /// the time.
    fn linked(
        &self,
        reference: NodeRef,
        child: NodeRef,
        parent: NodeRef,
        conditions: Slice,
        keyed: bool,
    ) -> Result<Linked> {
        let (plan, catalog) = (self.plan, self.catalog);
        let refuse =
            |why: &str| Error::internal(format!("a link join over {why}, which cannot be read"));
        // The filters over the parent's scan are run on the parent of each child row, see
        // `crate::join::linkjoin` on what that means for each kind.
        let mut tests = Vec::new();
        let mut parent = parent;
        while let Some(logical::Filter { input, predicate }) =
            (plan.node(parent)).downcast_ref::<logical::Filter>().copied()
        {
            tests.push(predicate);
            parent = input;
        }
        tests.reverse();
        let Some((parent_table, parent_index, parent_columns)) =
            whole_table(plan, catalog, parent)?
        else {
            return Err(refuse("a parent that is not a stored table"));
        };
        let keys = plan
            .expr_list(conditions)
            .iter()
            .map(|&condition| equated(plan, condition))
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| refuse("something other than equalities between two columns"))?;
        // Either way round is the same edge, since an equality has no sides.
        let mut oriented = Vec::with_capacity(keys.len());
        for [first, second] in keys {
            oriented.push(match (first.table == parent_index, second.table == parent_index) {
                (false, true) => (first, second),
                (true, false) => (second, first),
                _ => return Err(refuse("an equality that does not read both of its inputs")),
            });
        }
        let Some(&(child_key, _)) = oriented.first() else {
            return Err(refuse("no equality at all"));
        };
        if oriented.iter().any(|(key, _)| key.table != child_key.table) {
            return Err(refuse("a key whose child columns come from two tables"));
        }
        let by = if keyed {
            self.by_key(parent_table, parent_index, parent_columns, &oriented)?
        } else {
            self.by_link(child, parent_table, parent_index, parent_columns, &oriented)?
        };
        // A semi or an anti join reads no column of the parent, which is not a special case here so
        // much as the reason those two are nearly free: the list below is empty, so the operator
        // holds nothing, reads nothing, and its output is the child's columns as they arrived.
        let reads = !plan
            .node(reference)
            .downcast_ref::<logical::LinkJoin>()
            .is_some_and(|join| matches!(join.kind, JoinKind::Semi | JoinKind::Anti));
        let fields = if reads { plan.field_list(parent_columns).to_vec() } else { Vec::new() };
        let mut projected = Vec::with_capacity(fields.len());
        for field in &fields {
            let at = parent_table
                .column_index(&field.name)
                .ok_or_else(|| refuse("a parent column the stored table does not have"))?;
            projected.push((at, field.ty.clone()));
        }
        // What is left of the query's budget, since the columns are held for as long as anything
        // above can still read through them. A parent that will not fit in it is reported by the
        // operator rather than here, as the parts it needs are read.
        let budget = self.memory.limit().map_or(usize::MAX, |limit| {
            usize::try_from(limit.saturating_sub(self.memory.used())).unwrap_or(usize::MAX)
        });
        let tested = if tests.is_empty() {
            None
        } else {
            let scanned = plan.field_list(parent_columns).to_vec();
            let mut read = vec![false; scanned.len()];
            for &test in &tests {
                crate::join::join::columns(plan, test, &mut |binding| {
                    if binding.table == parent_index
                        && let Some(slot) = read.get_mut(binding.column as usize)
                    {
                        *slot = true;
                    }
                });
            }
            let missing = || refuse("a filter on a column the parent does not have");
            let mut columns = Vec::with_capacity(scanned.len());
            for (field, &read) in scanned.iter().zip(&read) {
                let at = if read {
                    Some(parent_table.column_index(&field.name).ok_or_else(missing)?)
                } else {
                    None
                };
                columns.push((at, field.ty.clone()));
            }
            let schema = Schema::numbered(scanned, parent_index);
            let tests = tests
                .iter()
                .map(|&test| Prepared::one(plan, test, &schema))
                .collect::<Result<Vec<_>>>()?;
            Some(Tested { columns, tests })
        };
        Ok(Linked {
            by,
            parent: Arc::new(Parent::new(crate::cask_rows(parent_table).ok_or_else(|| Error::internal("link join parent has no row store"))?.clone(), budget)),
            projected,
            parent_schema: Schema::numbered(fields, parent_index),
            keys: oriented,
            tested,
        })
    }

    fn catalog_system_table(
        &self,
        name: &str,
        arg: Option<&str>,
        plan: &Plan,
        index: u32,
        columns: Slice,
    ) -> Result<Metadata> {
        let provider = self.catalog.system_tables().ok_or_else(|| {
            Error::not_implemented(format!(
                "system table \"{name}\" requires a registered SystemTableProvider"
            ))
        })?;
        let context = SystemTableContext { session: self.session, memory: self.memory };
        let (fields, rows) = provider.query_rows(name, arg, context)?.ok_or_else(|| {
            Error::not_implemented(format!("system table \"{name}\" is not registered"))
        })?;
        Metadata::new(name, &fields, &rows, plan, index, columns)
    }

    /// The identity key map of the parent over the one column the join is on, as the smallest key
    /// and the number of keys after it, for a link join that finds the parent by the child's key.
    fn by_key(
        &self,
        parent_table: &dyn TableStorage,
        parent_index: u32,
        parent_columns: Slice,
        oriented: &[(ColumnBinding, ColumnBinding)],
    ) -> Result<Resolve> {
        let refuse = |why: &str| {
            Error::internal(format!("a link join by key over {why}, which cannot be read"))
        };
        let &[(_, parent_key)] = oriented else {
            return Err(refuse("a key of more than one column"));
        };
        let column =
            stored_column(self.plan, parent_table, parent_index, parent_columns, parent_key)
                .ok_or_else(|| refuse("a parent key that is not a stored column"))?;
        let rows = crate::cask_rows(parent_table)
            .and_then(Rows::stored)
            .ok_or_else(|| refuse("a parent not in one file"))?;
        let map = rows
            .shared_key_map(column)
            .ok_or_else(|| refuse("a parent with no key map"))?;
        let (base, count) = (map.form() == brew_storage::graph_model::keymap::Form::Identity)
            .then(|| map.span())
            .flatten()
            .ok_or_else(|| refuse("a parent whose key map is not the identity"))?;
        let base = i64::try_from(base).map_err(|_| refuse("a smallest key past a BIGINT"))?;
        if count >= u64::from(NO_ROW) {
            return Err(refuse("a parent with more rows than a gather holds"));
        }
        Ok(Resolve::Key { base, count })
    }

    /// The child's forward link to the parent, for a link join that finds the parent by row id.
    fn by_link(
        &self,
        child: NodeRef,
        parent_table: &dyn TableStorage,
        parent_index: u32,
        parent_columns: Slice,
        oriented: &[(ColumnBinding, ColumnBinding)],
    ) -> Result<Resolve> {
        let (plan, catalog) = (self.plan, self.catalog);
        let refuse =
            |why: &str| Error::internal(format!("a link join over {why}, which cannot be read"));
        let Some(&(child_key, _)) = oriented.first() else {
            return Err(refuse("no equality at all"));
        };
        let Some((child_table, child_columns)) = scanned(plan, catalog, child, child_key.table)?
        else {
            return Err(refuse("a child that is not a stored table"));
        };
        let (Some(child_rows), Some(parent_rows)) = (
            crate::cask_rows(child_table).and_then(Rows::stored),
            crate::cask_rows(parent_table).and_then(Rows::stored),
        )
        else {
            return Err(refuse("a table that is not one committed file"));
        };
        // The key numbers the file names a relationship by, one column or a pair of them, in the
        // order of the equalities. The rule accepted either order, and the link was stored under
        // the declared one, so the pair is tried both ways round before it is refused.
        let mut child_at = Vec::with_capacity(oriented.len());
        let mut parent_at = Vec::with_capacity(oriented.len());
        for &(child_key, parent_key) in oriented {
            child_at.push(
                stored_column(plan, child_table, child_key.table, child_columns, child_key)
                    .ok_or_else(|| refuse("a child key that is not a stored column"))?,
            );
            parent_at.push(
                stored_column(plan, parent_table, parent_index, parent_columns, parent_key)
                    .ok_or_else(|| refuse("a parent key that is not a stored column"))?,
            );
        }
        let edge = |child_at: &[usize], parent_at: &[usize]| {
            Some(brew_storage::graph_model::Edge {
                child: child_table.table_name().to_owned(),
                child_column: brew_storage::graph_model::key_of(child_at)?,
                parent: parent_table.table_name().to_owned(),
                parent_column: brew_storage::graph_model::key_of(parent_at)?,
            })
        };
        let mut edges = vec![edge(&child_at, &parent_at)];
        child_at.reverse();
        parent_at.reverse();
        if child_at.len() == 2 {
            edges.push(edge(&child_at, &parent_at));
        }
        let link = edges
            .into_iter()
            .flatten()
            .find_map(|edge| child_rows.shared_link(parent_rows, &edge))
            .ok_or_else(|| refuse("a relationship the child's file has no link for"))?;
        Ok(Resolve::Link(link))
    }

}

/// The column at `column` of what `input` produces, named the way the scan at the bottom of it
/// names it, for the relations of a consistent reduction.
///
/// Such a relation is a scan or a filter over one, and a filter produces its input's columns in the
/// same places. Anything else is `None`, and the scan is then handed nothing.
fn relation_column(plan: &Plan, input: NodeRef, column: u32) -> Option<ColumnBinding> {
    let mut at = input;
    loop {
        {
            let matched_relation = plan.node(at);

            if let Some(logical::Filter { input, .. }) =
                matched_relation.downcast_ref::<logical::Filter>().copied()
            {
                at = input
            } else if let Some(logical::Get { index, .. }) =
                matched_relation.downcast_ref::<logical::Get>().copied()
            {
                return Some(ColumnBinding { table: index, column });
            } else {
                return None;
            }
        }
    }
}

/// What turns the keys a consistent reduction hands a relation's scan into the rows that hold
/// them, when the relation's table carries a backward adjacency over the column the keys are about.
///
/// The keys are values of a join class and not rows of a table the query reads, so the parent is
/// whichever table the adjacency was built against, read off the adjacency itself, and its key map
/// is what turns a value into the parent row whose children the adjacency lists. The parent does
/// not have to be in the query. A column that is its own table's unique key and has a key map needs
/// no adjacency, because the map gives the rows themselves. `None` when the relation is not a
/// stored table, the column carries neither, or the parent has no key map. See `Found::kept` for
/// when the rows are read this way, and `Exact::bare` for why a relation with no filter of its own
/// is read this way more often.
fn listing(
    plan: &Plan,
    catalog: &dyn TableResolver<'_>,
    input: NodeRef,
    binding: ColumnBinding,
) -> Option<Exact> {
    let (child_table, child_columns) = scanned(plan, catalog, input, binding.table).ok()??;
    let child_rows = crate::cask_rows(child_table)?.stored_arc()?;
    let child_column = stored_column(plan, child_table, binding.table, child_columns, binding)?;
    if child_rows.holds_key_map(child_column) {
        return Some(Exact::own(child_rows, child_column));
    }
    let (parent, parent_column) = child_rows.adjacency_parent(child_column)?;
    let filtered = filters(plan, input);
    let parent_name = parent;
    let parent_table = catalog
        .resolve_table(child_table.catalog_name(), child_table.schema_name(), &parent_name)
        .ok()?;
    let parent_rows = crate::cask_rows(parent_table)?.stored_arc()?;
    if !parent_rows.holds_key_map(parent_column) {
        return None;
    }
    let edge = brew_storage::graph_model::Edge {
        child: child_table.table_name().to_owned(),
        child_column,
        parent: parent_name,
        parent_column,
    };
    let exact = Exact::stored(Stored {
        parent: parent_rows,
        column: parent_column,
        child: Some((child_rows, edge)),
    });
    Some(if filtered { exact } else { exact.bare() })
}

/// Whether a filter stands anywhere between `node` and the scans under it.
fn filters(plan: &Plan, node: NodeRef) -> bool {
    plan.node(node).downcast_ref::<logical::Filter>().is_some()
        || plan.node(node).inputs().any(|child| filters(plan, child))
}

/// Whether the filter under an aggregate can mark the rows it keeps rather than cut them out.
///
/// The aggregate then reads its keys at the kept rows alone and its arguments over the whole chunk,
/// and counts a dropped row into no group. That is sound only where reading an argument at a row
/// the filter dropped changes nothing, so every key and argument has to be free of calls like
/// `nextval` whose answer is not decided by their arguments. An argument that raises at a dropped
/// row is read again at the kept rows alone, see `Aggregate::read`. A `DISTINCT` call and an
/// aggregate with no groups read their rows through paths of their own and are left as they were.
fn marks_through(plan: &Plan, input: NodeRef, groups: Slice, aggregates: Slice) -> bool {
    if !{ (plan.node(input)).is::<logical::Filter>() } {
        return false;
    }
    let keys = plan.expr_list(groups);
    let calls = plan.expr_list(aggregates);
    let plain = calls
        .iter()
        .all(|&call| plan.expr_as::<AggregateExpr>(call).is_some_and(|agg| !agg.distinct));
    !keys.is_empty()
        && plain
        && !keys.iter().chain(calls).any(|&expr| brew_logical_planner::optimizer::volatile(plan, expr))
}

#[cfg(test)]
mod tests {
    use brew_logical_planner as logical;

    use std::fs;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    use brew_common::{Field, LogicalType, Value};
    use brew_logical_planner::{CompareExpr, CompareOp, Plan};
    use brew_vector::{Chunk, VECTOR_SIZE, Vector};

    use super::{
        TestCatalog, TestStore, count_having_aggregate, count_top_aggregate, known_rows,
        native_pair_frequencies,
    };

    fn native_path(label: &str) -> PathBuf {
        let stamp = SystemTime::now().duration_since(UNIX_EPOCH).expect("time advances").as_nanos();
        std::env::temp_dir().join(format!("brew-exec-{label}-{}-{stamp}.rdb", std::process::id()))
    }

    fn native_catalog(label: &str, rows: &[(i64, String)]) -> (PathBuf, TestStore) {
        let path = native_path(label);
        let fields = vec![
            Field::required("id", LogicalType::BigInt),
            Field::required("phrase", LogicalType::Varchar),
        ];
        let mut writer = brew_storage_native::Writer::create(&path, "items", fields).expect("new file");
        for rows in rows.chunks(VECTOR_SIZE) {
            let ids = rows.iter().map(|(id, _)| Value::BigInt(*id)).collect::<Vec<_>>();
            let phrases =
                rows.iter().map(|(_, phrase)| Value::Varchar(phrase.clone())).collect::<Vec<_>>();
            let chunk = Chunk::new(vec![
                Vector::from_values(LogicalType::BigInt, &ids).expect("big integers"),
                Vector::from_values(LogicalType::Varchar, &phrases).expect("strings"),
            ])
            .expect("matching columns");
            writer.append(&chunk).expect("rows");
        }
        writer.finish().expect("commit");
        let native = brew_storage_native::Catalog::open(&path).expect("reopen");
        let mut catalog = TestStore::new();
        catalog
            .create_native_table(std::sync::Arc::new(native.table("items").expect("stored table")))
            .expect("attach");
        (path, catalog)
    }

    fn pair_plan() -> Plan {
        Plan::parse(
            "Aggregate #1 groups=[#0.0::BIGINT, #0.1::VARCHAR] \
             aggregates=[count_star()::BIGINT]\n  \
             Get memory.main.items AS items #0 [id::BIGINT, phrase::VARCHAR]",
        )
        .expect("a two-key grouped count")
    }

    fn pair_frequencies(
        plan: &Plan,
        catalog: &TestStore,
        top: usize,
    ) -> Option<super::NativePairFrequencies> {
        let Some(logical::Aggregate { input, groups, aggregates, .. }) =
            (plan.node(plan.root())).downcast_ref::<logical::Aggregate>().copied()
        else {
            panic!("the root is an aggregate")
        };
        native_pair_frequencies(plan, &TestCatalog(catalog), input, groups, aggregates, top)
            .expect("metadata reads")
    }

    #[test]
    fn sparse_occurrences_compute_two_key_top_counts_at_query_time() {
        let mut rows = Vec::new();
        rows.extend(std::iter::repeat_n((1, "a".to_string()), VECTOR_SIZE + 5));
        rows.extend(std::iter::repeat_n((1, "b".to_string()), 4));
        rows.extend(std::iter::repeat_n((2, "x".to_string()), 3));
        rows.push((3, "y".to_string()));
        let (path, catalog) = native_catalog("pair-frequencies", &rows);
        let answer = pair_frequencies(&pair_plan(), &catalog, 2).expect("query-time result");
        assert_eq!(answer.entries.len(), 2);
        assert!(answer.entries.contains(&(
            vec![Value::BigInt(1), Value::Varchar("a".to_string())],
            u64::try_from(VECTOR_SIZE + 5).expect("a small vector width"),
        )));
        assert!(
            answer.entries.contains(&(vec![Value::BigInt(1), Value::Varchar("b".to_string())], 4))
        );
        fs::remove_file(path).expect("clean up");
    }

    #[test]
    fn sparse_occurrences_refuse_a_pair_tied_with_the_omitted_tail() {
        let rows = (0..513_i64).map(|id| (id, format!("phrase {id}"))).collect::<Vec<_>>();
        let (path, catalog) = native_catalog("pair-fallback", &rows);
        assert!(
            pair_frequencies(&pair_plan(), &catalog, 10).is_none(),
            "a count of one cannot beat an omitted first-key count of one"
        );
        fs::remove_file(path).expect("clean up");
    }

    /// How many rows `predicate` keeps over `items`, as far as the file can say without reading.
    fn filtered_rows(catalog: &TestStore, predicate: &str) -> Option<u64> {
        let plan = Plan::parse(&format!(
            "Filter {predicate}\n  Get memory.main.items AS items #0 [id::BIGINT, phrase::VARCHAR]"
        ))
        .expect("a filtered scan");
        known_rows(&plan, &TestCatalog(catalog), plan.root()).expect("metadata reads")
    }

    #[test]
    fn a_listed_constant_counts_its_filter_from_an_incomplete_synopsis() {
        let mut rows = Vec::new();
        for (id, times) in [(0, 100), (1, 50), (2, 30), (3, 20)] {
            rows.extend(std::iter::repeat_n((id, format!("phrase {id}")), times));
        }
        let (path, catalog) = native_catalog("listed-filter", &rows);
        assert_eq!(filtered_rows(&catalog, "(#0.0::BIGINT <> 0::BIGINT)::BOOLEAN"), Some(100));
        assert_eq!(filtered_rows(&catalog, "(#0.0::BIGINT = 1::BIGINT)::BOOLEAN"), Some(50));
        assert_eq!(
            filtered_rows(&catalog, "(#0.0::BIGINT <> 3::BIGINT)::BOOLEAN"),
            None,
            "the synopsis keeps the two leading values, so the fourth has no count to subtract"
        );
        fs::remove_file(path).expect("clean up");
    }

    fn plan(direction: &str) -> Plan {
        Plan::parse(&format!(
            "TopN 10 offset 0 [#2.2::BIGINT {direction} NULLS LAST]\n  \
             Project #2 [#1.0::BIGINT AS WatchID, #1.1::INTEGER AS ClientIP, #1.2::BIGINT AS c]\n    \
             Aggregate #1 groups=[#0.0::BIGINT, #0.1::INTEGER] \
             aggregates=[count_star()::BIGINT]\n      \
             Values #0 [WatchID::BIGINT, ClientIP::INTEGER] rows=[]"
        ))
        .expect("a grouped count plan")
    }

    #[test]
    fn count_descending_topn_marks_its_aggregate() {
        let plan = plan("DESC");
        let Some(logical::TopN { input, keys, .. }) =
            (plan.node(plan.root())).downcast_ref::<logical::TopN>().copied()
        else {
            panic!("the root is a TopN")
        };
        let (aggregate, call) = count_top_aggregate(&plan, input, keys).expect("the grouped count");
        assert!({ (plan.node(aggregate)).is::<logical::Aggregate>() });
        assert_eq!(call, 0, "the count is the only call");
    }

    #[test]
    fn count_descending_topn_crosses_several_passthrough_projects() {
        let plan = Plan::parse(
            "TopN 10 offset 0 [#3.1::BIGINT DESC NULLS LAST]\n  \
             Project #3 [#2.0::INTEGER AS ClientIP, #2.1::BIGINT AS c]\n    \
             Project #2 [#1.0::INTEGER AS column0, #1.1::BIGINT AS column1]\n      \
             Aggregate #1 groups=[#0.0::INTEGER] aggregates=[count_star()::BIGINT]\n        \
             Values #0 [ClientIP::INTEGER] rows=[]",
        )
        .expect("a grouped count under two projects");
        let Some(logical::TopN { input, keys, .. }) =
            (plan.node(plan.root())).downcast_ref::<logical::TopN>().copied()
        else {
            panic!("the root is a TopN")
        };
        let (aggregate, call) = count_top_aggregate(&plan, input, keys).expect("the grouped count");
        assert!({ (plan.node(aggregate)).is::<logical::Aggregate>() });
        assert_eq!(call, 0, "the count is the only call");
    }

    #[test]
    fn count_ascending_cannot_discard_large_counts() {
        let plan = plan("ASC");
        let Some(logical::TopN { input, keys, .. }) =
            (plan.node(plan.root())).downcast_ref::<logical::TopN>().copied()
        else {
            panic!("the root is a TopN")
        };
        assert!(count_top_aggregate(&plan, input, keys).is_none());
    }

    #[test]
    fn distinct_count_descending_topn_marks_its_aggregate() {
        let plan = Plan::parse(
            "TopN 10 offset 0 [#1.1::BIGINT DESC NULLS LAST]\n  \
             Aggregate #1 groups=[#0.0::VARCHAR] \
             aggregates=[count(DISTINCT #0.1::BIGINT)::BIGINT]\n    \
             Values #0 [SearchPhrase::VARCHAR, UserID::BIGINT] rows=[]",
        )
        .expect("a grouped distinct count plan");
        let Some(logical::TopN { input, keys, .. }) =
            (plan.node(plan.root())).downcast_ref::<logical::TopN>().copied()
        else {
            panic!("the root is a TopN")
        };
        let (aggregate, call) =
            count_top_aggregate(&plan, input, keys).expect("the distinct count");
        assert!({ (plan.node(aggregate)).is::<logical::Aggregate>() });
        assert_eq!(call, 0, "the distinct count is the only call");
    }

    #[test]
    fn count_descending_topn_finds_a_later_aggregate_call() {
        let plan = Plan::parse(
            "TopN 10 offset 0 [#1.2::BIGINT DESC NULLS LAST]\n  \
             Aggregate #1 groups=[#0.0::INTEGER] \
             aggregates=[sum(#0.1::SMALLINT)::HUGEINT, count_star()::BIGINT, avg(#0.2::SMALLINT)::DOUBLE, count(DISTINCT #0.3::BIGINT)::BIGINT]\n    \
             Values #0 [RegionID::INTEGER, AdvEngineID::SMALLINT, ResolutionWidth::SMALLINT, UserID::BIGINT] rows=[]",
        )
        .expect("a mixed aggregate plan");
        let Some(logical::TopN { input, keys, .. }) =
            (plan.node(plan.root())).downcast_ref::<logical::TopN>().copied()
        else {
            panic!("the root is a TopN")
        };
        let (aggregate, call) = count_top_aggregate(&plan, input, keys).expect("the grouped count");
        assert!({ (plan.node(aggregate)).is::<logical::Aggregate>() });
        assert_eq!(call, 1, "the count is the second of the four calls");
    }

    #[test]
    fn a_count_having_lower_bound_marks_the_count_call() {
        let plan = Plan::parse(
            "Filter (#1.2::BIGINT > 100::BIGINT)::BOOLEAN\n  \
             Aggregate #1 groups=[#0.0::BIGINT] \
             aggregates=[avg(#0.1::BIGINT)::DOUBLE, count_star()::BIGINT]\n    \
             Values #0 [key::BIGINT, value::BIGINT] rows=[]",
        )
        .expect("an aggregate with a HAVING filter");
        let Some(logical::Filter { input, predicate }) =
            (plan.node(plan.root())).downcast_ref::<logical::Filter>().copied()
        else {
            panic!("the root is a Filter")
        };
        let (aggregate, call, minimum) =
            count_having_aggregate(&plan, input, predicate).expect("the count bound");
        assert_eq!(aggregate, input);
        assert_eq!((call, minimum), (1, 101));
    }

    #[test]
    fn an_upper_count_having_bound_cannot_drop_aggregate_output() {
        let mut plan = Plan::parse(
            "Filter (#1.1::BIGINT > 100::BIGINT)::BOOLEAN\n  \
             Aggregate #1 groups=[#0.0::BIGINT] aggregates=[count_star()::BIGINT]\n    \
             Values #0 [key::BIGINT] rows=[]",
        )
        .expect("an aggregate with a HAVING filter");
        let Some(logical::Filter { input, predicate }) =
            (plan.node(plan.root())).downcast_ref::<logical::Filter>().copied()
        else {
            panic!("the root is a Filter")
        };
        let Some(&CompareExpr { left, right, .. }) = plan.expr_as::<CompareExpr>(predicate) else {
            panic!("the predicate is a comparison")
        };
        let less = plan.add_expression(
            CompareExpr { op: CompareOp::Less, left, right },
            LogicalType::Boolean,
        );
        assert!(count_having_aggregate(&plan, input, less).is_none());
    }
}
