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
mod aggregate_statistics;
pub use brew_physical_planner::aggregate_statistics::summarized;
use brew_physical_planner::aggregate_statistics::{self as statistics, count_scan_bound};
use brew_physical_planner::operators::{stored_column, whole_table};
mod context;
use brew_physical_planner::operators::explain;
mod pipeline_builder;
mod table_scan;
#[cfg(test)]
mod test_support;

pub use brew_storage::TableResolver;
pub use context::{BuildContext, ExplainMetadata};
pub use pipeline_builder::explain as physical_explain;
#[cfg(test)]
pub(crate) use test_support::{TestCatalog, TestStore};

use std::sync::Arc;

use brew_common::bounds::{Bound, Op};
use brew_common::metrics::{Counters, Driver, Report};
use brew_common::seam::Settings;
use brew_common::{Cancel, Error, Field, LogicalType, Memory, Result, Rule, Session, Value};
use brew_functions::table::{SystemInput, TableExecution};
use brew_logical_planner::{
    AggregateExpr, ColumnBinding, ConstantExpr, ExprRef, JoinKind, NodeRef, PipelineRef, Plan,
    ROOT, Shape, Slice, seams_of,
};
use brew_pipeline::{BufferId, PipelineId};
use brew_pipeline::{GlobalOperatorState, GlobalSinkState, GlobalSourceState};
use brew_pipeline::{Pipeline, Watched, root, root_in_order};
use brew_storage::engine::TableStorage;
use brew_storage::{Parent, RowAccess, SystemTableContext};
#[cfg(test)]
use brew_vector::Chunk;
use brew_vector::NO_ROW;

use crate::query::Query;
use crate::scan::aggregate::{Frequencies, ProjectionDistinct, Summary};
use crate::scan::system::Metadata;
use brew_expr::{BoundSchema, ExpressionExecutor};
use brew_physical_planner::operators::Buffered;
pub use brew_physical_planner::operators::join::bindings::{sibling_reads, walks_siblings};
use brew_physical_planner::operators::join::sideways::{self, Exact, Sideways, Stored};
use brew_physical_planner::operators::join::{
    bindings::{equated, exact, scanned, walk},
    siblings::Siblings,
};
use brew_physical_planner::operators::table_scan::Filters;
use brew_physical_planner::operators::top_n::cutoff::{self, Cutoff};
use brew_physical_planner::operators::{
    common::BinaryStates,
    join::JoinFilters,
    link_join::{Linked, Resolve, Tested},
};
use brew_physical_planner::registries;
pub use brew_physical_planner::scan_driver::{Handoff, TopCut};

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
        false,
        Vec::new(),
    )
}

/// Builds vectorized pipelines from `plan` using an explicit [`BuildContext`].
///
/// # Errors
/// The same errors as [`build_measured`].
pub fn build_with_context<'a>(plan: &'a Plan, ctx: BuildContext<'a, '_>) -> Result<Query<'a>> {
    build_root(plan, ctx, RootMode::Execute)
}

/// Build the already planned root, including physical rewrites, without planning it again.
///
/// # Errors
/// Reject a different logical root or an operator that cannot be prepared.
pub fn build_physical<'a>(
    plan: &'a Plan,
    physical: &brew_physical_planner::PhysicalPlan,
    ctx: BuildContext<'a, '_>,
) -> Result<Query<'a>> {
    build_root(plan, ctx, RootMode::Planned(physical, statistics::AggregateStatistics::default()))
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
        false,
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
        true,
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
    let cutoff = Some(cut.cutoff());
    build_measured_with_sink(
        plan,
        catalog,
        BuildUnder { cancel, memory, seams, session, report: &report, cutoff, explain: None },
        Some(sink),
        pruned,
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
    let cutoff = cut.map(|cut| cut.cutoff());
    build_measured_with_sink(
        plan,
        catalog,
        BuildUnder { cancel, memory, seams, session, report: &report, cutoff, explain: None },
        Some(sink),
        pruned,
        handoffs.iter().map(Handoff::filter).collect(),
    )
}

/// Check for an aggregate over column-accessible storage. This does not prove an
/// exact answer. Use [`brew_physical_planner::PhysicalPlan::aggregate_statistics`] for backend selection.
///
/// # Errors
/// Returns catalog errors when resolving a scan in the statement view.
pub fn is_summary_candidate(
    physical: &brew_physical_planner::PhysicalPlan,
    catalog: &dyn TableResolver<'_>,
) -> Result<bool> {
    use brew_physical_planner::{Aggregate, TableScan, TableScanSource};
    let nodes = physical.operators();
    if !nodes.iter().any(|op| {
        op.node.downcast_ref::<Aggregate>().is_some_and(|agg| {
            nodes[agg.input]
                .node
                .downcast_ref::<TableScan>()
                .is_some_and(|scan| scan.predicate.is_none())
        })
    }) {
        return Ok(false);
    }
    for scan in nodes.iter().filter_map(|op| op.node.downcast_ref::<TableScan>()) {
        let TableScanSource::Catalog { table, .. } = &scan.source else {
            return Ok(false);
        };
        let storage = catalog.resolve_table(&table.catalog, &table.schema, &table.table)?;
        if catalog.row_access(storage).is_none() {
            return Ok(false);
        }
    }
    Ok(true)
}

struct BuildUnder<'b> {
    cancel: &'b Cancel,
    memory: &'b Memory,
    seams: &'b Settings,
    session: &'b Session,
    report: &'b Report,
    /// A cutoff from a top N the caller runs, for the scan at the bottom of the plan.
    cutoff: Option<Arc<Cutoff>>,
    /// Optional read-only planning metadata consumed by `physical::Explain` operators.
    explain: Option<ExplainMetadata<'b>>,
}

fn build_measured_with_sink<'a>(
    plan: &'a Plan,
    catalog: &dyn TableResolver<'a>,
    under: BuildUnder<'_>,
    sink: Option<Arc<dyn GlobalSinkState + 'a>>,
    pruning_only: bool,
    handoffs: Vec<Arc<Sideways<'a>>>,
) -> Result<Query<'a>> {
    let mode = if pruning_only { RootMode::PruneFilter } else { RootMode::Execute };
    build_from(plan, catalog, under, sink, mode, handoffs, plan.root(), Vec::new())
}

/// Build a validated terminal Insert using the coordinator's execution handle.
///
/// # Errors
/// Reject mismatched targets or an input graph that cannot execute.
pub fn build_insert<'a>(
    plan: &'a Plan,
    physical: &brew_physical_planner::PhysicalPlan,
    state: Arc<brew_physical_planner::InsertGlobalState>,
    ctx: BuildContext<'a, '_>,
) -> Result<Query<'a>> {
    if physical.root().logical != plan.root()
        || !physical
            .root()
            .node
            .downcast_ref::<brew_physical_planner::Insert>()
            .is_some_and(|insert| &insert.target == state.target())
    {
        return Err(Error::internal("invalid terminal Insert"));
    }
    build_root(plan, ctx, RootMode::Insert(physical, state))
}

fn build_root<'a>(
    plan: &'a Plan,
    ctx: BuildContext<'a, '_>,
    mode: RootMode<'_, 'a>,
) -> Result<Query<'a>> {
    if let RootMode::Planned(physical, _) = &mode
        && physical.root().logical_output() != plan.root()
    {
        return Err(Error::internal("physical plan does not produce the query root"));
    }
    let under = BuildUnder {
        cancel: ctx.execution.cancel,
        memory: ctx.execution.budget.memory,
        seams: ctx.seams,
        session: ctx.execution.session,
        report: ctx.report,
        cutoff: None,
        explain: ctx.explain,
    };
    build_from(plan, ctx.resolver, under, None, mode, Vec::new(), plan.root(), Vec::new())
}

enum RootMode<'p, 'a> {
    Planned(&'p brew_physical_planner::PhysicalPlan, statistics::AggregateStatistics<'a>),
    Insert(&'p brew_physical_planner::PhysicalPlan, Arc<brew_physical_planner::InsertGlobalState>),
    Execute,
    PruneFilter,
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
    build_from(plan, catalog, under, Some(sink), RootMode::Execute, Vec::new(), top, held)
}

/// What a recursive definition needs to build its rounds with, taken from the build of the query
/// it is in.
#[derive(Debug)]
pub(crate) struct Round<'a> {
    pub(crate) plan: &'a Plan,
    pub(crate) catalog: Arc<dyn TableResolver<'a> + 'a>,
    /// The side that runs once per round.
    pub(crate) recursive: NodeRef,
    pub(crate) cancel: Cancel,
    pub(crate) memory: Memory,
    pub(crate) seams: Settings,
    pub(crate) session: Session,
    /// The materialisations outside the definition that it can read, which are filled before it
    /// starts.
    pub(crate) outer: Vec<(u32, Buffered)>,
}

impl<'q> brew_physical_planner::operators::IterationDriver<'q> for Round<'q> {
    fn run(
        &self,
        mut bindings: Vec<(u32, Buffered)>,
        sink: Arc<dyn GlobalSinkState + 'q>,
        lease: &brew_pipeline::Lease<'_>,
    ) -> Result<()> {
        let report = Report::new();
        let mut held = self.outer.clone();
        held.append(&mut bindings);
        build_round(self, &report, held, sink)?.run_on(&self.cancel, lease)
    }
}

#[allow(clippy::too_many_arguments)]
fn build_from<'a>(
    plan: &'a Plan,
    catalog: &dyn TableResolver<'a>,
    under: BuildUnder<'_>,
    sink: Option<Arc<dyn GlobalSinkState + 'a>>,
    mode: RootMode<'_, 'a>,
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
        aggregate_statistics: statistics::AggregateStatistics::default(),
        insert: None,
        plan,
        catalog,
        cancel,
        memory,
        seams,
        session,
        report,
        explain,
        force_profiling: false,
        pipeline_offset: 0,
        shape,
        done: Vec::new(),
        reads: false,
        drivers: Vec::new(),
        pruning: Vec::new(),
        needles: Vec::new(),
        sideways: handoffs.next(),
        above: handoffs.collect(),
        armed: Vec::new(),
        cutoff,
        marking: None,
        held,
    };
    let segment = match building.prepare_root(top, sink.is_none(), mode)? {
        pipeline_builder::PreparedRoot::Open(segment) => segment,
        pipeline_builder::PreparedRoot::Terminal(schema) => {
            return Ok(
                Query::new(building.done, building.drivers, None, schema)?.reading(building.reads)
            );
        }
    };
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

/// What an ungrouped aggregation produces, worked out from the plan rather than from its input.
///
/// With no groups the output is one field per aggregate, named after the call and typed by what the
/// binder decided it returns, and none of that depends on the rows underneath. That is what lets a
/// summary answer without building the operators below it, which is the whole point: an input that
/// gets built also gets run.
fn summary_schema(plan: &Plan, index: u32, aggregates: Slice) -> Result<BoundSchema> {
    let mut fields = Vec::with_capacity(plan.expr_list(aggregates).len());
    for &reference in plan.expr_list(aggregates) {
        let Some(&AggregateExpr { name, .. }) = plan.expr_as::<AggregateExpr>(reference) else {
            return Err(Error::internal("an aggregate list holds something that is not a call"));
        };
        fields.push(Field::new(plan.string(name).to_string(), plan.expr_type(reference).clone()));
    }
    Ok(BoundSchema::numbered(fields, index))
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
    schema: BoundSchema,
    /// The pipelines this one cannot start before.
    after: Vec<PipelineRef>,
    /// Whether the source reads a stored table or a file.
    reads: bool,
}

impl<'a> Segment<'a> {
    /// A segment that is just its source.
    fn new(source: Arc<dyn GlobalSourceState + 'a>, schema: BoundSchema) -> Self {
        Self { source, streams: Vec::new(), schema, after: Vec::new(), reads: false }
    }

    /// A segment reading what a pipeline breaker finalised into.
    fn reading(
        source: Arc<dyn GlobalSourceState + 'a>,
        schema: BoundSchema,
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
    fn then(mut self, stream: Arc<dyn GlobalOperatorState + 'a>, schema: BoundSchema) -> Self {
        self.streams.push(stream);
        self.schema = schema;
        self
    }
}

/// What the walk down the plan carries with it.
struct Building<'a, 'b> {
    aggregate_statistics: statistics::AggregateStatistics<'a>,
    insert: Option<Arc<brew_physical_planner::InsertGlobalState>>,
    plan: &'a Plan,
    catalog: &'b dyn TableResolver<'a>,
    cancel: &'b Cancel,
    memory: &'b Memory,
    seams: &'b Settings,
    /// What `SET` has left the settings at, which only `duckdb_settings()` reads.
    session: &'b Session,
    report: &'b Report,
    explain: Option<ExplainMetadata<'b>>,
    /// Forces per-operator CPU profiling regardless of session setting (for `EXPLAIN ANALYZE`).
    force_profiling: bool,
    /// Offset added to pipeline IDs when closing pipelines (isolates child `EXPLAIN ANALYZE` DAGs).
    pipeline_offset: u32,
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
    /// [`crate::join::hash_join::Probe::narrowed_by`].
    armed: Vec<Arc<Sideways<'a>>>,
    /// The cutoff of the TopN whose input is being walked into, for the scan at the bottom of it.
    ///
    /// The same walk `sideways` survives, minus the table function: a file scan prunes by row group
    /// of somebody else's file rather than by part of ours, so there is nothing down there for a
    /// cutoff to be measured against yet. See [`brew_physical_planner::operators::top_n::cutoff`].
    cutoff: Option<Arc<Cutoff>>,
    /// The filter directly under an aggregate that reads a marked chunk, for the filter arm to tell
    /// the scan or the filter operator to mark the rows it keeps rather than cut them. See
    /// [`marks_through`].
    marking: Option<NodeRef>,
    /// The materialisations whose bodies are being walked, innermost last.
    held: Vec<Held>,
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
        let offset = self.pipeline_offset;
        let mut pipeline = Pipeline::new(PipelineId(id + offset), segment.source, sink);
        for stream in segment.streams {
            pipeline = pipeline.then(stream);
        }
        for after in segment.after {
            pipeline = pipeline.after(PipelineId(after + offset));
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
            .charging_cpu(self.force_profiling || profiling(self.session))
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

    /// Materialize session-dependent metadata once per execution.
    fn metadata_cursor(&self, op: &brew_physical_planner::TableFunction) -> Result<Metadata> {
        let plan = self.plan;
        let brew_physical_planner::TableFunction { index, args, columns, execution, .. } = *op;
        let TableExecution::System(input) = execution else {
            return Err(Error::internal("non-metadata function planned as a metadata scan"));
        };
        let name = &op.function_name;
        let argument =
            (input == SystemInput::TableName).then(|| pragma_name(plan, args)).transpose()?;
        let arg = argument.as_deref();
        let values = if input == SystemInput::Constants {
            plan.expr_list(args)
                .iter()
                .map(|argument| match plan.expr_as::<ConstantExpr>(*argument) {
                    Some(constant) => Ok(plan.value(constant.value)),
                    None => Err(Error::not_implemented(format!(
                        "{name}() given an argument that is not a constant"
                    ))),
                })
                .collect::<Result<Vec<_>>>()?
        } else {
            Vec::new()
        };
        let strategies = input == SystemInput::Strategies;
        let strategy_rows = if strategies { registries().rows() } else { Vec::new() };
        let mut context = SystemTableContext::new(self.session, self.memory)
            .with_strategies(&strategy_rows)
            .with_optimizers(&brew_logical_planner::optimizer::UPSTREAM);
        context.arguments = &values;
        context.implementation =
            plan.system_functions.get(&index).map(|entry| entry.implementation().as_ref() as _);
        context.table_functions = plan.table_function_catalog.as_ref().map(|view| view as _);
        let provider = self.catalog.system_tables();
        let resolved = match provider {
            Some(provider) => provider.query_rows(name, arg, context)?,
            None => None,
        };
        let (fields, rows) = match resolved {
            Some(table) => table,
            None => {
                brew_system_tables::query_runtime_rows(name, arg, context)?.ok_or_else(|| {
                    if provider.is_none() {
                        Error::not_implemented(format!(
                            "system table \"{name}\" requires a registered SystemTableProvider"
                        ))
                    } else {
                        Error::not_implemented(format!("system table \"{name}\" is not registered"))
                    }
                })?
            }
        };
        Metadata::new(name, &fields, &rows, plan, index, columns)
    }

    /// Everything a link join needs out of the catalog, or the reason it cannot be built.
    ///
    /// The edge is derived here rather than carried in the plan, and the derivation is the reason
    /// `Plan::check` insists on one equality per key column. Each equality names two columns, each
    /// of them a binding into a table index, and a table index reaches the `TableScan` that introduced
    /// it, and a `TableScan` names a stored table whose columns have positions. So the four fields of the
    /// [`brew_storage_cask::graph::Edge`] a stored link is looked up by are read out of the plan rather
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
        join: &brew_physical_planner::LinkJoin,
    ) -> Result<Linked> {
        let (plan, catalog) = (self.plan, self.catalog);
        let refuse =
            |why: &str| Error::internal(format!("a link join over {why}, which cannot be read"));
        // A replacement operator can bypass with_new_expressions. Only the original
        // equality columns and child lookup expression have a proven stored edge.
        let Some((&rid, conditions)) = join.exprs.split_last() else {
            return Err(refuse("no lookup expression"));
        };
        let original = plan.node(reference).downcast_ref::<logical::LinkJoin>();
        if !original.is_some_and(|source| {
            source.child == child
                && source.parent == parent
                && source.kind == join.kind
                && source.keyed == join.keyed
                && source.rid == rid
                && plan.expr_list(source.conditions) == conditions
        }) {
            return Err(Error::not_implemented("physical LinkJoin lookup requires replanning"));
        }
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
        let keys = conditions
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
        let by = if join.keyed {
            self.by_key(parent_table, parent_index, parent_columns, &oriented)?
        } else {
            self.by_link(child, parent_table, parent_index, parent_columns, &oriented)?
        };
        // A semi or an anti join reads no column of the parent, which is not a special case here so
        // much as the reason those two are nearly free: the list below is empty, so the operator
        // holds nothing, reads nothing, and its output is the child's columns as they arrived.
        let reads = !matches!(join.kind, JoinKind::Semi | JoinKind::Anti);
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
                brew_physical_planner::operators::join::columns(plan, test, &mut |binding| {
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
            let schema = BoundSchema::numbered(scanned, parent_index);
            let tests = tests
                .iter()
                .map(|&test| ExpressionExecutor::one(plan, test, &schema))
                .collect::<Result<Vec<_>>>()?;
            Some(Tested { columns, tests })
        };
        Ok(Linked {
            by,
            parent: Arc::new(Parent::new(
                catalog
                    .row_access(parent_table)
                    .ok_or_else(|| Error::internal("link join parent has no row store"))?
                    .share(),
                budget,
            )),
            projected,
            parent_schema: BoundSchema::numbered(fields, parent_index),
            keys: oriented,
            tested,
        })
    }

    /// The identity key map of the parent over the one column the join is on, as the smallest key
    /// and the number of keys after it, for a link join that finds the parent by the child's key.
    fn by_key(
        &self,
        parent_table: &'a dyn TableStorage,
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
        let rows = self
            .catalog
            .row_access(parent_table)
            .and_then(RowAccess::stored)
            .ok_or_else(|| refuse("a parent not in one file"))?;
        let map = rows.shared_key_map(column).ok_or_else(|| refuse("a parent with no key map"))?;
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
        parent_table: &'a dyn TableStorage,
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
            catalog.row_access(child_table).and_then(RowAccess::stored),
            catalog.row_access(parent_table).and_then(RowAccess::stored),
        ) else {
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
            } else if let Some(logical::CatalogScan { index, .. }) =
                matched_relation.catalog_scan().copied()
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
    let child_rows = catalog.row_access(child_table)?.stored_arc()?;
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
    let parent_rows = catalog.row_access(parent_table)?.stored_arc()?;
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
fn marks_through(plan: &Plan, input: NodeRef, keys: &[ExprRef], calls: &[ExprRef]) -> bool {
    if !{ (plan.node(input)).is::<logical::Filter>() } {
        return false;
    }
    let plain = calls
        .iter()
        .all(|&call| plan.expr_as::<AggregateExpr>(call).is_some_and(|agg| !agg.distinct));
    !keys.is_empty()
        && plain
        && !keys
            .iter()
            .chain(calls)
            .any(|&expr| brew_logical_planner::optimizer::volatile(plan, expr))
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    use brew_common::{Field, LogicalType, Value};
    use brew_logical_planner::Plan;
    use brew_physical_planner::aggregate_statistics::StoredAggregate;
    use brew_vector::{Chunk, VECTOR_SIZE, Vector};

    use super::{TestCatalog, TestStore};

    fn cask_path(label: &str) -> PathBuf {
        let stamp = SystemTime::now().duration_since(UNIX_EPOCH).expect("time advances").as_nanos();
        std::env::temp_dir().join(format!("brew-exec-{label}-{}-{stamp}.rdb", std::process::id()))
    }

    fn cask_catalog(label: &str, rows: &[(i64, String)]) -> (PathBuf, TestStore) {
        let path = cask_path(label);
        let fields = vec![
            Field::required("id", LogicalType::BigInt),
            Field::required("phrase", LogicalType::Varchar),
        ];
        let mut writer =
            brew_storage_cask::Writer::create(&path, "items", fields).expect("new file");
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
        let cask = brew_storage_cask::Catalog::open(&path).expect("reopen");
        let mut catalog = TestStore::new();
        catalog
            .create_snapshot_table(std::sync::Arc::new(cask.table("items").expect("stored table")))
            .expect("attach");
        (path, catalog)
    }

    fn pair_frequencies(catalog: &TestStore, top: usize) -> Option<Vec<(Vec<Value>, u64)>> {
        let plan = Plan::parse(&format!(
            "TopN {top} offset 0 [#1.2::BIGINT DESC NULLS LAST]\n  \
             Aggregate #1 groups=[#0.0::BIGINT, #0.1::VARCHAR] aggregates=[count_star()::BIGINT]\n    \
             TableScan memory.main.items AS items #0 [id::BIGINT, phrase::VARCHAR]"
        )).expect("a two-key grouped count");
        let physical = brew_physical_planner::plan_physical(&plan, plan.root()).unwrap();
        let mut stats = physical
            .aggregate_statistics(&plan, &TestCatalog(catalog), &brew_common::Session::new())
            .unwrap();
        let (index, _) = physical
            .operators()
            .iter()
            .enumerate()
            .find(|(_, op)| op.node.downcast_ref::<brew_physical_planner::Aggregate>().is_some())
            .unwrap();
        match stats.take(&physical.operators()[index])?.1? {
            StoredAggregate::Groups(groups, "cask pair frequencies") => Some(groups),
            other => panic!("unexpected stored result: {other:?}"),
        }
    }

    #[test]
    fn sparse_occurrences_compute_two_key_top_counts_at_query_time() {
        let mut rows = Vec::new();
        rows.extend(std::iter::repeat_n((1, "a".to_string()), VECTOR_SIZE + 5));
        rows.extend(std::iter::repeat_n((1, "b".to_string()), 4));
        rows.extend(std::iter::repeat_n((2, "x".to_string()), 3));
        rows.push((3, "y".to_string()));
        let (path, catalog) = cask_catalog("pair-frequencies", &rows);
        let groups = pair_frequencies(&catalog, 2).expect("query-time result");
        assert_eq!(groups.len(), 2);
        assert!(groups.contains(&(
            vec![Value::BigInt(1), Value::Varchar("a".to_string())],
            u64::try_from(VECTOR_SIZE + 5).expect("a small vector width"),
        )));
        assert!(groups.contains(&(vec![Value::BigInt(1), Value::Varchar("b".to_string())], 4)));
        fs::remove_file(path).expect("clean up");
    }

    #[test]
    fn sparse_occurrences_refuse_a_pair_tied_with_the_omitted_tail() {
        let rows = (0..513_i64).map(|id| (id, format!("phrase {id}"))).collect::<Vec<_>>();
        let (path, catalog) = cask_catalog("pair-fallback", &rows);
        assert!(
            pair_frequencies(&catalog, 10).is_none(),
            "a count of one cannot beat an omitted first-key count of one"
        );
        fs::remove_file(path).expect("clean up");
    }

    /// How many rows `predicate` keeps over `items`, as far as the file can say without reading.
    fn filtered_rows(catalog: &TestStore, predicate: &str) -> Option<u64> {
        let plan = Plan::parse(&format!(
            "Aggregate #1 groups=[] aggregates=[count_star()::BIGINT]\n  Filter {predicate}\n    TableScan memory.main.items AS items #0 [id::BIGINT, phrase::VARCHAR]"
        ))
        .expect("a filtered scan");
        super::summarized(&plan, &TestCatalog(catalog), plan.root()).unwrap().map(|values| {
            let [Value::BigInt(count)] = values.as_slice() else {
                panic!("expected a scalar count")
            };
            u64::try_from(*count).unwrap()
        })
    }

    #[test]
    fn a_listed_constant_counts_its_filter_from_an_incomplete_synopsis() {
        let mut rows = Vec::new();
        for (id, times) in [(0, 100), (1, 50), (2, 30), (3, 20)] {
            rows.extend(std::iter::repeat_n((id, format!("phrase {id}")), times));
        }
        let (path, catalog) = cask_catalog("listed-filter", &rows);
        assert_eq!(filtered_rows(&catalog, "(#0.0::BIGINT <> 0::BIGINT)::BOOLEAN"), Some(100));
        assert_eq!(filtered_rows(&catalog, "(#0.0::BIGINT = 1::BIGINT)::BOOLEAN"), Some(50));
        assert_eq!(
            filtered_rows(&catalog, "(#0.0::BIGINT <> 3::BIGINT)::BOOLEAN"),
            None,
            "the synopsis keeps the two leading values, so the fourth has no count to subtract"
        );
        fs::remove_file(path).expect("clean up");
    }
}
