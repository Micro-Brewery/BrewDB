//! The compiled engine's driver, per `docs/specs/compiler/05-pipelines-and-state.md` and
//! `docs/specs/compiler/19-crate-layout.md`.
//!
//! [`compile_physical`] takes an optimized plan down to a [`Compiled`] query: the physical plan, the
//! stages, the generated module and the runtime its handles live in. It refuses anything some
//! layer below does not know yet, and the caller runs the vectorized engine instead. [`Compiled::run`]
//! then runs the stages in order and returns the answer as chunks.
//!
//! The host receives the exact physical scan selected for each pipeline. It applies the
//! predicate's block pruning hints. The generated body evaluates the full expression once
//! per surviving row. An aggregate
//! over a scan runs on as many workers as the scan has threads, each with its own state and its
//! own [`Rt`] made by [`Rt::worker`], and the workers' groups are merged into the query's when
//! they finish. When only a limit with no order reads the groups, the workers agree on the first
//! keys any of them sees, as many as the limit reads, and make groups for those keys and no
//! others. A pipeline over a scan that produces rows and probes no join table runs the same way.
//! When only a sort reads its rows they are put together in the order the workers finish, and
//! otherwise each chunk keeps the number of the morsel it came from and they are put back in that
//! order, because then the order is part of the answer. A pipeline that probes or builds a join
//! table runs on one worker.
//!
//! The breakers between pipelines are run here over the rows the pipeline before them produced,
//! and so is the fetch that reads whole rows back once a top N has picked them. A sort reads its
//! keys as numbers or bytes where their type orders that way, and as values compared by
//! `brew_functions::common::compare` where it does not.

#![allow(unsafe_code)]

mod feed;
mod finish;
mod merge;
mod output;
mod tier;

use std::sync::Mutex;
use std::time::Instant;

use crate::codegen::{Known, Out, Query};
use crate::pipe::{Graph, Source, Stage};
pub use crate::plan::Refusal;
use crate::plan::{Key, Kind};
pub use crate::rt::Ablate;
use crate::rt::Rt;
use brew_common::bounds::Bound;
use brew_common::metrics::{Document, Span};
use brew_common::{Cancel, LogicalType, Result, Value};
use brew_expr::ExprAccess;
use brew_physical_planner::{PhysicalNodeId, PhysicalPlan};
use brew_pipeline::{MaterializedResult, Progress};
use brew_vector::Chunk;

use crate::driver::feed::Feed;
use crate::driver::output::{Destination, StageOutput};
use crate::driver::tier::Tiers;
pub use crate::driver::tier::{Options, Report, Switch, Switches, Tier, moved_up};
use brew_physical_planner::aggregate_statistics::AggregateStatistics;
pub use brew_physical_planner::{ColumnStats, ScanDriver, ScanHandoff, TopCutoff};

/// A query the compiled engine has agreed to run.
#[derive(Debug)]
pub struct Compiled {
    physical: PhysicalPlan,
    // Legacy hosts can still find TopN by logical scan identity. Until the stage
    // carries a physical feedback target, a changed order must disable that shortcut.
    use_logical_cutoffs: bool,
    graph: Graph,
    query: Query,
    tiers: Tiers,
    rt: Rt,
}

/// Batches produced by compiled execution, including tier switches and generation metrics.
#[derive(Debug)]
pub struct CompiledResult {
    /// The column names.
    pub names: Vec<String>,
    /// The column types.
    pub types: Vec<LogicalType>,
    /// The rows.
    pub chunks: Vec<Chunk>,
    /// How many times the query moved between the tiers, which only `SET qc_switch` makes it do.
    pub switches: Switches,
    /// What the tiers did, with the compiles the run made.
    pub report: Report,
}

/// Compiles a pre-planned [`PhysicalPlan`] directly, or says why the compiled engine declines it.
///
/// # Errors
///
/// A refusal from physical operator translation, code generation, or the driver itself. None of
/// them is an error in the query: the caller runs the vectorized engine instead and logs the
/// refusal.
pub fn compile_physical(
    physical: &PhysicalPlan,
    expressions: &dyn ExprAccess,
    host: Option<&dyn ScanDriver>,
    cancel: &Cancel,
    options: Options,
) -> std::result::Result<Compiled, Refusal> {
    compile_at(physical, expressions, host, cancel, options, None)
}

/// Compiled producer of a terminal Insert. It can only be executed into its destination.
#[derive(Debug)]
pub struct CompiledInsert {
    input: Compiled,
    insert: brew_physical_planner::Insert,
}

impl CompiledInsert {
    /// Deliver produced batches once, preserving their physical scan indices.
    ///
    /// # Errors
    /// Reject a different destination and propagate failures without retrying.
    pub fn run_into(
        self,
        under: Under<'_>,
        state: &brew_physical_planner::InsertGlobalState,
    ) -> Result<(Switches, Report)> {
        if &self.insert.target != state.target() {
            return Err(brew_common::Error::internal("wrong compiled Insert destination"));
        }
        self.input.run_into(under, state)
    }
}

/// Compile only the input of an admitted physical Insert. All scans still refer to
/// the original physical plan, including any fused predicates and late fetches.
///
/// # Errors
/// Returns a refusal before any input is evaluated.
pub fn compile_insert(
    physical: &PhysicalPlan,
    expressions: &dyn ExprAccess,
    host: Option<&dyn ScanDriver>,
    cancel: &Cancel,
    options: Options,
) -> std::result::Result<CompiledInsert, Refusal> {
    let insert = physical
        .root()
        .node
        .downcast_ref::<brew_physical_planner::Insert>()
        .ok_or_else(|| Refusal::new("Insert", "expected a terminal Insert"))?;
    let child = physical
        .input_id(physical.root_id(), 0)
        .map_err(|err| Refusal::new("Insert", err.message().to_owned()))?;
    let input = compile_at(physical, expressions, host, cancel, options, Some(child))?;
    Ok(CompiledInsert { input, insert: insert.clone() })
}

fn compile_at(
    physical: &PhysicalPlan,
    expressions: &dyn ExprAccess,
    host: Option<&dyn ScanDriver>,
    cancel: &Cancel,
    options: Options,
    input: Option<PhysicalNodeId>,
) -> std::result::Result<Compiled, Refusal> {
    let started = Instant::now();
    if options.walks && host.is_some_and(|host| host.walks_siblings_for(physical)) {
        return Err(Refusal::new(
            "Siblings",
            "the vectorized engine walks a semi or anti join to each row's siblings through a link, \
             which compiled code does not do yet",
        ));
    }
    let rel = match input {
        Some(at) => crate::plan::lower_at(physical, expressions, at)?,
        None => crate::plan::lower_physical(physical, expressions)?,
    };
    let graph = crate::pipe::split(&rel);
    check(&graph)?;
    let known = host.map(|host| known(&graph, host, options)).unwrap_or_default();
    let planned = started.elapsed();
    let mut rt = Rt::new(cancel.clone());
    rt.set_ablate(options.ablate);
    let query = crate::codegen::generate_with(&graph, &mut rt, &known)?;
    let generated = started.elapsed().saturating_sub(planned);
    // A legacy scan driver can find summaries by logical identity alone.
    // Force row evaluation if that would use the old aggregate call order.
    let mut options = options;
    options.rows |= physical.has_rewritten_aggregates();
    let tiers = Tiers::new(&query.module, options);
    tiers.generated_in(planned, generated);
    let use_logical_cutoffs = physical
        .operators()
        .iter()
        .filter_map(|op| op.node.downcast_ref::<brew_physical_planner::TopN>())
        .all(|top| top.logical_keys(expressions).is_some());
    Ok(Compiled { physical: physical.clone(), use_logical_cutoffs, graph, query, tiers, rt })
}

/// For each stage, what the statistics say about each column it scans, in the form
/// [`crate::codegen::generate_with`] takes.
fn known(graph: &Graph, host: &dyn ScanDriver, options: Options) -> Vec<Vec<Known>> {
    let stored = |stage: &Stage| -> Option<Vec<Known>> {
        let Stage::Pipeline(p) = stage else { return None };
        let Source::Scan { table_ref, columns, .. } = &p.source else { return None };
        // Only a group key column is indexed by its values, so only those are asked for them.
        let keys: &[crate::plan::Expr] = match &p.sink {
            crate::pipe::Sink::Aggregate { groups, .. } => groups,
            _ => &[],
        };
        let key = |at: usize| keys.iter().any(|e| matches!(e.kind, Kind::Column(c) if c == at));
        let dense = !options.ablate.off(Ablate::DENSE);
        let coded = !options.ablate.off(Ablate::CODED);
        let ranges = !options.ablate.off(Ablate::RANGES);
        let column = |(at, c): (usize, &crate::plan::Column)| {
            let want_values = dense && key(at) && c.ty == LogicalType::Varchar;
            let stats = host.column_stats(table_ref, &c.name, want_values);
            Known {
                bits: ranges.then(|| bits(&stats, &c.ty)).flatten(),
                values: want_values.then(|| values(&stats)).flatten(),
                coded: coded && mostly_coded(&stats, &c.ty),
            }
        };
        Some(columns.iter().enumerate().map(column).collect())
    };
    graph.stages.iter().map(|stage| stored(stage).unwrap_or_default()).collect()
}

/// Whether most rows of the column are numbers coded into a dictionary, which the body is then
/// made to read through the codes as it reads text.
fn mostly_coded(stats: &ColumnStats, ty: &LogicalType) -> bool {
    if *ty == LogicalType::Varchar {
        return false;
    }
    matches!(stats.dictionary_rows, Some((coded, rows)) if coded > 0 && coded * 2 >= rows)
}

/// The fewest `k` for which every value of the integer or decimal column is at least `-2^k` and
/// under `2^k`, as the unscaled integer of a decimal, when its zone maps know.
fn bits(stats: &ColumnStats, ty: &LogicalType) -> Option<u32> {
    let signed = matches!(
        ty,
        LogicalType::TinyInt
            | LogicalType::SmallInt
            | LogicalType::Integer
            | LogicalType::BigInt
            | LogicalType::HugeInt
    );
    let unscaled = |b: Bound| match (b, ty) {
        (Bound::Int(v), _) if signed => Some(v),
        (Bound::Scaled { unscaled, scale }, LogicalType::Decimal { scale: s, .. })
            if scale == *s =>
        {
            Some(unscaled)
        }
        _ => None,
    };
    if !signed && !matches!(ty, LogicalType::Decimal { .. }) {
        return None;
    }
    let (low, high) = stats.exact_extremes.as_ref()?;
    let (low, high) = (unscaled(low.clone())?, unscaled(high.clone())?);
    (0..127).find(|&k| low >= -(1i128 << k) && high < 1i128 << k)
}

/// Every value of the text column, when the statistics hold all of them and there are few enough
/// for a grouping on the column to index an array by them.
fn values(stats: &ColumnStats) -> Option<Vec<Vec<u8>>> {
    let all = stats.exact_frequencies.as_ref()?;
    let mut values = Vec::with_capacity(all.len());
    for (value, _) in all {
        match value {
            Value::Varchar(text) => values.push(text.as_bytes().to_vec()),
            Value::Null => {}
            _ => return None,
        }
    }
    values.sort_unstable();
    values.dedup();
    (values.len() <= DOMAIN).then_some(values)
}

/// The most values [`values`] hands the generator for one column.
const DOMAIN: usize = 254;

/// Refuses what the driver cannot run yet.
fn check(graph: &Graph) -> std::result::Result<(), Refusal> {
    for stage in &graph.stages {
        match stage {
            Stage::Pipeline(_) | Stage::Limit { .. } | Stage::Marked { .. } => {}
            Stage::Sort { keys, .. } | Stage::TopN { keys, .. } => {
                if keys.iter().any(|k| !matches!(k.expr.kind, Kind::Column(_))) {
                    return Err(Refusal::new("Sort", "a sort key that is not a column"));
                }
            }
            Stage::Fetch { row, .. } => {
                if !matches!(row.kind, Kind::Column(_)) {
                    return Err(Refusal::new("Fetch", "a row ordinal that is not a column"));
                }
            }
        }
    }
    Ok(())
}

/// What a run needs from the database: the execution context, seam settings, and the host bridge
/// for base scans, late-materialization fetches, and metadata fast-paths.
#[derive(Clone, Copy)]
pub struct Under<'a> {
    /// The common statement identity, token, semantic inputs and resource borrow.
    pub execution: brew_pipeline::Execution<'a>,
    /// The seam settings.
    pub seams: &'a brew_common::seam::Settings,
    /// Scan driver for running base scans and reading storage summaries.
    pub host: &'a dyn ScanDriver,
}

impl std::fmt::Debug for Under<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Under")
            .field("execution", &self.execution)
            .field("seams", &self.seams)
            .finish_non_exhaustive()
    }
}

impl Compiled {
    /// Returns the generated QIR query metadata and module.
    #[must_use]
    pub fn query(&self) -> &Query {
        &self.query
    }

    /// Replaces the generated QIR module and resets tier state (used by differential tests).
    #[doc(hidden)]
    pub fn replace_module(&mut self, module: crate::ir::Module, options: Options) {
        self.query.module = module;
        self.tiers = Tiers::new(&self.query.module, options);
    }
    /// The stages, one line each, the generated module and the [`Report`], for `EXPLAIN (CODEGEN)`.
    #[must_use]
    pub fn explain(&self) -> String {
        self.tiers.prepare_all(&self.query.module);
        format!(
            "{}\n{}\n{}",
            self.graph,
            crate::ir::print::print(&self.query.module),
            self.report()
        )
    }

    /// What the second tier did with the module so far. A pipeline's function is compiled when
    /// the pipeline starts, so before [`Compiled::run`] this has the planning and nothing else,
    /// and [`CompiledResult::report`] has the rest.
    #[must_use]
    pub fn report(&self) -> Report {
        self.tiers.report()
    }

    /// Runs the query.
    ///
    /// # Errors
    ///
    /// Whatever the query raises: an overflow, a failed cast, a cancel, or an error from the scan
    /// underneath.
    pub fn run(self, under: Under<'_>) -> Result<CompiledResult> {
        self.drive(under, None, &AggregateStatistics::default())
    }

    /// Consume a compiled read query and retain the flat result under its execution budget.
    /// The caller supplies physical planning and generation time in `metrics.timing.physical_ns`.
    /// Count completed tier switches even if retaining the result subsequently fails.
    ///
    /// # Errors
    /// Execution and materialization errors are final. Only compilation can refuse a plan.
    pub fn execute(
        self,
        under: Under<'_>,
        metrics: &mut Document,
        record_switches: impl FnOnce(Switches),
    ) -> Result<MaterializedResult> {
        self.execute_with_statistics(
            under,
            &AggregateStatistics::default(),
            metrics,
            record_switches,
        )
    }

    /// Execute using the storage decisions made for this physical plan and statement.
    ///
    /// # Errors
    /// Execution and materialization errors are final.
    pub fn execute_with_statistics(
        self,
        under: Under<'_>,
        statistics: &AggregateStatistics<'_>,
        metrics: &mut Document,
        record_switches: impl FnOnce(Switches),
    ) -> Result<MaterializedResult> {
        let driving = Span::start();
        let CompiledResult { names, types, chunks, switches, report } =
            self.drive(under, None, statistics)?;
        let (wall, cpu) = driving.stop();
        record_switches(switches);

        // Each pipeline compiles as it starts. Move that time from execution into the
        // physical phase, where the statement counts it exactly once.
        report.fill(metrics);
        let timing = &mut metrics.timing;
        timing.physical_ns = timing.physical_ns.saturating_add(timing.backend_ns);
        timing.codegen_ns = timing.physical_ns;
        timing.execute_ns = wall.saturating_sub(timing.backend_ns);
        metrics.resource.cpu_ns = cpu;
        let mut result = MaterializedResult::new(names, types, under.execution.budget.memory);
        result.extend_flat(chunks)?;
        Ok(result)
    }

    /// Deliver the final stage in order to a single sink instance. The same codegen,
    /// scan and breaker stages are used as for [`Self::run`]. Only intermediate results
    /// are retained. Returns the tier switches and compilation report.
    ///
    /// # Errors
    /// Propagates query and sink errors. An error after delivery is terminal.
    pub fn run_into(
        self,
        under: Under<'_>,
        sink: &dyn brew_pipeline::GlobalSinkState,
    ) -> Result<(Switches, Report)> {
        let (stage, limit) = match self.graph.stages.last() {
            Some(Stage::Limit { input, count, offset, .. }) => {
                (*input, output::Limit::new(*count, *offset))
            }
            _ => (self.graph.stages.len().saturating_sub(1), output::Limit::new(None, 0)),
        };
        let target = output::Output::prepare(sink, under.execution.cancel, limit)?;
        let result = self.drive(under, Some((stage, &target)), &AggregateStatistics::default())?;
        target.finish()?;
        Ok((result.switches, result.report))
    }

    fn drive(
        mut self,
        under: Under<'_>,
        output: Option<(usize, &output::Output<'_>)>,
        statistics: &AggregateStatistics<'_>,
    ) -> Result<CompiledResult> {
        let mut outputs = Vec::with_capacity(self.graph.stages.len());
        let last =
            output.map_or_else(|| self.graph.stages.len().saturating_sub(1), |(index, _)| index);
        // The stages whose rows only a sort reads, which may come in any order.
        let mut unordered = vec![false; self.graph.stages.len()];
        // The stages whose rows only a top N reads, with its keys and how many rows it keeps.
        let mut topped: Vec<Option<(Vec<Key>, u64)>> = vec![None; self.graph.stages.len()];
        // The stages whose rows only a limit with no order reads, with how many rows it reads.
        let mut limited: Vec<Option<usize>> = vec![None; self.graph.stages.len()];
        for stage in &self.graph.stages {
            if let Stage::Limit { input, count: Some(count), offset, .. } = stage
                && let Ok(count) = usize::try_from(count.saturating_add(*offset))
            {
                limited[*input] = Some(count);
                if let Stage::Pipeline(p) = &self.graph.stages[*input]
                    && let Some(below) = passed(p)
                {
                    limited[below] = Some(count);
                }
            }
            if let Stage::Sort { input, .. } | Stage::TopN { input, .. } = stage {
                unordered[*input] = true;
            }
            if let Stage::TopN { input, keys, count, offset, .. } = stage {
                let count = count.saturating_add(*offset);
                topped[*input] = Some((keys.clone(), count));
                if let Stage::Pipeline(p) = &self.graph.stages[*input]
                    && let Some((below, keys)) = through(p, keys)
                {
                    topped[below] = Some((keys, count));
                }
            }
        }
        for (at, stage) in self.graph.stages.iter().enumerate() {
            let target = match output {
                Some((index, _)) if at > index => break,
                Some((index, target)) if index == at => Some(target),
                _ => None,
            };
            under.execution.cancel.check()?;
            // The final batches are either streamed or charged once, in their
            // final encoding, by MaterializedResult. Only charge owned outputs.
            // Fetch may return shared host pages. Limit moves its input below.
            let held = (at < last && !matches!(stage, Stage::Limit { .. } | Stage::Fetch { .. }))
                .then(|| Mutex::new(under.execution.budget.memory.reservation()));
            let destination = match (target, &held) {
                (Some(target), _) => Destination::Stream(target),
                (_, Some(held)) => Destination::Retain(held),
                _ => Destination::Collect,
            };
            let chunks = match stage {
                Stage::Pipeline(p) => {
                    let body = self.query.bodies[at]
                        .as_ref()
                        .ok_or_else(|| brew_common::Error::internal("a pipeline with no body"))?;
                    // An aggregate with no groups the table's statistics answer, as they do for the
                    // vectorized engine, reads no rows.
                    if !self.tiers.rows()
                        && let Source::Scan { physical, .. } = &p.source
                        && let Some(values) = {
                            let scan = self.physical.operator(*physical)?;
                            statistics.summary_for_scan(*physical, || {
                                under.host.summarized_for_scan(scan)
                            })?
                        }
                        && let Some(chunk) = summary(values, stage.columns())
                    {
                        let mut chunks = Vec::new();
                        destination.emit(&mut chunks, chunk)?;
                        outputs.push(Some(StageOutput::new(chunks, held)?));
                        continue;
                    }
                    // An earlier stage's rows are taken before the pipeline starts, because how
                    // many there are is what decides its tier.
                    let input = match &p.source {
                        Source::Stage { stage, .. } => Some(take(&mut outputs, *stage)?),
                        Source::Scan { .. } | Source::Values { .. } => None,
                    };
                    let rows = match &p.source {
                        Source::Scan { node, .. } => under.host.scan_rows(*node),
                        Source::Values { rows, .. } => Some(rows.len()),
                        Source::Stage { .. } => {
                            input.as_ref().map(|input| input.chunks.iter().map(Chunk::len).sum())
                        }
                    };
                    // The keys of the tables the pipeline probes, taken before the feed borrows the
                    // runtime, for the scan to read only the rows that can match.
                    let handed = match &p.source {
                        Source::Scan { columns, .. }
                            if !self.tiers.ablate().off(Ablate::HANDOFF) =>
                        {
                            handed(p, body, columns, &self.rt)
                        }
                        _ => Vec::new(),
                    };
                    if let Some(f) = self.tiers.func(&body.func) {
                        let probes = !body.probes.is_empty();
                        self.tiers.prepare(&self.query.module, f, rows, probes);
                    }
                    let feed = Feed::new(
                        &self.query.module,
                        &self.tiers,
                        p,
                        body,
                        &mut self.rt,
                        under.execution,
                        unordered[at],
                    )?;
                    let feed = feed.sized(rows).forward_to(destination);
                    let feed = match &topped[at] {
                        Some((keys, count)) => feed.topped(keys, *count),
                        None => feed,
                    };
                    let feed = match limited[at] {
                        Some(count) => feed.limited(count),
                        None => feed,
                    };
                    let feed = match (&p.source, &topped[at]) {
                        (Source::Scan { node, .. }, Some(_)) if self.use_logical_cutoffs => {
                            feed.telling(under.host.top_cutoff_for_scan(*node))
                        }
                        _ => feed,
                    };
                    match &p.source {
                        Source::Scan { node, physical, .. } => {
                            let handoffs: Vec<ScanHandoff<'_>> = handed
                                .iter()
                                .enumerate()
                                .map(|(at, (column, ty, keys))| ScanHandoff {
                                    scan_node: *node,
                                    column: *column,
                                    ty,
                                    keys,
                                    secondary: at > 0,
                                })
                                .collect();
                            feed.scan(self.physical.operator(*physical)?, under, &handoffs)?;
                        }
                        Source::Values { rows, columns } => {
                            for part in rows.chunks(brew_vector::VECTOR_SIZE) {
                                if feed.push(&finish::values(part, columns)?)? == Progress::Done {
                                    break;
                                }
                            }
                        }
                        Source::Stage { .. } => {
                            input
                                .unwrap_or_default()
                                .consume(|chunk| Ok(feed.push(chunk)? == Progress::Done))?;
                        }
                    }
                    feed.finish()?
                }
                Stage::Sort { input, keys, .. } => finish::sort(
                    under.execution,
                    &take(&mut outputs, *input)?.chunks,
                    keys,
                    None,
                    0,
                    destination,
                )?,
                Stage::TopN { input, keys, count, offset, .. } => finish::sort(
                    under.execution,
                    &take(&mut outputs, *input)?.chunks,
                    keys,
                    Some(*count),
                    *offset,
                    destination,
                )?,
                Stage::Limit { input, count, offset, .. } => {
                    let input = take(&mut outputs, *input)?;
                    let chunks = finish::limit(input.chunks, *count, *offset, destination)?;
                    let held = if at < last { input.held } else { None };
                    outputs.push(Some(StageOutput::limited(chunks, held)?));
                    continue;
                }
                Stage::Marked { build, semi, columns, .. } => {
                    let Some(Out::Build(b)) = self.query.bodies[*build].as_ref().map(|b| &b.sink)
                    else {
                        return Err(brew_common::Error::internal("marked rows of no build"));
                    };
                    let table = self
                        .rt
                        .join(b.table)
                        .ok_or_else(|| brew_common::Error::internal("a join table is gone"))?;
                    finish::kept(&table.kept(*semi), &b.layout, columns, destination)?
                }
                Stage::Fetch { input, table_ref, row, columns, .. } => {
                    let Kind::Column(ordinal) = row.kind else {
                        return Err(brew_common::Error::internal("a fetch the check let through"));
                    };
                    finish::fetch(
                        take(&mut outputs, *input)?,
                        table_ref,
                        columns,
                        ordinal,
                        under.host,
                        destination,
                    )?
                }
            };
            outputs.push(Some(StageOutput::new(chunks, held)?));
        }
        let columns = self.graph.columns();
        let chunks = outputs.pop().unwrap_or_default().unwrap_or_default().chunks;
        Ok(CompiledResult {
            names: columns.iter().map(|c| c.name.clone()).collect(),
            types: columns.iter().map(|c| c.ty.clone()).collect(),
            chunks,
            switches: self.tiers.switches(),
            report: self.tiers.report(),
        })
    }
}

/// For each join table `p` probes whose key is a column its scan reads as a signed integer, that
/// column, its type and the key the table holds for every build row.
///
/// An inner or semi probe lets no scanned row through whose key no build row holds, and a probe
/// that marks does nothing with one, so the scan may as well not read it. An anti probe is left
/// out, since those are the rows it keeps. The vectorized engine arms the same handoff between a join and
/// the scan under it, see `brew_physical_planner::scan_driver::Handoff`, and with a stored link from the column the scan
/// reads only the rows of the parents the build side holds. One key a probe, the first that is a
/// scanned column, since a row has to match on every key and one is enough to leave it out.
fn handed(
    p: &crate::pipe::Pipeline,
    body: &crate::codegen::Body,
    columns: &[crate::plan::Column],
    rt: &Rt,
) -> Vec<(u32, LogicalType, Vec<i64>)> {
    let mut out = Vec::new();
    for (probe, probing) in p.probes().zip(&body.probes) {
        if probe.kind == crate::plan::JoinType::Anti && !probe.marks {
            continue;
        }
        let Some(table) = rt.join(probing.table) else { continue };
        let found = probe.keys.iter().enumerate().find_map(|(at, key)| {
            let Kind::Column(c) = key.kind else { return None };
            let column = columns.get(c).filter(|column| column.ty == key.ty)?;
            let signed = matches!(
                column.ty,
                LogicalType::TinyInt
                    | LogicalType::SmallInt
                    | LogicalType::Integer
                    | LogicalType::BigInt
            );
            let keys = table.integers(at).filter(|_| signed)?;
            Some((u32::try_from(c).ok()?, column.ty.clone(), keys))
        });
        out.extend(found);
    }
    out
}

/// The stage a top N over the rows of `p` can also cut, with the keys it cuts that stage's rows
/// by, when `p` only passes columns of that stage's rows through, one row out for each row in.
///
/// ClickBench q36 is the case: a projection computes `ClientIP - 1` and the rest over three and a
/// half million groups and a top 10 by count reads it. The rows the top N keeps come from rows
/// that are in the top N of their own chunk of the groups, so the aggregate cuts its chunks before
/// the projection sees them.
fn through(p: &crate::pipe::Pipeline, keys: &[Key]) -> Option<(usize, Vec<Key>)> {
    let stage = passed(p)?;
    let crate::pipe::Sink::Result { exprs, .. } = &p.sink else { return None };
    let keys = keys
        .iter()
        .map(|k| {
            let Kind::Column(at) = k.expr.kind else { return None };
            let expr = exprs.get(at)?;
            matches!(expr.kind, Kind::Column(_)).then(|| Key { expr: expr.clone(), ..k.clone() })
        })
        .collect::<Option<Vec<Key>>>()?;
    Some((stage, keys))
}

/// The stage `p` reads, when `p` makes one row out of each of its rows and nothing else.
fn passed(p: &crate::pipe::Pipeline) -> Option<usize> {
    let Source::Stage { stage, .. } = p.source else { return None };
    (p.ops.is_empty() && matches!(p.sink, crate::pipe::Sink::Result { .. })).then_some(stage)
}

/// The one row of `values` as a chunk of `columns`, when there is a value of the column's type
/// for each of them.
fn summary(values: Vec<Value>, columns: &[crate::plan::Column]) -> Option<Chunk> {
    let fits = values.len() == columns.len()
        && values.iter().zip(columns).all(|(v, c)| v.is_null() || v.logical_type() == c.ty);
    fits.then(|| finish::values(&[values], columns).ok()).flatten()
}

/// The rows of an earlier stage, which only the stage after it reads.
fn take(outputs: &mut [Option<StageOutput>], stage: usize) -> Result<StageOutput> {
    outputs
        .get_mut(stage)
        .and_then(Option::take)
        .ok_or_else(|| brew_common::Error::internal(format!("stage {stage} was read twice")))
}
