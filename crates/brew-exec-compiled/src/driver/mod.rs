//! The compiled engine's driver, per `docs/specs/compiler/05-pipelines-and-state.md` and
//! `docs/specs/compiler/19-crate-layout.md`.
//!
//! [`compile`] takes an optimized plan down to a [`Compiled`] query: the physical plan, the
//! stages, the generated module and the runtime its handles live in. It refuses anything some
//! layer below does not know yet, and the caller runs the vectorized engine instead. [`Compiled::run`]
//! then runs the stages in order and returns the answer as chunks.
//!
//! A pipeline over a base table reads it through the vectorized engine. The plan is cloned with the
//! `Get` node as its root, built by `brew_exec_vectorized` into a query whose root is a sink of ours, and
//! every chunk the scan produces is handed to the compiled body as one morsel. When a filter sits
//! right above the `Get`, the scan is built from it with `brew_exec_vectorized::build_pruned_into`, which
//! uses the filter only to skip the parts the zone maps rule out, so the body sees fewer chunks,
//! runs the filter itself, and none of the zone maps live in this crate. An aggregate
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

use brew_logical_planner as logical;
mod feed;
mod finish;
pub mod host;
mod merge;
mod tier;

use std::time::Instant;

use brew_catalog::{Catalog, QualifiedName};
use brew_common::bounds::Bound;
use brew_common::{Cancel, LogicalType, Result, Value};
use brew_logical_planner::{NodeRef, Plan};
use brew_physical_planner::PhysicalPlan;
use brew_pipeline::Progress;
use crate::codegen::{Known, Out, Query};
use crate::pipe::{Graph, Source, Stage};
pub use crate::plan::Refusal;
use crate::plan::{Key, Kind};
pub use crate::rt::Ablate;
use crate::rt::Rt;
use brew_vector::Chunk;

use crate::driver::feed::Feed;
pub use crate::driver::host::{CompiledHost, ScanHandoff, TopCutoff};
use crate::driver::tier::Tiers;
pub use crate::driver::tier::{Options, Report, Switch, Switches, Tier, moved_up};

/// A query the compiled engine has agreed to run.
#[derive(Debug)]
pub struct Compiled {
    graph: Graph,
    query: Query,
    tiers: Tiers,
    rt: Rt,
}

/// What a query produced: the column names and types and the rows.
#[derive(Debug)]
pub struct Answer {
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

/// Compiles an optimized plan, or says why the compiled engine will not run it.
///
/// # Errors
///
/// A refusal from the physical plan, the generator or the driver itself. None of them is an error
/// in the query: the caller runs the vectorized engine instead and logs the refusal.
pub fn compile(plan: &Plan, cancel: &Cancel) -> std::result::Result<Compiled, Refusal> {
    compile_with(plan, cancel, Options::default())
}

/// [`compile`], on the tier `options` asks for.
///
/// # Errors
///
/// As for [`compile`]. A function the tier does not lower is not a refusal: it runs on `interp`,
/// and [`Compiled::report`] says so.
pub fn compile_with(
    plan: &Plan,
    cancel: &Cancel,
    options: Options,
) -> std::result::Result<Compiled, Refusal> {
    compile_over(plan, None, None, cancel, options)
}

/// [`compile_with`], with the statistics `catalog` keeps about the tables the plan scans, which
/// let the version of a body for a morsel with no NULL leave out the overflow checks the ranges of
/// its columns rule out.
///
/// # Errors
///
/// As for [`compile`].
pub fn compile_over(
    plan: &Plan,
    catalog: Option<&Catalog>,
    host: Option<&dyn CompiledHost>,
    cancel: &Cancel,
    options: Options,
) -> std::result::Result<Compiled, Refusal> {
    let started = Instant::now();
    if options.walks
        && let Some(catalog) = catalog
        && let Some(host) = host
        && host.walks_siblings(plan, catalog)
    {
        return Err(Refusal::new(
            "Siblings",
            "the vectorized engine walks a semi or anti join to each row's siblings through a link, \
             which compiled code does not do yet",
        ));
    }
    let rel = crate::plan::lower(plan)?;
    finish_compile(plan, rel, catalog, cancel, options, started)
}

/// Compiles a pre-planned [`PhysicalPlan`] directly without re-running logical-to-physical
/// planning, or says why the compiled engine declines it.
///
/// # Errors
///
/// A refusal from physical operator translation, code generation, or the driver itself.
pub fn compile_physical(
    plan: &Plan,
    physical: &PhysicalPlan,
    catalog: Option<&Catalog>,
    host: Option<&dyn CompiledHost>,
    cancel: &Cancel,
    options: Options,
) -> std::result::Result<Compiled, Refusal> {
    let started = Instant::now();
    if options.walks
        && let Some(catalog) = catalog
        && let Some(host) = host
        && host.walks_siblings(plan, catalog)
    {
        return Err(Refusal::new(
            "Siblings",
            "the vectorized engine walks a semi or anti join to each row's siblings through a link, \
             which compiled code does not do yet",
        ));
    }
    let rel = crate::plan::lower_physical(plan, physical)?;
    finish_compile(plan, rel, catalog, cancel, options, started)
}

fn finish_compile(
    plan: &Plan,
    rel: crate::plan::Rel,
    catalog: Option<&Catalog>,
    cancel: &Cancel,
    options: Options,
    started: Instant,
) -> std::result::Result<Compiled, Refusal> {
    let graph = crate::pipe::split(&rel);
    check(&graph)?;
    let known = catalog.map(|catalog| known(&graph, plan, catalog, options)).unwrap_or_default();
    let planned = started.elapsed();
    let mut rt = Rt::new(cancel.clone());
    rt.set_ablate(options.ablate);
    let query = crate::codegen::generate_with(&graph, &mut rt, &known)?;
    let generated = started.elapsed().saturating_sub(planned);
    let tiers = Tiers::new(&query.module, options);
    tiers.generated_in(planned, generated);
    Ok(Compiled { graph, query, tiers, rt })
}

/// For each stage, what the statistics say about each column it scans, in the form
/// [`crate::codegen::generate_with`] takes.
fn known(graph: &Graph, plan: &Plan, catalog: &Catalog, options: Options) -> Vec<Vec<Known>> {
    let stored = |stage: &Stage| -> Option<Vec<Known>> {
        let Stage::Pipeline(p) = stage else { return None };
        let Source::Scan { node, columns, .. } = &p.source else { return None };
        let logical::Get { catalog: c, schema, table, .. } =
            (plan.node(*node)).downcast_ref::<logical::Get>().copied()?;
        let name = QualifiedName::new(plan.string(c), plan.string(schema), plan.string(table));
        let table = catalog.table(&name).ok()?;
        // Only a group key column is indexed by its values, so only those are asked for them.
        let keys: &[crate::plan::Expr] = match &p.sink {
            crate::pipe::Sink::Aggregate { groups, .. } => groups,
            _ => &[],
        };
        let key = |at: usize| keys.iter().any(|e| matches!(e.kind, Kind::Column(c) if c == at));
        let dense = !options.ablate.off(Ablate::DENSE);
        let coded = !options.ablate.off(Ablate::CODED);
        let column = |(at, c): (usize, &crate::plan::Column)| Known {
            bits: bits(table, &c.name, &c.ty).filter(|_| !options.ablate.off(Ablate::RANGES)),
            values: (dense && key(at)).then(|| values(table, &c.name, &c.ty)).flatten(),
            coded: coded && mostly_coded(table, &c.name, &c.ty),
        };
        Some(columns.iter().enumerate().map(column).collect())
    };
    graph.stages.iter().map(|stage| stored(stage).unwrap_or_default()).collect()
}

/// Whether most rows of the column `name` of `table` are numbers coded into a dictionary, which
/// the body is then made to read through the codes as it reads text.
fn mostly_coded(table: &brew_catalog::Table, name: &str, ty: &LogicalType) -> bool {
    if *ty == LogicalType::Varchar {
        return false;
    }
    let Some(column) = table.column_index(name) else { return false };
    matches!(table.rows().dictionary_rows(column), Ok(Some((coded, rows))) if coded > 0 && coded * 2 >= rows)
}

/// The fewest `k` for which every value of the integer or decimal column `name` of `table` is at
/// least `-2^k` and under `2^k`, as the unscaled integer of a decimal, when its zone maps know.
fn bits(table: &brew_catalog::Table, name: &str, ty: &LogicalType) -> Option<u32> {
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
    let (low, high) = table.rows().exact_extremes(table.column_index(name)?).ok()??;
    let (low, high) = (unscaled(low)?, unscaled(high)?);
    (0..127).find(|&k| low >= -(1i128 << k) && high < 1i128 << k)
}

/// Every value of the text column `name` of `table`, when the statistics hold all of them and
/// there are few enough for a grouping on the column to index an array by them.
fn values(table: &brew_catalog::Table, name: &str, ty: &LogicalType) -> Option<Vec<Vec<u8>>> {
    if *ty != LogicalType::Varchar {
        return None;
    }
    let all = table.rows().exact_frequencies(table.column_index(name)?).ok()??;
    let mut values = Vec::with_capacity(all.len());
    for (value, _) in all {
        match value {
            Value::Varchar(text) => values.push(text.into_bytes()),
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
                    return Err(Refusal::new("TableFetch", "a row ordinal that is not a column"));
                }
            }
        }
    }
    Ok(())
}

/// What a run needs from the database: the catalog the scans read, the execution context,
/// seam settings, and the host bridge for base scans and metadata fast-paths.
#[derive(Clone, Copy)]
pub struct Under<'a> {
    /// The catalog.
    pub catalog: &'a Catalog,
    /// The common statement identity, token, semantic inputs and resource borrow.
    pub execution: brew_pipeline::Execution<'a>,
    /// The seam settings.
    pub seams: &'a brew_common::seam::Settings,
    /// Host bridge for running base scans and reading storage summaries.
    pub host: &'a dyn CompiledHost,
}

impl std::fmt::Debug for Under<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Under")
            .field("catalog", &self.catalog)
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
    /// and [`Answer::report`] has the rest.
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
    pub fn run(mut self, plan: &Plan, under: Under<'_>) -> Result<Answer> {
        let mut outputs: Vec<Option<Vec<Chunk>>> = Vec::with_capacity(self.graph.stages.len());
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
            let chunks = match stage {
                Stage::Pipeline(p) => {
                    let body = self.query.bodies[at]
                        .as_ref()
                        .ok_or_else(|| brew_common::Error::internal("a pipeline with no body"))?;
                    // An aggregate with no groups the table's statistics answer, as they do for the
                    // vectorized engine, reads no rows.
                    if !self.tiers.rows()
                        && let Source::Scan { node, .. } = &p.source
                        && let Some(aggregate) = summed(plan, *node)
                        && let Some(values) = under.host.summarized(plan, under.catalog, aggregate)?
                        && let Some(chunk) = summary(values, stage.columns())
                    {
                        outputs.push(Some(vec![chunk]));
                        continue;
                    }
                    // An earlier stage's rows are taken before the pipeline starts, because how
                    // many there are is what decides its tier.
                    let input = match &p.source {
                        Source::Stage { stage, .. } => Some(take(&mut outputs, *stage)?),
                        Source::Scan { .. } | Source::Values { .. } => None,
                    };
                    let rows = match &p.source {
                        Source::Scan { node, .. } => scanned(plan, *node, under.catalog),
                        Source::Values { rows, .. } => Some(rows.len()),
                        Source::Stage { .. } => {
                            input.as_ref().map(|chunks| chunks.iter().map(Chunk::len).sum())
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
                        under.execution.cancel,
                        unordered[at],
                    )?;
                    let feed = feed.sized(rows);
                    let feed = match &topped[at] {
                        Some((keys, count)) => feed.topped(keys, *count),
                        None => feed,
                    };
                    let feed = match limited[at] {
                        Some(count) => feed.limited(count),
                        None => feed,
                    };
                    let feed = match (&p.source, &topped[at]) {
                        (Source::Scan { node, .. }, Some(_)) => {
                            let cut = topping(plan, filtered(plan, *node).unwrap_or(*node))
                                .and_then(|top| under.host.top_cutoff(plan, top));
                            feed.telling(cut)
                        }
                        _ => feed,
                    };
                    match &p.source {
                        Source::Scan { node, .. } => {
                            let mut scan = plan.clone();
                            let filter = filtered(plan, *node);
                            scan.set_root(filter.unwrap_or(*node));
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
                            feed.scan(&scan, filter.is_some(), under, &handoffs)?;
                        }
                        Source::Values { rows, columns } => {
                            feed.push(&finish::values(rows, columns)?)?;
                        }
                        Source::Stage { .. } => {
                            for chunk in input.unwrap_or_default() {
                                if feed.push(&chunk)? == Progress::Done {
                                    break;
                                }
                            }
                        }
                    }
                    feed.finish()?
                }
                Stage::Sort { input, keys, .. } => {
                    finish::sort(take(&mut outputs, *input)?, keys, None, 0)?
                }
                Stage::TopN { input, keys, count, offset, .. } => {
                    finish::sort(take(&mut outputs, *input)?, keys, Some(*count), *offset)?
                }
                Stage::Limit { input, count, offset, .. } => {
                    finish::limit(take(&mut outputs, *input)?, *count, *offset)?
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
                    finish::kept(&table.kept(*semi), &b.layout, columns)?
                }
                Stage::Fetch { input, node, row, .. } => {
                    let Kind::Column(ordinal) = row.kind else {
                        return Err(brew_common::Error::internal("a fetch the check let through"));
                    };
                    finish::fetch(take(&mut outputs, *input)?, plan, *node, ordinal, under.catalog)?
                }
            };
            outputs.push(Some(chunks));
        }
        let columns = self.graph.columns();
        let chunks = outputs.pop().unwrap_or_default().unwrap_or_default();
        Ok(Answer {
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
/// the scan under it, see `brew_exec_vectorized::Handoff`, and with a stored link from the column the scan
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

/// How many rows the table a scan reads has, when the scan reads a table and not a function.
fn scanned(plan: &Plan, node: NodeRef, catalog: &Catalog) -> Option<usize> {
    let logical::Get { catalog: c, schema, table, .. } =
        (plan.node(node)).downcast_ref::<logical::Get>().copied()?;
    let name = QualifiedName::new(plan.string(c), plan.string(schema), plan.string(table));
    catalog.table(&name).ok().map(|t| t.rows().len())
}

/// The filter right above the `Get` at `node`, if there is one, which the scan is built from so
/// that the vectorized engine skips the parts its zone maps rule out. The filter prunes and does
/// nothing else: every row of the parts left comes to the body, which runs the filter itself.
fn filtered(plan: &Plan, node: NodeRef) -> Option<NodeRef> {
    parent(plan, plan.root(), node).filter(|&p| (plan.node(p)).is::<logical::Filter>())
}

/// The top N right above the scan or filter at `node`, with nothing but filters and projections
/// between them.
fn topping(plan: &Plan, node: NodeRef) -> Option<NodeRef> {
    let mut at = node;
    loop {
        let up = parent(plan, plan.root(), at)?;
        {
            let matched_relation = plan.node(up);

            if (matched_relation.is::<logical::Filter>())
                || (matched_relation.is::<logical::Project>())
            {
                at = up
            } else if matched_relation.is::<logical::TopN>() {
                return Some(up);
            } else {
                return None;
            }
        }
    }
}

/// The aggregate right above the scan at `node`, with nothing but filters and projections between
/// them.
fn summed(plan: &Plan, node: NodeRef) -> Option<NodeRef> {
    let mut at = node;
    loop {
        let up = parent(plan, plan.root(), at)?;
        {
            let matched_relation = plan.node(up);

            if (matched_relation.is::<logical::Filter>())
                || (matched_relation.is::<logical::Project>())
            {
                at = up
            } else if matched_relation.is::<logical::Aggregate>() {
                return Some(up);
            } else {
                return None;
            }
        }
    }
}

/// The one row of `values` as a chunk of `columns`, when there is a value of the column's type
/// for each of them.
fn summary(values: Vec<Value>, columns: &[crate::plan::Column]) -> Option<Chunk> {
    let fits = values.len() == columns.len()
        && values.iter().zip(columns).all(|(v, c)| v.is_null() || v.logical_type() == c.ty);
    fits.then(|| finish::values(&[values], columns).ok()).flatten()
}

/// The node under `from` whose input is `child`.
fn parent(plan: &Plan, from: NodeRef, child: NodeRef) -> Option<NodeRef> {
    let mut stack = vec![from];
    while let Some(n) = stack.pop() {
        for c in plan.node(n).inputs() {
            if c == child {
                return Some(n);
            }
            stack.push(c);
        }
    }
    None
}

/// The rows of an earlier stage, which only the stage after it reads.
fn take(outputs: &mut [Option<Vec<Chunk>>], stage: usize) -> Result<Vec<Chunk>> {
    outputs
        .get_mut(stage)
        .and_then(Option::take)
        .ok_or_else(|| brew_common::Error::internal(format!("stage {stage} was read twice")))
}
