//! Dual-backend query execution, result materialization, and metrics instrumentation.

use brew_logical_planner as logical;
use std::cell::RefCell;
use std::sync::PoisonError;
use std::time::Duration;

use brew_catalog::{Catalog, QualifiedName};
use brew_common::metrics::{Document, Report, Span};
use brew_common::{LogicalType, Memory, Result, Session, Value};
use brew_logical_planner::bind::Bound;
use brew_logical_planner::{AggregateExpr, ColumnExpr, NodeRef, Plan};
use brew_parser::ast::{self, Ast};
use brew_parser::statement::{SelectStatement, SqlStatement};
use brew_vector::{Chunk, Vector};

use crate::database::Shared;
use crate::query_context::QueryContext;
use crate::result::QueryResult;
use crate::state::DatabaseState;

pub(crate) use brew_pipeline::Budget;

/// Requested read backend. Only compiled execution needs the database's compiler settings,
/// refusal log and tier counters. Internal vectorized reads never consult the session setting.
pub(crate) enum Backend<'a> {
    Vectorized,
    Compiled(&'a Shared),
}

/// Who the rows a query produced are for, which is what decides whether they are flattened.
///
/// A caller outside the engine reads a value at a time and has never heard of a dictionary vector,
/// so a result going to one has every column copied into flat form first. A table has heard of it,
/// because storage holds the same vector forms execution does, so a result going into one keeps
/// whatever form the scan handed up.
///
/// The difference is not small. `CREATE TABLE t AS SELECT * FROM 'hits.parquet'` over a hundred and
/// five columns does its reading on every thread in the pool, and the string columns of that file
/// are dictionary encoded, so flattening them is a copy per row per column. Measured against duckdb
/// on a nine row group file, keeping the forms is the difference between getting 1.8 times out of
/// thirty two threads and getting 5.4.
///
/// Where the flattening happens matters as much as whether it happens. It is asked for once, before
/// the query runs, and the root sink does it as it queues each chunk, which is the worker thread
/// that produced it. It used to be done by the loop that drains the finished queue instead, and that
/// loop is one thread with every worker already joined: `SELECT` of four columns of six million rows
/// spent 103ms running and then 225ms flattening, and a single string column spent 68ms running and
/// then 2452ms in the drain. Per #1124.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Rows {
    /// Going out of the engine, so every column is flattened on the way.
    ForACaller,
    /// Going into a table, so nothing is copied.
    ForATable,
}

/// What a statement spent before there was a plan to build, in nanoseconds.
///
/// Parsing, binding and optimizing all happen on the statement path, above the function that makes
/// the metrics document, so until this existed those three fields were zero in every document ever
/// written and `total_ns` was the physical build plus the run. Planning was the one cost of a query
/// that nothing could see.
///
/// That is the case milestone E1 asks for a column and an assertion about, and it states it as
/// plainly as it can be stated: a query that plans for four hundred milliseconds and runs for two
/// hundred is a query the optimizer made slower, and without a number nobody finds out, because
/// nobody profiles the planner. An optimizer only ever gets added to, every pass costs something to
/// run, and the pass that pays for itself on a scan of ten million rows does not pay for itself on
/// a point lookup.
///
/// Wall clock and not CPU. All three phases are single threaded, so the two are the same number up
/// to scheduling noise, and the wall clock is the one a caller waited.
#[derive(Clone, Copy, Default, Debug)]
///
/// `rewrite_ns` is the part of `optimize_ns` that went on the rewrites, the passes in front of join
/// ordering, which is where milestone C0 draws the line between the rewrite phase and the optimizer.
/// It is a part and not a fourth number to add, for the reason the document's field of the same
/// name gives.
pub(crate) struct Planning {
    pub(crate) parse_ns: u64,
    pub(crate) bind_ns: u64,
    pub(crate) rewrite_ns: u64,
    pub(crate) optimize_ns: u64,
}

impl Planning {
    /// Everything before the physical build, which is what a budget is asserted against.
    pub(crate) fn total_ns(self) -> u64 {
        self.parse_ns.saturating_add(self.bind_ns).saturating_add(self.optimize_ns)
    }
}

/// Whether the plan's root is a logical `Explain` operator.
pub(crate) fn is_explain(plan: &Plan) -> bool {
    plan.node(plan.root()).is::<logical::Explain>()
}

/// Whether a bound query read any Parquet file that could have gone through a Cask mirror,
/// whatever became of the ask.
pub(crate) fn asked_for_mirrors(bound: &Bound) -> bool {
    matches!(bound, Bound::Query(plan) if !is_explain(plan) && !plan.wanted_mirrors().is_empty())
}

/// The two phases a statement path got through before it knew whether it would run a plan.
///
/// A statement that runs one leaves its phases in the ring through the metrics document. One that
/// does not, `CREATE TABLE`, `SET`, a plain `EXPLAIN`, still parsed and bound, and this is where
/// the statement path writes those two down for [`kept`] to keep.
#[derive(Clone, Copy, Default)]
pub(crate) struct Noted {
    pub(crate) parse_ns: u64,
    pub(crate) bind_ns: u64,
}

/// Planning and execution inputs for one plan within the statement context.
///
/// The same reasoning as [`Budget`], one level out. These travel together because every caller of
/// `run` has to say all of them and none is a property of the plan, and passing them as one keeps
/// the argument list from growing a slot every time something new turns out to be true of a running
/// query rather than of the query itself.
#[derive(Clone)]
pub(crate) struct Under<'a> {
    pub(crate) budget: Budget<'a>,
    pub(crate) facts: &'a brew_logical_planner::optimizer::estimate::Facts,
    pub(crate) seams: &'a brew_common::seam::Settings,
    pub(crate) session: &'a Session,
    pub(crate) going: Rows,
    pub(crate) planning: Planning,
    pub(crate) optimizer: Option<&'a brew_logical_planner::optimizer::pass::Context>,
}

impl<'a> Under<'a> {
    pub(crate) fn new(
        budget: Budget<'a>,
        facts: &'a brew_logical_planner::optimizer::estimate::Facts,
        seams: &'a brew_common::seam::Settings,
        session: &'a Session,
        going: Rows,
    ) -> Self {
        Self {
            budget,
            facts,
            seams,
            session,
            going,
            planning: Planning::default(),
            optimizer: None,
        }
    }

    /// Attaches read-only optimizer pass context for `logical::Explain` operators.
    pub(crate) fn with_optimizer(
        mut self,
        context: &'a brew_logical_planner::optimizer::pass::Context,
    ) -> Self {
        self.optimizer = Some(context);
        self
    }

    /// What the statement path spent getting to this plan.
    ///
    /// Separate from [`Under::new`] and defaulting to zero, because not every path that runs a plan
    /// knows. A prepared statement parsed at `PREPARE` time and an `EXPLAIN ANALYZE` that is handed
    /// a plan somebody else optimized both run a query whose planning happened somewhere this
    /// cannot see, and a zero there says so. The alternative is a number one of those paths made up
    /// out of the part it did measure, which is the kind of thing a budget is later asserted
    /// against and nobody remembers is partly invented.
    pub(crate) fn after(mut self, planning: Planning) -> Self {
        self.planning = planning;
        self
    }
}

/// Direct counts, one average, and the three Q3 aggregates over an unmodified snapshot can use
/// the cache. A filter is accepted only when its written form has no changing calls.
pub(crate) fn is_cacheable_summary_aggregate(
    stmt: &dyn SqlStatement,
    plan: &Plan,
    state: &DatabaseState,
) -> bool {
    let Some(logical::Project { input, exprs, .. }) =
        (plan.node(plan.root())).downcast_ref::<logical::Project>().copied()
    else {
        return false;
    };
    let Some(logical::Aggregate { input, index, groups, aggregates }) =
        (plan.node(input)).downcast_ref::<logical::Aggregate>().copied()
    else {
        return false;
    };
    let projected = plan.expr_list(exprs);
    let aggregates = plan.expr_list(aggregates);
    if projected.is_empty()
        || projected.len() != aggregates.len()
        || !plan.expr_list(groups).is_empty()
        || !projected.iter().enumerate().all(|(position, expr)| {
            matches!(plan.expr_as::<ColumnExpr>(*expr), Some(&ColumnExpr { binding: column })
                if column.table == index && column.column as usize == position)
        })
    {
        return false;
    }
    let filtered = { (plan.node(input)).is::<logical::Filter>() };
    let input = {
        let matched_relation = plan.node(input);

        if let Some(logical::Filter { input, .. }) =
            matched_relation.downcast_ref::<logical::Filter>().copied()
            && simple_literal_filter(stmt)
        {
            input
        } else if matched_relation.is::<logical::Filter>() {
            return false;
        } else {
            input
        }
    };
    let Some(logical::CatalogScan {
        catalog: source_catalog,
        schema,
        table,
        index: source_index,
        columns,
        ..
    }) = (plan.node(input)).catalog_scan().copied()
    else {
        return false;
    };
    let direct_aggregate = |expr, expected, arguments| {
        let Some(&AggregateExpr { name, args, distinct: false, filter: None }) =
            plan.expr_as::<AggregateExpr>(expr)
        else {
            return false;
        };
        if plan.string(name) != expected {
            return false;
        }
        let args = plan.expr_list(args);
        args.len() == arguments
            && args.iter().all(|arg| {
                matches!(
                    plan.expr_as::<ColumnExpr>(*arg),
                    Some(&ColumnExpr { binding: column }) if column.table == source_index
                )
            })
    };
    let supported = match aggregates {
        [aggregate] => {
            (direct_aggregate(*aggregate, "count_star", 0)
                && (filtered || plan.field_list(columns).is_empty()))
                || (!filtered && direct_aggregate(*aggregate, "avg", 1))
        }
        [sum, count, avg] if !filtered => {
            direct_aggregate(*sum, "sum", 1)
                && direct_aggregate(*count, "count_star", 0)
                && direct_aggregate(*avg, "avg", 1)
        }
        _ => false,
    };
    if !supported {
        return false;
    }
    let source =
        QualifiedName::new(plan.string(source_catalog), plan.string(schema), plan.string(table));
    state.row_storage(&source).is_ok_and(|storage| storage.rows().stored().is_some())
}

/// Whether the optimized plan of `ast` gives the same answer when it runs again in a later
/// statement, with the same catalog, settings and session.
///
/// The binder folds some things into constants: `now()` and the other session functions, the bare
/// words such as `current_date`, `current_setting()`, and a string such as `'now'` read as a
/// time. A view can hold any of them and a table function reads what it likes. So a plan is kept
/// when its query names no session word, holds no such string, and reads only stored tables.
/// Queries over multiple tables can also call the built-in aggregates and date extraction below.
/// The Cask summary cache handles single-table aggregate fast paths. Macro calls and PostgreSQL
/// function resolution are checked separately because the same spelling can name a volatile function.
pub(crate) fn simple_cacheable(
    stmt: &dyn SqlStatement,
    plan: &Plan,
    catalog: &Catalog,
    session: &Session,
) -> bool {
    let path = brew_catalog::SearchPath::of(session);
    const MOVING: [&str; 4] = ["now", "today", "tomorrow", "yesterday"];
    let Some(select_stmt) = stmt.downcast_ref::<SelectStatement>() else { return false };
    let ast: &Ast = &select_stmt.ast;
    if !ast.inserts.is_empty() {
        return false;
    }
    let mut tables = 0;
    let stored = ast.sources.iter().all(|source| match *source {
        ast::Source::Table { name, .. } => {
            tables += 1;
            let parts: Vec<&str> = ast.name(name).collect();
            catalog.resolve(path, &parts).is_ok_and(|name| catalog.table(&name).is_ok())
        }
        ast::Source::Function { .. } | ast::Source::Calls { .. } | ast::Source::Pivot { .. } => {
            false
        }
        _ => true,
    });
    if !stored {
        return false;
    }
    let fixed = ast.expr_refs().all(|id| {
        let expr = ast.expression(id);
        if let Some(&ast::FunctionExpr { name, .. }) = expr.downcast_ref::<ast::FunctionExpr>() {
            if tables < 2 {
                return false;
            }
            let parts: Vec<&str> = ast.name(name).collect();
            let builtin = match parts.as_slice() {
                [name] => Some(*name),
                [schema, name] if schema.eq_ignore_ascii_case("pg_catalog") => Some(*name),
                _ => None,
            };
            return session.postgres().is_none()
                && builtin.is_some_and(|name| {
                    ["sum", "count", "count_star", "min", "max", "avg", "date_part", "extract"]
                        .iter()
                        .any(|allowed| name.eq_ignore_ascii_case(allowed))
                })
                && catalog.resolve_macro(path, &parts, None).is_none();
        }
        if expr.is::<ast::WindowExpr>()
            || expr.is::<ast::ParameterExpr>()
            || expr.is::<ast::LambdaExpr>()
            || expr.is::<ast::DefaultExpr>()
        {
            return false;
        }
        if let Some(&ast::ColumnExpr { name }) = expr.downcast_ref::<ast::ColumnExpr>() {
            return name.len != 1
                || !ast.name(name).any(brew_logical_planner::bind::is_session_word);
        }
        if let Some(&ast::LiteralExpr { kind: ast::LiteralKind::String, text }) =
            expr.downcast_ref::<ast::LiteralExpr>()
        {
            let text = ast.string(text).trim();
            return !MOVING.iter().any(|word| word.eq_ignore_ascii_case(text));
        }
        true
    });
    fixed
        && (0..plan.node_count()).all(|at| {
            let at = NodeRef::try_from(at).unwrap_or(NodeRef::MAX);
            !{
                let matched_relation = plan.node(at);

                (matched_relation.function_scan().is_some()) || {
                    matched_relation.is::<logical::LateralFunction>()
                }
            }
        })
}

/// The filtered count case is intentionally narrower than all deterministic predicates. Checking
/// the written expression keeps a binder-folded `now()` or `random()` out of a reused plan.
pub(crate) fn simple_literal_filter(stmt: &dyn SqlStatement) -> bool {
    let Some(select_stmt) = stmt.downcast_ref::<SelectStatement>() else { return false };
    let ast = &select_stmt.ast;
    let query = ast.query(select_stmt.query);
    if !query.ctes.is_empty()
        || !query.order_by.is_empty()
        || query.order_by_all
        || query.limit != brew_parser::NONE
        || query.offset != brew_parser::NONE
    {
        return false;
    }
    let ast::QueryBody::Select(reference) = query.body else { return false };
    let select = ast.select(reference);
    if select.distinct != ast::Distinct::No
        || !select.group_by.is_empty()
        || select.group_by_all
        || select.filter == brew_parser::NONE
        || select.having != brew_parser::NONE
        || select.qualify != brew_parser::NONE
    {
        return false;
    }
    let [source] = ast.source_list(select.from) else { return false };
    if !matches!(ast.source(*source), ast::Source::Table { .. }) {
        return false;
    }
    let Some(&ast::BinaryExpr { op: ast::BinaryOp::NotEq, left, right }) =
        ast.expr_as::<ast::BinaryExpr>(select.filter)
    else {
        return false;
    };
    ast.is_expr::<ast::ColumnExpr>(left)
        && matches!(
            ast.expr_as::<ast::LiteralExpr>(right),
            Some(&ast::LiteralExpr { kind: ast::LiteralKind::Number, .. })
        )
}

pub(crate) fn run(
    sql: &str,
    plan: &Plan,
    state: &DatabaseState,
    query_context: &QueryContext<'_>,
    under: Under<'_>,
) -> Result<QueryResult> {
    query_context.record_reads(
        plan,
        &state.catalog,
        under.session,
        brew_physical_planner::planner::ReadPurpose::Query,
    );
    run_recorded(sql, plan, state, query_context, under, Backend::Vectorized)
}

/// Assemble the selected backend after recording the read. Only an explicit refusal during
/// compilation can select a different backend. A planning or execution error is final.
pub(crate) fn run_recorded(
    sql: &str,
    plan: &Plan,
    state: &DatabaseState,
    query_context: &QueryContext<'_>,
    under: Under<'_>,
    backend: Backend<'_>,
) -> Result<QueryResult> {
    let Under { budget, seams, session, planning, .. } = under;
    let execution = query_context.execution(budget, session);
    let tables = query_context.table_resolver(state);
    let mut metrics = query_context.document(sql);
    let report = Report::new();
    let build = |physical: Option<&brew_physical_planner::PhysicalPlan>, metrics: &mut Document| {
        // With concurrent statements this database-wide peak includes their reservations.
        budget.memory.forget_peak();
        brew_exec_vectorized::BuildContext::new(&tables, execution, seams, &report)
            .with_explain(under.optimizer.map(|context| brew_exec_vectorized::ExplainMetadata {
                context,
                parse_ns: planning.parse_ns,
                bind_ns: planning.bind_ns,
                rewrite_ns: planning.rewrite_ns,
                optimize_ns: planning.optimize_ns,
            }))
            .prepare(plan, physical, metrics)
    };

    let query = if let Backend::Compiled(shared) = backend {
        let planning = Span::start();
        let physical = brew_physical_planner::plan_physical(plan, plan.root())?;
        let try_summary = brew_exec_vectorized::is_summary_candidate(&physical, &tables)?;
        let (plan_ns, plan_cpu) = planning.stop();
        metrics.timing.physical_ns = plan_ns;
        metrics.resource.build_cpu_ns = plan_cpu;

        // Keep an inconclusive build for refusal so fallback never prepares another
        // set of cursors. A statistics-only answer needs no compilation.
        let prepared = try_summary.then(|| build(Some(&physical), &mut metrics)).transpose()?;
        if prepared.as_ref().is_none_or(|query| query.reads_tables()) {
            let compiling = Span::start();
            let host = brew_exec_vectorized::scan_driver(plan, &tables);
            let compiled = brew_exec_compiled::compile_physical(
                &physical,
                plan,
                Some(&host),
                execution.cancel,
                shared.qc_options(),
            );
            let (compile_ns, _) = compiling.stop();
            match compiled {
                Ok(compiled) => {
                    drop(prepared);
                    budget.memory.forget_peak();
                    metrics.timing.physical_ns = plan_ns.saturating_add(compile_ns);
                    metrics.resource.build_cpu_ns = 0;
                    let input = brew_exec_compiled::Under { execution, seams, host: &host };
                    let result = compiled.execute(input, &mut metrics, |switches| {
                        shared.record_switches(switches);
                    })?;
                    return Ok(under.measured(QueryResult::from_batches(result), metrics));
                }
                Err(refusal) => shared.refused(sql, &refusal),
            }
        }
        match prepared {
            Some(query) => query,
            None => build(Some(&physical), &mut metrics)?,
        }
    } else {
        build(None, &mut metrics)?
    };

    let mut sink = (under.going == Rows::ForACaller
        && should_stream(plan, under.facts, query.reads_tables(), session, query_context))
    .then(|| query_context.output())
    .flatten();
    let streamed = sink.is_some();
    let mut keep = |prefix: brew_pipeline::MaterializedResult| {
        let result = QueryResult::from_batches(prefix)
            .in_session(session.clone())
            .with_origins(plan.origins());
        BEFORE_ERROR.with(|kept| *kept.borrow_mut() = Some(result));
    };
    use brew_exec_vectorized::ResultTarget;
    let target = match (under.going, sink.as_deref_mut()) {
        (Rows::ForATable, _) => ResultTarget::Table,
        (Rows::ForACaller, Some(sink)) => {
            ResultTarget::Stream { sink, origins: plan.origins(), bound: STREAM_BOUND }
        }
        (Rows::ForACaller, None) => ResultTarget::Caller {
            before_error: if session.postgres().is_some() { Some(&mut keep) } else { None },
        },
    };
    let result = QueryResult::from_batches(query.execute(execution, target, &mut metrics)?)
        .streaming(streamed);
    drop(sink);
    if is_explain(plan) {
        return Ok(result.in_session(session.clone()));
    }
    report.fill(&mut metrics);
    brew_logical_planner::explain::record_estimates(plan, under.facts, &mut metrics);
    Ok(under.measured(result, metrics))
}

impl Shared {
    pub(crate) fn record_switches(&self, switches: brew_exec_compiled::Switches) {
        let mut total = self.instance.switches.lock().unwrap_or_else(PoisonError::into_inner);
        *total += switches;
    }
}

impl Under<'_> {
    /// Publish a successful execution once. Rewrite and code generation are already
    /// included in optimization and physical preparation respectively.
    fn measured(&self, result: QueryResult, mut metrics: Document) -> QueryResult {
        metrics.settings.memory_limit = self.budget.memory.limit();
        metrics.settings.threads = u32::try_from(self.budget.pool.threads()).unwrap_or(u32::MAX);
        metrics.resource.peak_bytes = self.budget.memory.peak();
        let timing = &mut metrics.timing;
        timing.parse_ns = self.planning.parse_ns;
        timing.bind_ns = self.planning.bind_ns;
        timing.optimize_ns = self.planning.optimize_ns;
        timing.rewrite_ns = self.planning.rewrite_ns;
        timing.total_ns = self
            .planning
            .total_ns()
            .saturating_add(timing.physical_ns)
            .saturating_add(timing.execute_ns);
        brew_common::metrics::remember(&metrics);
        result.in_session(self.session.clone()).measured(metrics)
    }
}

/// The columns two scans in `plan` both read, as the table and the column, whose parts a read holds
/// for the other scan inside one statement. See [`brew_storage::persisted::PersistedPageCache::rereads`].
///
/// A scan in `walked` is one the vectorized engine answers by walking to each row's siblings, which
/// reads the columns listed there rather than the ones the scan lists. A table read twice is not a
/// column read twice: q21 reads `lineitem` three times and its order key once, since the walks take
/// the order key from the link, and holding every part of it the first scan read decoded each one
/// whole for a second read that never came.
pub(crate) fn columns_read_twice<'p>(
    plan: &'p Plan,
    walked: &'p [(u32, Vec<String>)],
) -> Vec<(&'p str, &'p str)> {
    fn tables<'p>(
        plan: &'p Plan,
        walked: &'p [(u32, Vec<String>)],
        node: NodeRef,
        found: &mut Vec<(&'p str, &'p str, &'p str, &'p str)>,
    ) {
        if let Some(logical::CatalogScan { catalog, schema, table, index, columns, .. }) =
            (plan.node(node)).catalog_scan().copied()
        {
            let at = (plan.string(catalog), plan.string(schema), plan.string(table));
            match walked.iter().find(|(walk, _)| *walk == index) {
                Some((_, read)) => {
                    found.extend(read.iter().map(|column| (at.0, at.1, at.2, column.as_str())));
                }
                None => found.extend(
                    plan.field_list(columns)
                        .iter()
                        .map(|field| (at.0, at.1, at.2, field.name.as_str())),
                ),
            }
        }
        for child in plan.node(node).inputs() {
            tables(plan, walked, child, found);
        }
    }
    let mut found = Vec::new();
    tables(plan, walked, plan.root(), &mut found);
    found.sort_unstable();
    let mut twice: Vec<(&str, &str)> = found
        .windows(2)
        .filter(|pair| pair[0] == pair[1])
        .map(|pair| (pair[0].2, pair[0].3))
        .collect();
    twice.dedup();
    twice
}

thread_local! {
    /// The rows that the last query of a PostgreSQL session on this thread made before it failed.
    /// See [`crate::Connection::rows_before_error`].
    static BEFORE_ERROR: RefCell<Option<QueryResult>> = const { RefCell::new(None) };
}

/// Take the ordered prefix the last failed PostgreSQL query left on this thread.
pub(crate) fn rows_before_error() -> Option<QueryResult> {
    BEFORE_ERROR.with(|kept| kept.borrow_mut().take())
}

/// How many rows of a streamed query wait for the caller before a worker waits too. The caller
/// takes them when half are ready, so the next rows are ready when it is done with the last ones,
/// and the rows in memory are a few chunks and not the result.
pub(crate) const STREAM_BOUND: usize = 16 << 10;

/// The estimated rows of a result under which a query of a PostgreSQL session runs as it always
/// does and is not streamed, because a thread to run the query costs more than holding the rows.
pub(crate) const STREAM_FROM: u64 = 50_000;

/// Whether a PostgreSQL caller should receive rows as the statement produces them.
fn should_stream(
    plan: &Plan,
    facts: &brew_logical_planner::optimizer::estimate::Facts,
    reads_tables: bool,
    session: &Session,
    query_context: &QueryContext<'_>,
) -> bool {
    !is_explain(plan)
        && session.postgres().is_some()
        && reads_tables
        && query_context.waits()
        && brew_logical_planner::optimizer::estimate::rows(plan, plan.root(), facts)
            .is_none_or(|rows| rows >= STREAM_FROM)
}

/// Plans `plan` through `brew-physical-planner` and compiles it with `brew-exec-compiled`.
///
/// # Errors
/// Returns [`brew_exec_compiled::Refusal`] when physical planning or compiled lowering/codegen
/// declines the query.
pub fn compile_plan(
    plan: &Plan,
    driver: Option<&dyn brew_physical_planner::ScanDriver>,
    cancel: &brew_common::Cancel,
    options: brew_exec_compiled::Options,
) -> std::result::Result<brew_exec_compiled::Compiled, brew_exec_compiled::Refusal> {
    let physical = brew_physical_planner::plan_physical(plan, plan.root()).map_err(|err| {
        brew_exec_compiled::Refusal::new(plan.node(plan.root()).keyword(), err.message().to_owned())
    })?;
    brew_exec_compiled::compile_physical(&physical, plan, driver, cancel, options)
}

/// Compiles `input` through the compiled backend for `EXPLAIN (CODEGEN)` and returns the single
/// `("codegen", text)` row directly without detouring through the vectorized pipeline executor.
pub(crate) fn explain_codegen(
    plan: &Plan,
    input: NodeRef,
    state: &DatabaseState,
    query_context: &QueryContext<'_>,
    session: &Session,
    qc_options: brew_exec_compiled::Options,
) -> Result<QueryResult> {
    let mut inner = plan.clone();
    inner.set_root(input);
    let tables = query_context.table_resolver(state);
    let driver = brew_exec_vectorized::scan_driver(&inner, &tables);
    let text = match compile_plan(&inner, Some(&driver), &query_context.cancel, qc_options) {
        Ok(compiled) => compiled.explain(),
        Err(refusal) => format!("refused: {refusal}"),
    };
    explanation("codegen", text, session)
}

pub(crate) fn explanation(key: &str, text: String, session: &Session) -> Result<QueryResult> {
    let key_vec = Vector::from_values(LogicalType::Varchar, &[Value::Varchar(key.to_owned())])?;
    let val_vec = Vector::from_values(LogicalType::Varchar, &[Value::Varchar(text)])?;
    let chunk = Chunk::new(vec![key_vec, val_vec])?;
    Ok(QueryResult::new(
        vec!["explain_key".to_owned(), "explain_value".to_owned()],
        vec![LogicalType::Varchar, LogicalType::Varchar],
        vec![chunk],
        Memory::unlimited().reservation(),
    )
    .in_session(session.clone()))
}

/// A duration in the nanoseconds the metrics count.
pub(crate) fn nanos(took: Duration) -> u64 {
    u64::try_from(took.as_nanos()).unwrap_or(u64::MAX)
}
