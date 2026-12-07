//! Transitional execution implementation; see README.md for removal owners.

use brew_logical_planner as logical;
use std::cell::RefCell;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant};

use brew_logical_planner::bind::Bound;
use brew_catalog::{Catalog, QualifiedName};
use brew_common::{DeclaredType, LogicalType, Memory, Origin, Result, Session, Value};
use brew_common::metrics::{Report, Span};
use brew_parser::ast::{self, Ast};
use brew_parser::statement::{SelectStatement, SqlStatement};
use brew_logical_planner::{AggregateExpr, ColumnExpr, NodeRef, Plan};
use brew_vector::{Chunk, Vector};

use crate::result::QueryResult;

/// Nanoseconds since `since`, as the profile counts them.
pub(crate) fn elapsed_ns(since: Instant) -> u64 {
    u64::try_from(since.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

pub(crate) use brew_pipeline::Budget;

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

/// Whether a bound query read any Parquet file that could have gone through a native mirror,
/// whatever became of the ask.
pub(crate) fn asked_for_mirrors(bound: &Bound) -> bool {
    matches!(bound, Bound::Query(plan) if !plan.wanted_mirrors().is_empty())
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

/// Everything a query runs under that is not the plan, the catalog or the cancel flag.
///
/// The same reasoning as [`Budget`], one level out. These travel together because every caller of
/// `run` has to say all of them and none is a property of the plan, and passing them as one keeps
/// the argument list from growing a slot every time something new turns out to be true of a running
/// query rather than of the query itself.
#[derive(Clone, Copy)]
pub(crate) struct Under<'a> {
    pub(crate) budget: Budget<'a>,
    pub(crate) facts: &'a brew_logical_planner::optimizer::estimate::Facts,
    pub(crate) seams: &'a brew_common::seam::Settings,
    pub(crate) session: &'a Session,
    pub(crate) going: Rows,
    pub(crate) planning: Planning,
    pub(crate) track_reads: bool,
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
            track_reads: true,
        }
    }

    pub(crate) fn without_reads(mut self) -> Self {
        self.track_reads = false;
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

/// Direct counts, one average, and the three Q3 aggregates over an immutable native table can use
/// the cache. A filter is accepted only when its written form has no changing calls.
pub(crate) fn is_native_summary_aggregate(
    stmt: &dyn SqlStatement,
    plan: &Plan,
    catalog: &Catalog,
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
    let Some(logical::Get {
        catalog: source_catalog,
        schema,
        table,
        index: source_index,
        columns,
        ..
    }) = (plan.node(input)).downcast_ref::<logical::Get>().copied()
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
    catalog.table(&source).is_ok_and(|table| table.rows().is_native())
}

/// Whether the optimized plan of `ast` gives the same answer when it runs again in a later
/// statement, with the same catalog, settings and session.
///
/// The binder folds some things into constants: `now()` and the other session functions, the bare
/// words such as `current_date`, `current_setting()`, and a string such as `'now'` read as a
/// time. A view can hold any of them and a table function reads what it likes. So a plan is kept
/// when its query names no session word, holds no such string, and reads only stored tables.
/// Queries over multiple tables can also call the built-in aggregates and date extraction below.
/// The native summary cache handles single-table aggregate fast paths. Macro calls and PostgreSQL
/// function resolution are checked separately because the same spelling can name a volatile function.
pub(crate) fn simple_cacheable(
    stmt: &dyn SqlStatement,
    plan: &Plan,
    catalog: &Catalog,
    session: &Session,
) -> bool {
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
            catalog.resolve(&parts).is_ok_and(|name| catalog.table(&name).is_ok())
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
                && catalog.resolve_macro(&parts, None).is_none();
        }
        if expr.is::<ast::WindowExpr>()
            || expr.is::<ast::ParameterExpr>()
            || expr.is::<ast::LambdaExpr>()
            || expr.is::<ast::DefaultExpr>()
        {
            return false;
        }
        if let Some(&ast::ColumnExpr { name }) = expr.downcast_ref::<ast::ColumnExpr>() {
            return name.len != 1 || !ast.name(name).any(brew_logical_planner::bind::is_session_word);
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

                (matched_relation.is::<logical::TableFunction>()) || {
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
    catalog: &Catalog,
    cancel: &crate::query::Query<'_>,
    under: Under<'_>,
) -> Result<QueryResult> {
    let first = built(plan, catalog, cancel, under)?;
    finish(sql, plan, cancel, under, first)
}

/// A query the vectorized engine built and has not run yet, with the report its operators write to and
/// the wall and CPU time the build took.
pub(crate) struct Built<'a> {
    pub(crate) query: brew_exec_vectorized::Query<'a>,
    pub(crate) report: Report,
    pub(crate) wall: u64,
    pub(crate) cpu: u64,
}

/// Builds `plan` on the vectorized engine under `under`'s budget and settings.
pub(crate) fn built<'a>(
    plan: &'a Plan,
    catalog: &'a Catalog,
    cancel: &crate::query::Query<'_>,
    under: Under<'_>,
) -> Result<Built<'a>> {
    let Under { budget: Budget { memory, .. }, seams, session, .. } = under;
    if under.track_reads {
        cancel.note(plan, catalog);
    }
    // The budget is shared by the database and its high-water mark survives a query. Reset it to
    // what is live now before measuring this execution, otherwise a metrics document either says
    // zero forever (when nobody copies the mark) or inherits the largest earlier query. A caller
    // with concurrent statements cannot attribute the shared budget to one query; this field is a
    // database-level peak in that case. The CLI benchmark path has one statement in flight.
    memory.forget_peak();
    let report = Report::new();
    let building = Span::start();
    let query = brew_exec_vectorized::build_execution(
        plan,
        catalog,
        cancel.execution(under.budget, session),
        seams,
        &report,
    )?;
    let (wall, cpu) = building.stop();
    Ok(Built { query, report, wall, cpu })
}

/// Whether an aggregate in the plan reads a stored table directly, which is the shape the first
/// engine can answer out of the table's statistics.
pub(crate) fn aggregates_a_table(plan: &Plan, node: NodeRef) -> bool {
    if let Some(logical::Aggregate { input, .. }) =
        (plan.node(node)).downcast_ref::<logical::Aggregate>().copied()
        && { (plan.node(input)).is::<logical::Get>() }
    {
        return true;
    }
    plan.node(node).inputs().any(|child| aggregates_a_table(plan, child))
}

/// The columns two scans in `plan` both read, as the table and the column, whose parts a read holds
/// for the other scan inside one statement. See [`brew_storage_native::PagePool::rereads`].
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
        if let Some(logical::Get { catalog, schema, table, index, columns, .. }) =
            (plan.node(node)).downcast_ref::<logical::Get>().copied()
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

/// Takes the rows that [`keep_before_error`] kept on this thread.
pub(crate) fn rows_before_error() -> Option<QueryResult> {
    BEFORE_ERROR.with(|kept| kept.borrow_mut().take())
}

/// Keeps the rows that a failed query queued before its error, because PostgreSQL sends the rows
/// it made before the error, with the columns before them even when there are no rows.
pub(crate) fn keep_before_error(
    query: &brew_exec_vectorized::Query<'_>,
    names: Vec<String>,
    types: Vec<LogicalType>,
    origins: &[Option<Origin>],
    memory: &Memory,
    session: &Session,
) {
    if query.failed().is_err() {
        return;
    }
    let mut held = memory.reservation();
    let mut chunks = Vec::new();
    while let Ok(Some(chunk)) = query.next_chunk() {
        if chunk.is_empty() {
            continue;
        }
        let Ok(chunk) = chunk.into_flat() else { break };
        if held.grow(u64::try_from(chunk.footprint()).unwrap_or(u64::MAX)).is_err() {
            break;
        }
        chunks.push(chunk);
    }
    // With no rows the result still has its columns, which PostgreSQL describes before the error.
    let result = QueryResult::new(names, types, chunks, held).in_session(session.clone());
    let result = result.with_origins(origins);
    BEFORE_ERROR.with(|kept| *kept.borrow_mut() = Some(result));
}

/// Runs a query the vectorized engine built, and fills in the metrics document `run` returns.
pub(crate) fn finish(
    sql: &str,
    plan: &Plan,
    cancel: &crate::query::Query<'_>,
    under: Under<'_>,
    built: Built<'_>,
) -> Result<QueryResult> {
    let Under {
        budget: Budget { memory, pool, .. },
        facts,
        seams: _,
        session,
        going,
        planning,
        ..
    } = under;
    let Built { query, report, wall: built_wall, cpu: built_cpu } = built;
    if going == Rows::ForACaller {
        query.for_a_caller();
    }
    let names = query.schema().names();
    let types = query.schema().types();
    let mut held = memory.reservation();
    let mut chunks = Vec::new();
    // Every pipeline the query runs is timed against its own driver inside `run`, so what is left
    // for this span to say is how long the whole of the execution took, which is what `execute_ns`
    // is. The loop after it is the one that turns the queued chunks into a result set, and it is
    // inside the span because a caller waiting for rows is waiting for that too.
    let driving = Span::start();
    let sink = match going == Rows::ForACaller && streams(plan, facts, &query, session, cancel) {
        true => cancel.output(),
        false => None,
    };
    let streamed = sink.is_some();
    if let Some(mut sink) = sink {
        sink.start(&names, &types, plan.origins())?;
        query.stream(cancel, pool, STREAM_BOUND, &mut |chunk| {
            if chunk.is_empty() {
                return Ok(());
            }
            // flatten: the rows go out of the engine to the caller, as in the loop below.
            sink.rows(chunk.into_flat()?)
        })?;
    } else if let Err(error) = query.run(cancel, pool) {
        if going == Rows::ForACaller && session.postgres().is_some() {
            keep_before_error(&query, names, types, plan.origins(), memory, session);
        }
        return Err(error);
    }
    while let Some(chunk) = query.next_chunk()? {
        if chunk.is_empty() {
            continue;
        }
        let chunk = match going {
            // flatten: this is the top of the query and the chunk is about to become a result set
            // that somebody outside the engine reads. A caller holding a `Result` gets a value at a
            // time, so a dictionary or a constant here would be a form every one of them has to
            // understand to read a row. The decode stops at this line and nothing below it sees a
            // flat column. The other arm is a chunk going into a table, where there is nobody
            // outside the engine to protect: storage holds the same forms execution does.
            //
            // The chunk is flat already, because `for_a_caller` above asked the root to flatten as
            // it queued and that happened on the worker that produced it. This line is what makes
            // that an optimisation rather than a promise kept in two places: a chunk that arrives
            // flat is moved through and a chunk that somehow does not is flattened here, the way
            // every chunk used to be. It used to be the whole cost of a large result, because this
            // loop is the one part of a parallel query that runs on a single thread, so the copy
            // made here was a copy the rest of the pool sat idle through.
            Rows::ForACaller => chunk.into_flat()?,
            Rows::ForATable => chunk,
        };
        held.grow(u64::try_from(chunk.footprint()).unwrap_or(u64::MAX))?;
        chunks.push(chunk);
    }
    let (ran_wall, ran_cpu) = driving.stop();
    let mut metrics = cancel.document(sql);
    metrics.settings.memory_limit = memory.limit();
    metrics.settings.threads = u32::try_from(pool.threads()).unwrap_or(u32::MAX);
    metrics.timing.parse_ns = planning.parse_ns;
    metrics.timing.bind_ns = planning.bind_ns;
    metrics.timing.optimize_ns = planning.optimize_ns;
    metrics.timing.rewrite_ns = planning.rewrite_ns;
    metrics.timing.physical_ns = built_wall;
    metrics.timing.execute_ns = ran_wall;
    metrics.timing.result_ns = query.flattened_ns();
    // Every phase and not the two this function timed itself. A total that left the planner out was
    // the reason planning time could grow without anything going up, and the harness reads this
    // field as the cost of the statement.
    metrics.timing.total_ns =
        planning.total_ns().saturating_add(built_wall).saturating_add(ran_wall);
    // The span above reads this thread's CPU clock, which is the only clock that says which thread
    // did the work and therefore the one clock that cannot see the workers. The query counted what
    // they burned as they finished, so it goes on here rather than going missing.
    let ran_cpu = ran_cpu.saturating_add(query.worker_cpu_ns());
    metrics.resource.cpu_ns = built_cpu.saturating_add(ran_cpu);
    metrics.resource.build_cpu_ns = built_cpu;
    metrics.resource.peak_bytes = memory.peak();
    report.fill(&mut metrics);
    brew_logical_planner::optimizer::explain::record_estimates(plan, facts, &mut metrics);
    brew_common::metrics::remember(&metrics);
    let result = QueryResult::new(names, types, chunks, held).in_session(session.clone());
    Ok(result.measured(metrics).streaming(streamed))
}

/// How many rows of a streamed query wait for the caller before a worker waits too. The caller
/// takes them when half are ready, so the next rows are ready when it is done with the last ones,
/// and the rows in memory are a few chunks and not the result.
pub(crate) const STREAM_BOUND: usize = 16 << 10;

/// The estimated rows of a result under which a query of a PostgreSQL session runs as it always
/// does and is not streamed, because a thread to run the query costs more than holding the rows.
pub(crate) const STREAM_FROM: u64 = 50_000;

/// Whether the rows of `query` go to a sink that a PostgreSQL server set for the statement `sql`
/// while the query runs. See [`crate::stream`].
pub(crate) fn streams(
    plan: &Plan,
    facts: &brew_logical_planner::optimizer::estimate::Facts,
    query: &brew_exec_vectorized::Query<'_>,
    session: &Session,
    cancel: &crate::query::Query<'_>,
) -> bool {
    session.postgres().is_some()
        && query.reads_tables()
        && cancel.waits()
        && brew_logical_planner::optimizer::estimate::rows(plan, plan.root(), facts)
            .is_none_or(|rows| rows >= STREAM_FROM)
}

/// Runs a plan the compiled engine took, with the same budget and the same timing fields `run`
/// fills, so a benchmark reads either engine the same way.
pub(crate) fn run_compiled(
    sql: &str,
    plan: &Plan,
    catalog: &Catalog,
    cancel: &crate::query::Query<'_>,
    compiled: Codegen<'_>,
    under: Under<'_>,
) -> Result<QueryResult> {
    let Codegen { compiled, codegen_ns, switches } = compiled;
    let Under { budget: Budget { memory, pool }, seams, session, planning, .. } = under;
    if under.track_reads {
        cancel.note(plan, catalog);
    }
    memory.forget_peak();
    let driving = Span::start();
    let qc = brew_exec_compiled::Under {
        catalog,
        execution: cancel.execution(under.budget, session),
        seams,
        host: super::compiled_host::compiled_host(),
    };
    let answer = compiled.run(plan, qc)?;
    // Each pipeline compiled its function as it started, so that time is in the run's.
    let report = answer.report.clone();
    let backend = nanos(report.compile);
    let (ran_wall, ran_cpu) = driving.stop();
    let (codegen_ns, ran_wall) =
        (codegen_ns.saturating_add(backend), ran_wall.saturating_sub(backend));
    {
        let mut total = switches.lock().unwrap_or_else(PoisonError::into_inner);
        total.result += answer.switches.result;
        total.aggregate += answer.switches.aggregate;
        total.build += answer.switches.build;
    }
    let mut held = memory.reservation();
    let mut chunks = Vec::with_capacity(answer.chunks.len());
    for chunk in answer.chunks {
        let chunk = chunk.into_flat()?;
        held.grow(u64::try_from(chunk.footprint()).unwrap_or(u64::MAX))?;
        chunks.push(chunk);
    }
    let mut metrics = cancel.document(sql);
    metrics.settings.memory_limit = memory.limit();
    metrics.settings.threads = u32::try_from(pool.threads()).unwrap_or(u32::MAX);
    metrics.timing.parse_ns = planning.parse_ns;
    metrics.timing.bind_ns = planning.bind_ns;
    metrics.timing.optimize_ns = planning.optimize_ns;
    metrics.timing.rewrite_ns = planning.rewrite_ns;
    // The compiled engine builds no operator tree: generating and compiling its code is its
    // physical phase, so the time goes in both fields and `total_ns` counts it once.
    metrics.timing.physical_ns = codegen_ns;
    metrics.timing.codegen_ns = codegen_ns;
    metrics.timing.lower_ns = nanos(report.plan);
    metrics.timing.qir_ns = nanos(report.generate);
    metrics.timing.backend_ns = nanos(report.compile);
    metrics.codegen = brew_common::metrics::Codegen {
        tier: Some(report.tier.to_owned()),
        functions: count(report.functions),
        native: count(report.native),
        qir_insts: count(report.insts),
        code_bytes: count(report.bytes),
    };
    metrics.timing.execute_ns = ran_wall;
    metrics.timing.total_ns =
        planning.total_ns().saturating_add(codegen_ns).saturating_add(ran_wall);
    metrics.resource.cpu_ns = ran_cpu;
    metrics.resource.peak_bytes = memory.peak();
    brew_common::metrics::remember(&metrics);
    Ok(QueryResult::new(answer.names, answer.types, chunks, held)
        .in_session(session.clone())
        .measured(metrics))
}

/// The plan `EXPLAIN` prints, run first if `ANALYZE` was asked for.
///
/// `ANALYZE` runs the query and throws the rows away. That is the whole difference between the two,
/// and it is deliberately the only difference: the plan that is printed is the plan that was built
/// and drained, so a number on a line came from the operator on that line rather than from an
/// operator something else would have built.
///
/// The rows are dropped rather than returned because the result set of `EXPLAIN ANALYZE` is the
/// plan. DuckDB does the same and calls the row `analyzed_plan`, and a client that gets a query's
/// rows back from an `EXPLAIN` has no way to tell which it asked for.
#[allow(clippy::too_many_arguments)]
pub(crate) fn explaining(
    plan: &Plan,
    catalog: &Catalog,
    cancel: &crate::query::Query<'_>,
    budget: Budget<'_>,
    context: &brew_logical_planner::optimizer::pass::Context,
    seams: brew_logical_planner::optimizer::explain::Seams<'_>,
    session: &Session,
    asked: Asked,
    sql: &str,
    planning: Planning,
) -> Result<QueryResult> {
    if let Some(options) = asked.postgres {
        let internal = cancel.internal();
        let run = Run { catalog, cancel: &internal, budget, seams: seams.settings(), session, sql };
        return explained_postgres(plan, context, &options, run, planning);
    }
    let facts = context.facts();
    let statistics = asked.statistics();
    if !asked.analyze {
        let mut text = brew_logical_planner::optimizer::explain::explain_with(plan, context, seams, statistics);
        text.push('\n');
        text.push_str(&brew_exec_vectorized::physical_explain(plan, catalog)?);
        return explained("logical_plan", &text);
    }
    // `EXPLAIN ANALYZE` is the one place a person reads these numbers with their own eyes rather
    // than through the harness, so the planning that produced the plan being printed has to reach
    // the document. It is the planning of the inner query and not of the `EXPLAIN`: the bind above
    // is what turned the statement into this plan and the optimize above is what ran on it.
    // Somebody is about to read a CPU number per operator with their own eyes, so this run is the
    // one that pays for them. The shim only reads the thread clock when the statement asked, and
    // asking is this setting, so the run is given a session that has it on. The copy goes away with
    // the rows, which means a connection that never turned profiling on does not find it turned on
    // after an `EXPLAIN ANALYZE`. The word is the same one `PRAGMA enable_profiling` writes.
    let mut profiled = session.clone();
    profiled.set("enable_profiling", "query_tree");
    let under =
        Under::new(budget, facts, seams.settings(), &profiled, Rows::ForACaller).after(planning);
    let result = run(sql, plan, catalog, &cancel.internal(), under)?;
    let measured = result.metrics().expect("a query that ran reports what it did");
    let text = brew_logical_planner::optimizer::explain::analyzed(plan, context, seams, measured, statistics);
    explained("analyzed_plan", &text)
}

/// What running the query of an `EXPLAIN ANALYZE` needs.
pub(crate) struct Run<'a> {
    pub(crate) catalog: &'a Catalog,
    pub(crate) cancel: &'a crate::query::Query<'a>,
    pub(crate) budget: Budget<'a>,
    pub(crate) seams: &'a brew_common::seam::Settings,
    pub(crate) session: &'a Session,
    pub(crate) sql: &'a str,
}

/// A PostgreSQL `EXPLAIN`, in the format its options ask for (document 08 section 8.13).
///
/// The result is the one column `QUERY PLAN`. The text and YAML formats are one row a line, which
/// is what `ExplainQuery` sends, and JSON and XML are one row of the type `json` or `xml`.
pub(crate) fn explained_postgres(
    plan: &Plan,
    context: &brew_logical_planner::optimizer::pass::Context,
    options: &brew_logical_planner::explain::Options,
    run: Run<'_>,
    planning: Planning,
) -> Result<QueryResult> {
    use brew_logical_planner::explain::Format;
    let measured = if options.analyze {
        let mut profiled = run.session.clone();
        profiled.set("enable_profiling", "query_tree");
        let under = Under::new(run.budget, context.facts(), run.seams, &profiled, Rows::ForACaller)
            .after(planning);
        let started = Instant::now();
        let result = self::run(run.sql, plan, run.catalog, run.cancel, under)?;
        Some((result, nanos(started.elapsed())))
    } else {
        None
    };
    let columns = |catalog: &str, schema: &str, table: &str| {
        let name = QualifiedName::new(catalog, schema, table);
        let table = run.catalog.table(&name).ok()?;
        Some(table.columns().iter().map(|field| field.ty.clone()).collect())
    };
    let zone = brew_pgtypes::FixedZone::utc();
    let settings = brew_pgtypes::OutputSettings {
        date_format: brew_pgtypes::DateFormat::ISO_MDY,
        interval_style: brew_pgtypes::IntervalStyle::Postgres,
        extra_float_digits: 1,
        bytea_output: brew_pgtypes::ByteaOutput::Hex,
        time_zone: &zone,
    };
    let analyzed = measured.as_ref().map(|(result, execution_ns)| brew_logical_planner::optimizer::pgexplain::Run {
        document: result.metrics().expect("a query that ran reports what it did"),
        execution_ns: *execution_ns,
        output_bytes: sent_bytes(result),
    });
    let text = brew_logical_planner::optimizer::pgexplain::Explain {
        plan,
        facts: context.facts(),
        options,
        settings: &settings,
        table: &columns,
        planning_ns: planning.parse_ns
            + planning.bind_ns
            + planning.rewrite_ns
            + planning.optimize_ns,
        run: analyzed,
    }
    .render();
    let (ty, declared, values) = match options.format {
        Format::Json => (LogicalType::Json, None, vec![Value::Varchar(text)]),
        Format::Xml => (
            LogicalType::Varchar,
            Some(DeclaredType { oid: brew_pgtypes::oid::XML, typmod: -1 }),
            vec![Value::Varchar(text)],
        ),
        Format::Text | Format::Yaml => (
            LogicalType::Varchar,
            None,
            text.lines().map(|line| Value::Varchar(line.to_owned())).collect(),
        ),
    };
    let vector = Vector::from_values(ty.clone(), &values)?;
    let result = QueryResult::new(
        vec!["QUERY PLAN".to_owned()],
        vec![ty],
        vec![Chunk::new(vec![vector])?],
        Memory::unlimited().reservation(),
    );
    Ok(match declared {
        Some(declared) => result.with_origins(&[Some(Origin::column(0, 0, Some(declared)))]),
        None => result,
    })
}

/// The bytes of the data rows of a result as the wire protocol sends them in text, which is what
/// `SERIALIZE` counts: two bytes for the count of columns, and four for the length of each value
/// and the text of it.
pub(crate) fn sent_bytes(result: &QueryResult) -> u64 {
    let mut bytes = 0;
    // row at a time: EXPLAIN SERIALIZE counts the text protocol's fields and rendered values.
    for row in 0..result.len() {
        bytes += 2;
        for column in 0..result.width() {
            bytes += 4;
            if !result.value_at(row, column).is_null() {
                bytes += count(result.text_at(row, column).len());
            }
        }
    }
    bytes
}

/// A duration in the nanoseconds the metrics count.
pub(crate) fn nanos(took: Duration) -> u64 {
    u64::try_from(took.as_nanos()).unwrap_or(u64::MAX)
}

/// A size as the metrics count it.
pub(crate) fn count(n: usize) -> u64 {
    u64::try_from(n).unwrap_or(u64::MAX)
}

/// A query the compiled engine took, with how long taking it took and where its tier switches are
/// counted.
pub(crate) struct Codegen<'a> {
    /// The query.
    pub(crate) compiled: brew_exec_compiled::Compiled,
    /// The wall time `brew_exec_compiled::compile_with` took, which is planning and generation. The tier's
    /// compile happens as each pipeline starts and is added once the run says how long it took.
    pub(crate) codegen_ns: u64,
    /// The database's count of tier switches, which the run adds to.
    pub(crate) switches: &'a Mutex<brew_exec_compiled::Switches>,
}

/// What the compiled engine makes of a plan, for `EXPLAIN (CODEGEN)`: its stages, the QIR of
/// every pipeline and what the tier did with it and how long that took, or the refusal it would
/// log.
///
/// A refusal is an answer here and not an error, because the question was what the compiled engine
/// does with the query and refusing it is what it does.
pub(crate) fn explained_codegen(
    plan: &Plan,
    catalog: &Catalog,
    cancel: &crate::query::Query<'_>,
    options: brew_exec_compiled::Options,
) -> Result<QueryResult> {
    match brew_exec_compiled::compile_over(
        plan,
        Some(catalog),
        Some(super::compiled_host::compiled_host()),
        cancel,
        options,
    ) {
        Ok(compiled) => explained("codegen", &compiled.explain()),
        Err(refusal) => explained("codegen", &format!("refused: {refusal}")),
    }
}

/// The two flags an `EXPLAIN` can carry, which are the whole of what the options change.
///
/// One argument rather than two, because they arrive together, they are both booleans, and a pair
/// of bare booleans in a row at a call site is a pair somebody eventually swaps.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Asked {
    /// Run the query as well, and print what happened next to what was expected.
    pub(crate) analyze: bool,
    /// Print what the planner knew: the use and the class behind every number in the plan.
    pub(crate) statistics: bool,
    /// The options of a PostgreSQL `EXPLAIN`, which prints the plan in PostgreSQL's format.
    pub(crate) postgres: Option<brew_logical_planner::explain::Options>,
}

impl Asked {
    /// The statistics flag, in the words the printer takes it in.
    pub(crate) fn statistics(self) -> brew_logical_planner::optimizer::explain::Statistics {
        if self.statistics {
            brew_logical_planner::optimizer::explain::Statistics::Asked
        } else {
            brew_logical_planner::optimizer::explain::Statistics::NotAsked
        }
    }
}

/// One row of two strings, which is the result set `EXPLAIN` hands back.
///
/// The column names and the shape are DuckDB's, `explain_key` and `explain_value`, because a
/// client reading a result set has to cope with whatever comes out and there is no reason to make
/// it cope with something new. The text in the second column is ours, since
/// `docs/specs/12-duckdb-compat.md` section 12.5 excludes explain output from the guarantee.
///
/// One row rather than one per operator. DuckDB puts its whole tree in a single value and every
/// shell prints it as a block, and splitting it into rows would mean a shell's column width
/// deciding where a plan wraps.
pub(crate) fn explained(key: &str, text: &str) -> Result<QueryResult> {
    let key = Vector::from_values(LogicalType::Varchar, &[Value::Varchar(key.to_owned())])?;
    let value = Vector::from_values(LogicalType::Varchar, &[Value::Varchar(text.to_owned())])?;
    Ok(QueryResult::new(
        vec!["explain_key".to_owned(), "explain_value".to_owned()],
        vec![LogicalType::Varchar, LogicalType::Varchar],
        vec![Chunk::new(vec![key, value])?],
        Memory::unlimited().reservation(),
    ))
}
