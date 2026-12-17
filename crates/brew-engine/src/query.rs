//! Statement execution pipeline: SQL parsing, binding, optimization, caching, and mirroring.

use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};
use std::time::Instant;

use brew_common::metrics::Span;
use brew_common::{Error, LogicalType, Result, Rule, Session};
use brew_logical_planner::Plan;
use brew_logical_planner::bind::{Bound, Parameters};
use brew_parser::statement::{SqlStatement, single_statement};

use crate::query_context::QueryContext;
use crate::result::QueryResult;
use crate::settings::COMPILED_ENGINE;
use crate::state::DatabaseState;

use crate::command::{mentions_pivot, names_prepared, several, writes_in_with};
use crate::database::*;
use crate::execution::{
    Budget, Codegen, Noted, Planning, Rows, Under, asked_for_mirrors, built, columns_read_twice,
    explain_codegen, finish, is_cacheable_summary_aggregate, is_explain, run, run_compiled,
    simple_cacheable,
};
use crate::session::*;

/// How many refusals the log keeps.
pub(crate) const REFUSALS_KEPT: usize = 1000;

#[derive(Debug)]
pub(crate) struct CachedCaskAggregate {
    pub(crate) sql: String,
    pub(crate) catalog_generation: u64,
    pub(crate) settings_revision: u64,
    pub(crate) plan: Arc<Plan>,
}

impl Shared {
    /// `PRAGMA device_card_refresh`: measures the device the database file is on again and keeps
    /// the card in the file, so the next process to open it reads the card rather than measuring.
    ///
    /// Only a database with a file it may write has a device to measure. `16-measurement.md`
    /// section 16.3 says the card never runs on a read only open or in memory, and this is the one
    /// place that runs it on purpose, so it says no there rather than doing nothing. The caller
    /// holds the catalog, which is what `CHECKPOINT` holds to write the file too.
    pub(crate) fn refresh_device_card(&self) -> Result<()> {
        let Some(path) = self.instance.path.as_ref().filter(|_| self.instance.writable) else {
            return Err(Error::invalid_input(
                "PRAGMA device_card_refresh measures the device a database file is on, and this \
                 database has no file it can write",
            ));
        };
        let dir = path.parent().filter(|dir| !dir.as_os_str().is_empty());
        let dir = dir.unwrap_or(Path::new("."));
        brew_io::device::card(dir, Some(brew_io::device::Options::default().iterations))?;
        // A database nothing has been written to yet has no file. Its first commit writes the card
        // down along with everything else.
        if path.exists() {
            crate::persisted_store().keep_device_card(path)?;
        }
        Ok(())
    }
}

impl Shared {
    /// The tier and the switching the compiled engine is set to.
    pub(crate) fn qc_options(&self) -> brew_exec_compiled::Options {
        self.config_snapshot().qc
    }
}

impl Shared {
    /// The memory and the threads this database will lend a query.
    pub(crate) fn budget(&self) -> Budget<'_> {
        let bound = self.bound.as_deref();
        Budget {
            memory: bound.and_then(|b| b.memory.as_ref()).unwrap_or(&self.instance.memory),
            pool: bound.map_or(&self.instance.pool, |b| &b.pool),
        }
    }
}

impl Shared {
    /// Runs one query and returns every row it produced.
    ///
    /// `EXPLAIN` comes through here as well as through [`Shared::execute`], because it answers with
    /// rows and this is the path that reads rows back. It takes the read lock like any other query,
    /// since printing a plan changes nothing. A statement that writes is refused here rather than
    /// run under a read lock.
    pub(crate) fn query(&self, sql: &str, query_context: &QueryContext<'_>) -> Result<QueryResult> {
        query_context.cancel.check()?;
        if let Some(script) = several(sql) {
            return self.run_script(&script, &query_context.cancel, Self::query);
        }
        // These answer through the connection rather than the catalog, and `EXECUTE` answers with
        // whatever the statement it runs does, so they take the path that may write.
        if names_prepared(sql) || writes_in_with(sql) || mentions_pivot(sql) {
            return self.execute(sql, query_context);
        }
        self.in_transaction(sql, || {
            if let Some(answer) = self.cached_simple(sql, query_context)? {
                return Ok(answer);
            }
            if let Some(answer) = self.cached_cask_aggregate(sql, query_context)? {
                return Ok(answer);
            }
            kept(sql, 0, query_context, |noted| self.query_mirrored(sql, query_context, noted))
        })
    }
}

impl Shared {
    /// Reuse a simple Cask aggregate plan while the table and settings are unchanged.
    /// Execution still runs for every call, producing a fresh answer and metrics document.
    pub(crate) fn cached_cask_aggregate(
        &self,
        sql: &str,
        query_context: &QueryContext<'_>,
    ) -> Result<Option<QueryResult>> {
        if self.has_local() {
            return Ok(None);
        }
        let state = self.read();
        let revision = self.revision();
        let cached = self
            .instance
            .cask_aggregate_plan
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .filter(|cached| {
                cached.sql == sql
                    && cached.catalog_generation == state.catalog.generation()
                    && cached.settings_revision == revision
            })
            .map(|cached| Arc::clone(&cached.plan));
        let Some(plan) = cached else { return Ok(None) };
        let seams = self.seams(sql)?;
        let context = self.optimizer(&state)?;
        let session = query_context.session(self.session());
        let under = Under::new(self.budget(), context.facts(), &seams, &session, Rows::ForACaller);
        run(sql, &plan, &state, query_context, under).map(Some)
    }
}

impl Shared {
    /// Runs a planned query on the engine `SET engine` picked, which for `compiled` is the compiled
    /// engine when it takes the plan and the vectorized engine when it hands it back.
    ///
    /// Both ways a query comes in ask here, a caller's `query` and a statement the shell runs
    /// through `execute`, so the setting means the same thing whichever one a query took.
    pub(crate) fn answer(
        &self,
        sql: &str,
        plan: &Plan,
        state: &DatabaseState,
        query_context: &QueryContext<'_>,
        under: Under<'_>,
    ) -> Result<QueryResult> {
        if let Some(explain) =
            plan.node(plan.root()).downcast_ref::<brew_logical_planner::Explain>()
            && explain.codegen
        {
            return explain_codegen(
                plan,
                explain.input,
                state,
                query_context,
                under.session,
                self.qc_options(),
            );
        }
        if is_explain(plan) {
            return run(sql, plan, state, query_context, under);
        }
        query_context.record_reads(
            plan,
            &state.catalog,
            under.session,
            brew_physical_planner::planner::ReadPurpose::Query,
        );
        let walked = brew_exec_vectorized::sibling_reads(plan, &state, under.session);
        self.instance.pages.rereads(&columns_read_twice(plan, &walked));
        if self.config_snapshot().engine != COMPILED_ENGINE {
            return crate::execution::run_recorded(sql, plan, state, query_context, under);
        }

        // A planning error is final. Only a backend refusal can switch execution engines.
        let planning = Span::start();
        let physical = brew_physical_planner::plan_physical(plan, plan.root())?;
        let tables = query_context.table_resolver(state);
        let try_summary = brew_exec_vectorized::is_summary_candidate(&physical, &tables)?;
        let (plan_ns, plan_cpu) = planning.stop();
        let build = || {
            let mut first = built(plan, Some(&physical), &tables, query_context, &under)?;
            first.wall = first.wall.saturating_add(plan_ns);
            first.cpu = first.cpu.saturating_add(plan_cpu);
            Ok::<_, Error>(first)
        };

        // Exact statistics can answer some queries outright. Keep an inconclusive
        // build for fallback so a refusal never prepares a second set of cursors.
        let fallback = if try_summary {
            let first = build()?;
            if !first.reads_tables() {
                return finish(sql, plan, query_context, under, first);
            }
            Some(first)
        } else {
            None
        };
        let compiling = Span::start();
        let driver = brew_exec_vectorized::scan_driver(plan, &tables);
        let compiled = brew_exec_compiled::compile_physical(
            &physical,
            plan,
            Some(&driver),
            &query_context.cancel,
            self.qc_options(),
        );
        let (compile_ns, _) = compiling.stop();
        match compiled {
            Ok(compiled) => {
                drop(fallback);
                let switches = &self.instance.switches;
                let codegen_ns = plan_ns.saturating_add(compile_ns);
                let compiled = Codegen { compiled, codegen_ns, switches };
                run_compiled(sql, &driver, query_context, compiled, under)
            }
            Err(refusal) => {
                self.refused(sql, &refusal);
                let first = match fallback {
                    Some(first) => first,
                    None => build()?,
                };
                finish(sql, plan, query_context, under, first)
            }
        }
    }
}

impl Shared {
    /// Notes a query the compiled engine handed back, before the vectorized engine runs it.
    pub(crate) fn refused(&self, sql: &str, refusal: &brew_exec_compiled::Refusal) {
        let mut log = self.instance.refusals.lock().unwrap_or_else(PoisonError::into_inner);
        if log.len() == REFUSALS_KEPT {
            log.remove(0);
        }
        let sql = sql.split_whitespace().collect::<Vec<_>>().join(" ");
        log.push(format!("{refusal} | {sql}"));
    }
}

impl Shared {
    pub(crate) fn remember_cask_aggregate(
        &self,
        sql: &str,
        stmt: &dyn SqlStatement,
        plan: &Plan,
        state: &DatabaseState,
    ) {
        if !is_cacheable_summary_aggregate(stmt, plan, state)
            || brew_common::notice::raised()
            || self.has_local()
        {
            return;
        }
        *self.instance.cask_aggregate_plan.lock().unwrap_or_else(PoisonError::into_inner) =
            Some(CachedCaskAggregate {
                sql: sql.to_string(),
                catalog_generation: state.catalog.generation(),
                settings_revision: self.revision(),
                plan: Arc::new(plan.clone()),
            });
    }
}

impl Shared {
    /// Runs the plan this connection kept for the query `sql`, or answers `None` when it kept none
    /// that is still good.
    ///
    /// A hit does not parse, bind or optimize. It runs the plan the same way a miss does, so the
    /// rows, the metrics document and the errors at run time are the same.
    pub(crate) fn cached_simple(
        &self,
        sql: &str,
        query_context: &QueryContext<'_>,
    ) -> Result<Option<QueryResult>> {
        // Query overrides may affect the optimizer without changing the SQL session.
        if self.has_query_override() {
            return Ok(None);
        }
        let plan = {
            let simple = self.conn.simple.lock().unwrap_or_else(PoisonError::into_inner);
            let Some(held) = simple.iter().rev().find(|held| held.sql == sql) else {
                return Ok(None);
            };
            Arc::clone(held)
        };
        let state = self.read();
        let session = query_context.session(self.session());
        if plan.catalog_generation != state.catalog.generation()
            || plan.settings_revision != self.revision()
            || plan.plan.function_version() != Some(self.function_view().version())
            || plan.session != session
        {
            return Ok(None);
        }
        let seams = self.seams(sql)?;
        let context = self.optimizer(&state)?;
        let under = Under::new(self.budget(), context.facts(), &seams, &session, Rows::ForACaller);
        let result = self.answer(sql, &plan.plan, &state, query_context, under)?;
        Ok(Some(result.with_origins(plan.plan.origins())))
    }
}

impl Shared {
    /// Keeps the optimized plan of the query `sql` for [`Shared::cached_simple`], when the plan is
    /// one that can run again.
    pub(crate) fn remember_simple(
        &self,
        sql: &str,
        stmt: &dyn SqlStatement,
        plan: &Plan,
        state: &DatabaseState,
        session: &Session,
    ) {
        // A hit does not parse, so a statement with notices of the parse is parsed each time.
        if self.has_query_override()
            || !simple_cacheable(stmt, plan, &state.catalog, session)
            || brew_common::notice::raised()
        {
            return;
        }

        let held = Arc::new(Simple {
            sql: sql.to_string(),
            catalog_generation: state.catalog.generation(),
            settings_revision: self.revision(),
            session: session.clone(),
            plan: Arc::new(plan.clone()),
        });
        let mut simple = self.conn.simple.lock().unwrap_or_else(PoisonError::into_inner);
        simple.retain(|old| old.sql != sql);
        if simple.len() == SIMPLE_PLANS {
            simple.remove(0);
        }
        simple.push(held);
    }
}

impl Shared {
    /// [`Shared::query`]: parses the text and runs it as [`Shared::read_mirrored`] does.
    pub(crate) fn query_mirrored(
        &self,
        sql: &str,
        query_context: &QueryContext<'_>,
        noted: &mut Noted,
    ) -> Result<QueryResult> {
        let session = query_context.session(self.session());
        let (stmts, parse_ns) = timed(|| parse_client_statements(&session, sql))?;
        noted.parse_ns = parse_ns;
        let parameters = plain_parameters_for(&session, &stmts)?;
        if let [stmt] = stmts.as_slice()
            && let Some(insert) = stmt.downcast_ref::<brew_parser::statement::InsertStatement>()
            && insert.ast.insert(insert.insert).explain.is_some()
        {
            return self.execute_statements(&stmts, sql, &parameters, query_context, parse_ns);
        }
        self.read_mirrored(&stmts, sql, &parameters, query_context, parse_ns, true, noted)
    }
}

impl Shared {
    /// Binds and runs a query, or an `EXPLAIN` of one, under the read lock of the catalog, so
    /// queries run beside each other and only a writer waits for one. A caller's `query` comes
    /// here, and so does a statement that is one query.
    ///
    /// With `mirror` set it asks for the Parquet mirrors the statement wants. A statement that
    /// wanted one is bound again once the mirrors are in, and not a third time, so a mirror that
    /// cannot be had costs one extra bind and leaves the statement reading the file.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn read_mirrored(
        &self,
        stmts: &[Box<dyn SqlStatement>],
        sql: &str,
        parameters: &Parameters,
        query_context: &QueryContext<'_>,
        parse_ns: u64,
        mirror: bool,
        noted: &mut Noted,
    ) -> Result<QueryResult> {
        let stmt = single_statement(stmts)?;
        let state = self.read();
        let seams = self.seams(sql)?;
        let context = self.optimizer(&state)?;
        let session = query_context.session(self.session());
        let outlined = mirror && self.config_snapshot().open.parquet_mirror();
        // A prepared statement keeps its plan under the names it resolved and the settings it was
        // bound with, and sets the values of the next execution into it, as `execute_mirrored`
        // does for the statements that write.
        let kept = parameters.kept();
        let at = (state.catalog.naming(brew_catalog::SearchPath::of(&session)), self.revision());
        let (mut bound, bind_ns) = timed(|| {
            if let Some(plan) = kept
                .and_then(|kept| {
                    let resolver: &DatabaseState = &state;
                    kept.take(at, parameters, &state.catalog, Some(&resolver))
                })
                .filter(|p| p.function_version() == Some(self.function_view().version()))
            {
                return Ok(Bound::Query(plan));
            }
            let bind = self.bind_context(&state, &session).with_outlined(outlined);
            let ctx = brew_logical_planner::StatementContext::new(&bind, parameters);
            brew_logical_planner::Binder::bind(&ctx, stmt)
        })?;
        noted.bind_ns = bind_ns;
        if mirror {
            let wanted = self.wanted_mirrors(&bound);
            // An outlined plan that asked for a mirror is bound again whether or not it gets one,
            // because the reads that asked were bound without their bounds.
            if !wanted.is_empty() || (outlined && asked_for_mirrors(&bound)) {
                // The plan goes first. It holds the bounds of the footer it was bound against, which
                // on a file of eighty row groups is two megabytes the rebound plan does not use.
                drop(bound);
                drop(state);
                self.mirror(&wanted);
                return self.read_mirrored(
                    stmts,
                    sql,
                    parameters,
                    query_context,
                    parse_ns,
                    false,
                    noted,
                );
            }
        }
        if let (Some(kept), Bound::Query(plan)) = (kept, &mut bound)
            && !is_explain(plan)
        {
            kept.keep(at, parameters, plan);
        }
        match bound {
            Bound::Query(mut plan) => {
                let (optimize_ns, rewrite_ns) = optimized(&mut plan, &context)?;
                if query_context.is_top_level() && parameters.is_empty() {
                    self.remember_cask_aggregate(sql, stmt, &plan, &state);
                    self.remember_simple(sql, stmt, &plan, &state, &session);
                }
                let budget = self.budget();
                let planning = Planning { parse_ns, bind_ns, rewrite_ns, optimize_ns };
                let mut under =
                    Under::new(budget, context.facts(), &seams, &session, Rows::ForACaller)
                        .after(planning);
                if is_explain(&plan) {
                    under = under.with_optimizer(&context);
                }
                // A plan with parameters in it is left to the vectorized engine, which the compiled one
                // has never been asked to take.
                let result = if let Some(explain) =
                    plan.node(plan.root()).downcast_ref::<brew_logical_planner::Explain>()
                    && explain.codegen
                {
                    explain_codegen(
                        &plan,
                        explain.input,
                        &state,
                        query_context,
                        &session,
                        self.qc_options(),
                    )?
                } else if parameters.is_empty() {
                    self.answer(sql, &plan, &state, query_context, under)?
                } else {
                    run(sql, &plan, &state, query_context, under)?
                };
                Ok(result.with_origins(plan.origins()))
            }
            // `CALL enable_logging()` parses as the query it is short for, so it can arrive here
            // and is run the way the statement path runs it.
            Bound::Call(call) => {
                self.instance.settings.call(&call)?;
                self.instance.settings_revision.fetch_add(1, Ordering::Relaxed);
                Ok(QueryResult::empty())
            }
            _ => Err(Error::not_implemented("a statement that is not a query, on the query path")),
        }
    }
}

impl Shared {
    /// The Parquet files a bound query read directly and would rather have read through a Cask
    /// mirror, less the ones this database already failed to mirror.
    ///
    /// Only a query asks. A load reads the file once into a table of its own, which is the one
    /// thing a mirror would duplicate, and an `EXPLAIN` should not start one.
    pub(crate) fn wanted_mirrors(&self, bound: &Bound) -> Vec<(String, bool)> {
        let Bound::Query(plan) = bound else { return Vec::new() };
        if is_explain(plan) || plan.wanted_mirrors().is_empty() {
            return Vec::new();
        }
        let config = self.config_snapshot().open;
        if !config.parquet_mirror() {
            return Vec::new();
        }
        let declined = self.instance.declined.lock().unwrap_or_else(PoisonError::into_inner);
        plan.wanted_mirrors()
            .iter()
            .filter(|(_, _, rows)| *rows >= config.mirror_rows())
            .map(|(path, binary_as_string, _)| (path.clone(), *binary_as_string))
            .filter(|wanted| !declined.contains(wanted))
            .collect()
    }
}

impl Shared {
    /// Finds or builds a mirror of each file and puts it in the catalog.
    ///
    /// Nothing here fails the statement. A file that cannot be mirrored is read as it always was,
    /// and it is remembered so that the next statement does not try again.
    pub(crate) fn mirror(&self, wanted: &[(String, bool)]) {
        let config = self.config_snapshot().open;
        for (path, binary_as_string) in wanted {
            let added = crate::mirror::ensure(
                path,
                *binary_as_string,
                &self.instance.settings.runtime,
                config,
                self.instance.pages.as_ref(),
                self,
            )
            .and_then(|found| {
                let Some((stamp, reader)) = found else { return Ok(false) };
                self.write().add_mirror(path, *binary_as_string, stamp, reader)?;
                Ok(true)
            });
            if !matches!(added, Ok(true)) {
                self.instance
                    .declined
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .insert((path.clone(), *binary_as_string));
            }
        }
    }
}

impl Shared {
    /// The seam settings a statement runs under, which is the session's with its hints on top.
    ///
    /// What the settings choose goes nowhere yet, because no seam has a second implementation to
    /// choose between until F1 and every one of the twenty seven is unregistered. What they do
    /// today is fail a statement whose hint names a seam nobody has, and feed the seam section of
    /// `EXPLAIN`, which is the half of the behaviour worth having before the other half arrives: a
    /// hint that is quietly ignored is a measurement of the wrong thing.
    pub(crate) fn seams(&self, sql: &str) -> Result<brew_common::seam::Settings> {
        let mut seams = self.config_snapshot().seams.clone();
        for hint in crate::dialects::duckdb().hints(sql)? {
            seams.hint(hint)?;
        }
        Ok(seams)
    }
}

impl Shared {
    pub(crate) fn optimizer(
        &self,
        state: &DatabaseState,
    ) -> Result<brew_logical_planner::optimizer::pass::Context> {
        let mut context = brew_logical_planner::optimizer::pass::Context::without(
            self.config_snapshot().config.text("disabled_optimizers")?,
        )?;
        context.measure(self.estimates(state));
        context.relate(self.relationships(state));
        context.size(self.config_snapshot().sizes);
        context.govern(self.config_snapshot().rules);
        context.unread_queries(self.session().semantics().unread_queries());
        context.skipped_rows(self.session().semantics().skipped_rows());
        Ok(context)
    }
}

impl Shared {
    pub(crate) fn relationships(
        &self,
        state: &DatabaseState,
    ) -> Arc<Vec<brew_logical_planner::optimizer::link::Linked>> {
        if !self.config_snapshot().rules.enabled(Rule::GraphSections) {
            return Arc::default();
        }
        let declared = self.config_snapshot().session.links().to_string();
        // The common case by a long way, and the one worth not taking a lock for: no relationship
        // is declared, either by the setting or by a foreign key, and no file holds a link from an
        // earlier declaration, so there is nothing to look for and nothing to cache.
        if declared.is_empty()
            && state.catalog.tables().all(|table| {
                table.foreign().is_empty()
                    && !state
                        .row_storage_by_oid(table.oid())
                        .and_then(|rs| rs.rows().stored())
                        .is_some_and(|rows| rows.carries_links())
            })
        {
            return Arc::default();
        }
        let generation = state.catalog.generation();
        let mut held = match self.instance.relationships.lock() {
            Ok(held) => held,
            Err(poisoned) => poisoned.into_inner(),
        };
        if held.0 != generation || held.1 != declared {
            let found = Arc::new(Self::related(state, &declared));
            *held = (generation, declared, found);
        }
        Arc::clone(&held.2)
    }
}

impl Shared {
    pub(crate) fn related(
        state: &DatabaseState,
        declared: &str,
    ) -> Vec<brew_logical_planner::optimizer::link::Linked> {
        brew_logical_planner::planner::related(&state.catalog, declared, Some(&state))
    }
}

impl Shared {
    pub(crate) fn facts(
        &self,
        state: &DatabaseState,
    ) -> Arc<brew_logical_planner::optimizer::estimate::Facts> {
        let generation = state.catalog.generation();
        let mut held = match self.instance.facts.lock() {
            Ok(held) => held,
            Err(poisoned) => poisoned.into_inner(),
        };
        if held.generation() != generation {
            *held = Arc::new(Self::measured(state, generation));
        }
        Arc::clone(&held)
    }
}

impl Shared {
    pub(crate) fn estimates(
        &self,
        state: &DatabaseState,
    ) -> Arc<brew_logical_planner::optimizer::estimate::Facts> {
        let held = self.facts(state);
        if self.config_snapshot().rules.enabled(Rule::StatsAll) {
            return held;
        }
        Arc::new(held.without_distincts())
    }
}

impl Shared {
    pub(crate) fn measured(
        state: &DatabaseState,
        generation: u64,
    ) -> brew_logical_planner::optimizer::estimate::Facts {
        let mut facts = brew_logical_planner::optimizer::estimate::Facts::at(generation);
        for table in state.catalog.tables().chain(state.catalog.mirrored_tables()) {
            let name = table.name();
            if let Some(rs) = state.row_storage_by_oid(table.oid()) {
                let rows = u64::try_from(rs.rows().len()).unwrap_or(u64::MAX);
                facts.record(&name.catalog, &name.schema, &name.table, rows);
                let Some(provenance) = rs.rows().distinct_provenance() else { continue };
                for (at, column) in table.columns().iter().enumerate() {
                    let Ok(Some(distinct)) = rs.rows().distinct_values(at) else {
                        continue;
                    };
                    facts.record_distinct(
                        &name.catalog,
                        &name.schema,
                        &name.table,
                        &column.name,
                        distinct,
                        provenance,
                    );
                }
            } else if let Some(storage) = state.table_storage_by_oid(table.oid()) {
                let stats = storage.statistics();
                if let Some(rows) = stats.row_count().and_then(|s| s.value().copied()) {
                    facts.record(&name.catalog, &name.schema, &name.table, rows);
                }
                for column in table.columns() {
                    if let Some(col_stats) = stats.column_statistics(&column.name)
                        && let Some(stat) = col_stats.distinct_count
                        && let Some(&distinct) = stat.value()
                        && let Some(provenance) = stat.provenance()
                    {
                        facts.record_distinct(
                            &name.catalog,
                            &name.schema,
                            &name.table,
                            &column.name,
                            distinct,
                            provenance,
                        );
                    }
                }
            }
        }
        facts
    }
}

impl Shared {
    /// The plan a query runs.
    pub(crate) fn plan(&self, sql: &str) -> Result<String> {
        Ok(self.optimized_plan(sql)?.to_string())
    }

    fn optimized_plan(&self, sql: &str) -> Result<Plan> {
        let state = self.read();
        let context = self.optimizer(&state)?;
        let session = self.session();
        let statements = parse_statements(&session, sql)?;
        let stmt = single_statement(&statements)?;
        let mut plan =
            self.bind_sql_statement(stmt, &state, &Parameters::new(), &session)?.into_query()?;
        brew_logical_planner::optimizer::optimize_with(&mut plan, &context)?;
        Ok(plan)
    }
}

/// Run a statement and make sure it left a row for `brew_statement_metrics()`.
///
/// A statement that ran a plan already did, from the document `run` made. One that did not is kept
/// here with the phases it noted and the wall time of the whole of it, which is `parse_ns` taken
/// before this was called and the rest taken here. A statement that fails is not kept.
pub(crate) fn kept(
    sql: &str,
    parse_ns: u64,
    query_context: &QueryContext<'_>,
    statement: impl FnOnce(&mut Noted) -> Result<QueryResult>,
) -> Result<QueryResult> {
    let before = brew_common::metrics::remembered_here();
    let started = Instant::now();
    let mut noted = Noted { parse_ns, bind_ns: 0 };
    let answer = statement(&mut noted)?;
    if brew_common::metrics::remembered_here() == before {
        let rest = u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        let total_ns = parse_ns.saturating_add(rest);
        brew_common::metrics::remember_unplanned_execution(
            sql,
            noted.parse_ns,
            noted.bind_ns,
            total_ns,
            Some(query_context.query_id),
        );
    }
    Ok(answer)
}

/// Optimize a plan and say how long it took and how much of that was the rewrites, in that order.
pub(crate) fn optimized(
    plan: &mut Plan,
    context: &brew_logical_planner::optimizer::pass::Context,
) -> Result<(u64, u64)> {
    let (rewrite_ns, optimize_ns) =
        timed(|| brew_logical_planner::optimizer::optimize_timed(plan, context))?;
    Ok((optimize_ns, rewrite_ns))
}

/// Collects parameter placeholder names across a parsed statement batch.
pub(crate) fn statement_parameters(stmts: &[Box<dyn SqlStatement>]) -> Vec<String> {
    stmts
        .first()
        .map(|stmt| stmt.parameters().into_iter().map(str::to_string).collect())
        .unwrap_or_default()
}

pub(crate) fn plain_parameters_for(
    session: &Session,
    stmts: &[Box<dyn SqlStatement>],
) -> Result<Parameters> {
    let mut parameters = Parameters::new();
    if session.postgres().is_none()
        && let Some(stmt) = stmts.first()
    {
        let names = stmt.parameters();
        if !names.is_empty() {
            supply_parameters(session, &names, &mut parameters)?;
        }
    }
    Ok(parameters)
}

/// Gives each named parameter with no value the variable `SET VARIABLE` left under its name, and
/// refuses the statement when a parameter is still without one.
pub(crate) fn supply_parameters(
    session: &Session,
    names: &[impl AsRef<str>],
    parameters: &mut Parameters,
) -> Result<()> {
    let mut missing = Vec::new();
    for name in names {
        let name = name.as_ref();
        if parameters.get(name).is_some() {
            continue;
        }
        if name.starts_with(|first: char| !first.is_ascii_digit())
            && let Some(variable) = session.variable(name)
        {
            if variable.value.is_null() && variable.ty != LogicalType::Null {
                parameters.type_null(name, variable.ty.clone());
            }
            parameters.set(name, variable.value.clone());
            continue;
        }
        missing.push(name);
    }
    if missing.is_empty() {
        return Ok(());
    }
    missing.sort_by_key(|name| name.parse::<u64>().ok());
    Err(Error::invalid_input(format!(
        "Values were not provided for the following parameters: {}",
        missing.join(", ")
    )))
}

/// Parse internal SQL with the session's dialect and identifier case, discarding notices.
pub(crate) fn parse_statements(session: &Session, sql: &str) -> Result<Vec<Box<dyn SqlStatement>>> {
    crate::dialects::for_session(session)
        .parse_statements_with_case(
            sql,
            brew_parser::dialect::ParseMode::Strict,
            session.semantics().identifier_case(),
        )
        .map(|batch| batch.statements)
}

/// Parses client-supplied SQL into open [`SqlStatement`] trait objects and raises any dialect
/// notices.
pub(crate) fn parse_client_statements(
    session: &Session,
    sql: &str,
) -> Result<Vec<Box<dyn SqlStatement>>> {
    let batch = crate::dialects::for_session(session).parse_statements_with_case(
        sql,
        brew_parser::dialect::ParseMode::Strict,
        session.semantics().identifier_case(),
    )?;
    batch.notices.into_iter().for_each(brew_common::notice::raise);
    Ok(batch.statements)
}

/// Run something and say how long it took, in wall nanoseconds.
///
/// Here so that the three phases are timed the same way rather than three ways, and so that adding
/// a span around a call that already existed does not also re-indent it. A failure is not timed,
/// because there is no document to put the number in and a partial phase is not a phase.
///
/// The wall clock alone. This used to start a span on both clocks and keep only the wall reading,
/// which was two reads of the thread CPU clock per phase and six per statement, and on Linux every
/// one of those is a system call where the wall clock is a read out of the vDSO. The phases are
/// single threaded, so the CPU reading said nothing the wall one did not.
pub(crate) fn timed<T>(what: impl FnOnce() -> Result<T>) -> Result<(T, u64)> {
    let span = Span::wall();
    let out = what()?;
    Ok((out, span.stop().0))
}

#[cfg(test)]
mod scan_tests {
    use super::*;
    use brew_physical_planner::{TableScan, TableScanSource};

    #[test]
    fn parquet_paths_share_a_bound_scan_and_source_column_ids() -> Result<()> {
        let db = Database::new();
        let path = format!(
            "'{}/../brew-formats/testdata/parquet/mixed.parquet'",
            env!("CARGO_MANIFEST_DIR")
        );
        let id = db.table_functions().id("read_parquet").unwrap();
        for from in [format!("read_parquet({path})"), format!("parquet_scan({path})"), path] {
            let plan = db.shared.optimized_plan(&format!("SELECT s FROM {from} WHERE b > 2"))?;
            let physical = brew_physical_planner::plan_physical(&plan, plan.root())?;
            let scan = physical
                .operators()
                .iter()
                .find_map(|op| op.node.downcast_ref::<TableScan>())
                .expect("file scan");
            let TableScanSource::Bound { storage, request, .. } = &scan.source else {
                panic!("file source must be bound for {from}");
            };
            assert!(storage.file_access().is_some());
            assert_eq!(plan.bound_table_function(scan.index).unwrap().id, Some(id));
            assert_eq!(request.columns, [1, 2]);
            assert_eq!(request.filters.len(), 1);
            assert_eq!(request.filters[0].column, 1);
            assert!(physical.operators().iter().any(|op| op.node.name() == "Filter"));
        }
        Ok(())
    }
}
