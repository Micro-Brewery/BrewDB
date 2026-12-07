//! Transitional query implementation; see README.md for removal owners.

use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};
use std::time::Instant;

use brew_logical_planner::bind::{Bound, Parameters};
use brew_catalog::Catalog;
use brew_common::stat::Provenance;
use brew_common::{Error, LogicalType, Result, Rule, Session};
use brew_common::metrics::Span;
use brew_parser::statement::SqlStatement;
use brew_logical_planner::Plan;

use crate::result::QueryResult;
use crate::settings::COMPILED_ENGINE;

use crate::adapters::*;
use crate::database::*;
use crate::session::*;

/// How many refusals the log keeps.
pub(crate) const REFUSALS_KEPT: usize = 1000;

#[derive(Debug)]
pub(crate) struct CachedNativeAggregate {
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
        let Some(path) = self.inner.path.as_ref().filter(|_| self.inner.writable) else {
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
            brew_storage_native::Writer::keep_device_card(path)?;
        }
        Ok(())
    }
}

impl Shared {
    /// The tier and the switching the compiled engine is set to.
    pub(crate) fn qc_options(&self) -> brew_exec_compiled::Options {
        brew_exec_compiled::Options {
            tier: self.inner.settings.tier(),
            switch: self.inner.settings.switch(),
            morsel: self.inner.settings.morsel(),
            ablate: self.inner.settings.ablate(),
            walks: self.inner.settings.rules().enabled(Rule::GraphReduction),
            ..brew_exec_compiled::Options::default()
        }
    }
}

impl Shared {
    /// The memory and the threads this database will lend a query.
    pub(crate) fn budget(&self) -> Budget<'_> {
        Budget { memory: &self.inner.memory, pool: &self.inner.pool }
    }
}

impl Shared {
    /// Runs one query and returns every row it produced.
    ///
    /// `EXPLAIN` comes through here as well as through [`Shared::execute`], because it answers with
    /// rows and this is the path that reads rows back. It takes the read lock like any other query,
    /// since printing a plan changes nothing. A statement that writes is refused here rather than
    /// run under a read lock.
    pub(crate) fn query(&self, sql: &str, cancel: &crate::query::Query<'_>) -> Result<QueryResult> {
        cancel.check()?;
        if let Some(script) = several(sql) {
            return self.run_script(&script, cancel, Self::query);
        }
        // These answer through the connection rather than the catalog, and `EXECUTE` answers with
        // whatever the statement it runs does, so they take the path that may write.
        if names_prepared(sql) || writes_in_with(sql) || mentions_pivot(sql) {
            return self.execute(sql, cancel);
        }
        self.in_transaction(sql, || {
            if let Some(answer) = self.cached_simple(sql, cancel)? {
                return Ok(answer);
            }
            if let Some(answer) = self.cached_native_aggregate(sql, cancel)? {
                return Ok(answer);
            }
            kept(sql, 0, cancel, |noted| self.query_mirrored(sql, cancel, noted))
        })
    }
}

impl Shared {
    /// Reuse a simple native aggregate plan while the table and settings are unchanged.
    /// Execution still runs for every call, producing a fresh answer and metrics document.
    pub(crate) fn cached_native_aggregate(
        &self,
        sql: &str,
        cancel: &crate::query::Query<'_>,
    ) -> Result<Option<QueryResult>> {
        if self.has_local() {
            return Ok(None);
        }
        let catalog = self.read();
        let revision = self.inner.settings_revision.load(Ordering::Relaxed);
        let cached = self
            .inner
            .native_aggregate_plan
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .filter(|cached| {
                cached.sql == sql
                    && cached.catalog_generation == catalog.generation()
                    && cached.settings_revision == revision
            })
            .map(|cached| Arc::clone(&cached.plan));
        let Some(plan) = cached else { return Ok(None) };
        let seams = self.seams(sql)?;
        let context = self.optimizer(&catalog)?;
        let session = cancel.session(self.session());
        let under = Under::new(self.budget(), context.facts(), &seams, &session, Rows::ForACaller);
        run(sql, &plan, &catalog, cancel, under).map(Some)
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
        catalog: &Catalog,
        cancel: &crate::query::Query<'_>,
        under: Under<'_>,
    ) -> Result<QueryResult> {
        let walked = brew_exec_vectorized::sibling_reads(plan, catalog, under.session);
        self.inner.pages.rereads(&columns_read_twice(plan, &walked));
        if self.inner.settings.engine() == COMPILED_ENGINE {
            // A query the vectorized engine answers out of the statistics kept about its tables,
            // without reading a row, has nothing for compiled code to make faster.
            if aggregates_a_table(plan, plan.root()) {
                let first = built(plan, catalog, cancel, under)?;
                if !first.query.reads_tables() {
                    return finish(sql, plan, cancel, under, first);
                }
            }
            let compiling = Span::start();
            let compiled = brew_exec_compiled::compile_over(
                plan,
                Some(catalog),
                Some(compiled_host::compiled_host()),
                cancel,
                self.qc_options(),
            );
            let (codegen_ns, _) = compiling.stop();
            match compiled {
                Ok(compiled) => {
                    let switches = &self.inner.switches;
                    let compiled = Codegen { compiled, codegen_ns, switches };
                    return run_compiled(sql, plan, catalog, cancel, compiled, under);
                }
                Err(refusal) => self.refused(sql, &refusal),
            }
        }
        run(sql, plan, catalog, cancel, under)
    }
}

impl Shared {
    /// Notes a query the compiled engine handed back, before the vectorized engine runs it.
    pub(crate) fn refused(&self, sql: &str, refusal: &brew_exec_compiled::Refusal) {
        let mut log = self.inner.refusals.lock().unwrap_or_else(PoisonError::into_inner);
        if log.len() == REFUSALS_KEPT {
            log.remove(0);
        }
        let sql = sql.split_whitespace().collect::<Vec<_>>().join(" ");
        log.push(format!("{refusal} | {sql}"));
    }
}

impl Shared {
    pub(crate) fn remember_native_aggregate(
        &self,
        sql: &str,
        stmt: &dyn SqlStatement,
        plan: &Plan,
        catalog: &Catalog,
    ) {
        if !is_native_summary_aggregate(stmt, plan, catalog)
            || brew_common::notice::raised()
            || self.has_local()
        {
            return;
        }
        *self.inner.native_aggregate_plan.lock().unwrap_or_else(PoisonError::into_inner) =
            Some(CachedNativeAggregate {
                sql: sql.to_string(),
                catalog_generation: catalog.generation(),
                settings_revision: self.inner.settings_revision.load(Ordering::Relaxed),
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
        cancel: &crate::query::Query<'_>,
    ) -> Result<Option<QueryResult>> {
        let plan = {
            let simple = self.conn.simple.lock().unwrap_or_else(PoisonError::into_inner);
            let Some(held) = simple.iter().rev().find(|held| held.sql == sql) else {
                return Ok(None);
            };
            Arc::clone(held)
        };
        let catalog = self.read();
        let session = cancel.session(self.session());
        if plan.catalog_generation != catalog.generation()
            || plan.settings_revision != self.inner.settings_revision.load(Ordering::Relaxed)
            || plan.plan.function_version() != Some(self.function_view().version())
            || plan.session != session
        {
            return Ok(None);
        }
        let seams = self.seams(sql)?;
        let context = self.optimizer(&catalog)?;
        let under = Under::new(self.budget(), context.facts(), &seams, &session, Rows::ForACaller);
        let result = self.answer(sql, &plan.plan, &catalog, cancel, under)?;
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
        catalog: &Catalog,
        session: &Session,
    ) {
        // A hit does not parse, so a statement with notices of the parse is parsed each time.
        if !simple_cacheable(stmt, plan, catalog, session) || brew_common::notice::raised() {
            return;
        }

        let held = Arc::new(Simple {
            sql: sql.to_string(),
            catalog_generation: catalog.generation(),
            settings_revision: self.inner.settings_revision.load(Ordering::Relaxed),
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
        cancel: &crate::query::Query<'_>,
        noted: &mut Noted,
    ) -> Result<QueryResult> {
        let session = cancel.session(self.session());
        let (stmts, parse_ns) = timed(|| parse_client_statements(&session, sql))?;
        noted.parse_ns = parse_ns;
        let parameters = plain_parameters_for(&session, &stmts)?;
        self.read_mirrored(&stmts, sql, &parameters, cancel, parse_ns, true, noted)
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
        cancel: &crate::query::Query<'_>,
        parse_ns: u64,
        mirror: bool,
        noted: &mut Noted,
    ) -> Result<QueryResult> {
        let stmt = single_statement(stmts)?;
        let catalog = self.read();
        let seams = self.seams(sql)?;
        let context = self.optimizer(&catalog)?;
        let session = cancel.session(self.session());
        let outlined = mirror && self.inner.settings.config().parquet_mirror();
        // A prepared statement keeps its plan under the names it resolved and the settings it was
        // bound with, and sets the values of the next execution into it, as `execute_mirrored`
        // does for the statements that write.
        let kept = parameters.kept();
        let at = (catalog.naming(), self.inner.settings_revision.load(Ordering::Relaxed));
        let (mut bound, bind_ns) = timed(|| {
            if let Some(plan) = kept
                .and_then(|kept| kept.take(at, parameters, &catalog))
                .filter(|p| p.function_version() == Some(self.function_view().version()))
            {
                return Ok(Bound::Query(plan));
            }
            if outlined {
                self.bind_sql_statement_outlined(stmt, &catalog, parameters, &session)
            } else {
                self.bind_sql_statement(stmt, &catalog, parameters, &session)
            }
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
                drop(catalog);
                self.mirror(&wanted);
                return self.read_mirrored(stmts, sql, parameters, cancel, parse_ns, false, noted);
            }
        }
        if let (Some(kept), Bound::Query(plan)) = (kept, &mut bound) {
            kept.keep(at, parameters, plan);
        }
        match bound {
            Bound::Query(mut plan) => {
                let (optimize_ns, rewrite_ns) = optimized(&mut plan, &context)?;
                if parameters.is_empty() {
                    self.remember_native_aggregate(sql, stmt, &plan, &catalog);
                    self.remember_simple(sql, stmt, &plan, &catalog, &session);
                }
                let budget = self.budget();
                let under = Under::new(budget, context.facts(), &seams, &session, Rows::ForACaller)
                    .after(Planning { parse_ns, bind_ns, rewrite_ns, optimize_ns });
                // A plan with parameters in it is left to the vectorized engine, which the compiled one
                // has never been asked to take.
                let result = if parameters.is_empty() {
                    self.answer(sql, &plan, &catalog, cancel, under)?
                } else {
                    run(sql, &plan, &catalog, cancel, under)?
                };
                Ok(result.with_origins(plan.origins()))
            }
            Bound::Explain { mut plan, analyze, statistics, codegen, postgres } => {
                let (optimize_ns, rewrite_ns) = optimized(&mut plan, &context)?;
                if codegen {
                    return explained_codegen(&plan, &catalog, cancel, self.qc_options());
                }
                let seams = brew_logical_planner::optimizer::explain::Seams::new(&seams, brew_exec_vectorized::registries());
                explaining(
                    &plan,
                    &catalog,
                    cancel,
                    self.budget(),
                    &context,
                    seams,
                    &session,
                    Asked { analyze, statistics, postgres },
                    sql,
                    Planning { parse_ns, bind_ns, rewrite_ns, optimize_ns },
                )
            }
            // `CALL enable_logging()` parses as the query it is short for, so it can arrive here
            // and is run the way the statement path runs it.
            Bound::Call(call) => {
                self.inner.settings.call(&call)?;
                self.inner.settings_revision.fetch_add(1, Ordering::Relaxed);
                Ok(QueryResult::empty())
            }
            _ => Err(Error::not_implemented("a statement that is not a query, on the query path")),
        }
    }
}

impl Shared {
    /// The Parquet files a bound query read directly and would rather have read through a native
    /// mirror, less the ones this database already failed to mirror.
    ///
    /// Only a query asks. A load reads the file once into a table of its own, which is the one
    /// thing a mirror would duplicate, and an `EXPLAIN` should not start one.
    pub(crate) fn wanted_mirrors(&self, bound: &Bound) -> Vec<(String, bool)> {
        let Bound::Query(plan) = bound else { return Vec::new() };
        if plan.wanted_mirrors().is_empty() {
            return Vec::new();
        }
        let config = self.inner.settings.config();
        if !config.parquet_mirror() {
            return Vec::new();
        }
        let declined = self.inner.declined.lock().unwrap_or_else(PoisonError::into_inner);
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
        let config = self.inner.settings.config();
        for (path, binary_as_string) in wanted {
            let added = crate::mirror::ensure(path, *binary_as_string, config, &self.inner.pages)
                .and_then(|found| {
                    let Some((stamp, reader)) = found else { return Ok(false) };
                    self.write().add_mirror(path, *binary_as_string, stamp, Arc::new(reader))?;
                    Ok(true)
                });
            if !matches!(added, Ok(true)) {
                self.inner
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
        let mut seams = self.inner.settings.seams();
        for hint in crate::dialects::duckdb().hints(sql)? {
            seams.hint(hint)?;
        }
        Ok(seams)
    }
}

impl Shared {
    /// The passes this database's queries run, as `SET disabled_optimizers` has left them, with
    /// the row counts the catalog holds.
    ///
    /// The passes are rebuilt for each statement, because the statement before this one may have
    /// been the `SET`. It cannot fail: the names were checked when they were set, and the `?` is
    /// here because nothing stops a later version from having a pass that goes away.
    ///
    /// The counts are not rebuilt for each statement. They were, and on a catalog of two hundred
    /// tables of twenty columns that was about forty five microseconds a statement spent walking every
    /// table and asking every column for a distinct count, whether or not the query named any of
    /// them. What replaces it is the catalog's own generation: a set of counts carries the version
    /// it was read at, and a statement that finds that version still current plans from the set the
    /// last one built. Anything that can change what a query would read moves the generation on, so
    /// a stale set is replaced rather than used, and a plan is a function of exactly one generation.
    ///
    /// The catalog comes in as an argument rather than being read from the lock here, because
    /// every caller is already holding that lock and one of them is holding it for writing. This
    /// is also the seam that stops the optimizer from reaching the catalog on its own: what it
    /// gets is a set of counts, which is the whole of what estimation reads today.
    pub(crate) fn optimizer(&self, catalog: &Catalog) -> Result<brew_logical_planner::optimizer::pass::Context> {
        let mut context =
            brew_logical_planner::optimizer::pass::Context::without(&self.inner.settings.disabled_optimizers())?;
        context.measure(self.estimates(catalog));
        context.relate(self.relationships(catalog));
        context.size(self.inner.settings.sizes());
        context.govern(self.inner.settings.rules());
        context.unread_queries(self.session().semantics().unread_queries());
        context.skipped_rows(self.session().semantics().skipped_rows());
        Ok(context)
    }
}

impl Shared {
    /// The relationships this catalog's files hold a readable forward link for.
    ///
    /// The seam the graph layer reaches the optimizer through, and the place the difference between
    /// a declaration and a measurement is enforced. What is declared is a setting, which is what
    /// somebody believes. What goes in here is the subset of it the child's file actually holds a
    /// link for, and a link is only written once the build has read the parent side and found it
    /// unique, so a plan that reads one is relying on something that was checked rather than on
    /// something that was said.
    ///
    /// A poisoned lock is a cache that is not there, for the reason [`Self::facts`] says.
    ///
    /// `graph.sections` is read here and nowhere else, because this is the only place a stored
    /// section reaches a plan. `docs/specs/graph/09-measurement.md` section 9.2 asks for the whole layer
    /// to be turnable off from a setting so that the suite can be run both ways and the two runs
    /// compared byte for byte, and a switch that reached half the layer would make that comparison
    /// say nothing. Returning nothing here is the whole of off: the optimizer is handed no
    /// relationship, so no rewrite has anything to fire on, so no plan reads a link, so the
    /// executor never opens one. The sections stay in the file and the checkpoint still writes
    /// them, which is what section 3.1 says they are for, being ignorable rather than absent.
    pub(crate) fn relationships(
        &self,
        catalog: &Catalog,
    ) -> Arc<Vec<brew_logical_planner::optimizer::link::Linked>> {
        if !self.inner.settings.rules().enabled(Rule::GraphSections) {
            return Arc::default();
        }
        let declared = self.inner.settings.links();
        // The common case by a long way, and the one worth not taking a lock for: no relationship
        // is declared, either by the setting or by a foreign key, and no file holds a link from an
        // earlier declaration, so there is nothing to look for and nothing to cache.
        if declared.is_empty()
            && catalog.tables().all(|table| {
                table.foreign().is_empty()
                    && match table.rows().stored().and_then(brew_storage_native::native_reader) {
                        Some(rows) => !brew_storage_native::graph::carries_links(rows),
                        None => true,
                    }
            })
        {
            return Arc::default();
        }
        let generation = catalog.generation();
        let mut held = match self.inner.relationships.lock() {
            Ok(held) => held,
            Err(poisoned) => poisoned.into_inner(),
        };
        if held.0 != generation || held.1 != declared {
            let found = Arc::new(Self::related(catalog, &declared));
            *held = (generation, declared, found);
        }
        Arc::clone(&held.2)
    }
}

impl Shared {
    /// Every declared relationship and every one a file kept a link for, with whether the files
    /// answer for it, read once.
    ///
    /// The ones no file answers for are kept rather than dropped. Only a built one licenses a
    /// rewrite, and the planner is careful about that, but a declaration whose link was never built
    /// is exactly the case somebody wants explained: it looks from the outside like a relationship
    /// nobody declared, and `docs/specs/graph/06-the-optimizer.md` section 6.7 asks for the two to be told
    /// apart in the plan output.
    ///
    /// A declaration this cannot parse contributes nothing, which is the same silence
    /// `brew_links()` gives it: a setting the parser refused is one no build acted on either, so
    /// there is no link to find for it whatever this did.
    pub(crate) fn related(catalog: &Catalog, declared: &str) -> Vec<brew_logical_planner::optimizer::link::Linked> {
        let mut found = Vec::new();
        for link in brew_exec_vectorized::known(catalog, declared) {
            // One column each, or two each for a key like `partsupp`'s. Anything wider has no
            // stored form, so there is nothing to plan over.
            let (child_keys, parent_keys) = (&link.child.columns, &link.parent.columns);
            let (Some(child_key), Some(parent_key)) = (child_keys.first(), parent_keys.first())
            else {
                continue;
            };
            let second = match (&child_keys[1..], &parent_keys[1..]) {
                ([], []) => None,
                ([child], [parent]) => Some((child, parent)),
                _ => continue,
            };
            let built = stored_link(
                catalog,
                (&link.child.table, child_keys),
                (&link.parent.table, parent_keys),
            );
            let sides = (&link.child.table, child_key, &link.parent.table, parent_key);
            // A link the budget turned away still left its counts, and a relationship every child
            // row found a parent through is exactly one whether or not it can be followed.
            let counted = if built.is_none() && second.is_none() {
                measured_link(
                    catalog,
                    (&link.child.table, child_keys),
                    (&link.parent.table, parent_keys),
                )
            } else {
                None
            };
            let linked = match built {
                Some(head) if head.linked == head.children => {
                    brew_logical_planner::optimizer::link::Linked::verified(sides.0, sides.1, sides.2, sides.3)
                }
                Some(_) => brew_logical_planner::optimizer::link::Linked::built(sides.0, sides.1, sides.2, sides.3),
                None if counted.is_some_and(|(children, linked)| linked == children) => {
                    brew_logical_planner::optimizer::link::Linked::certified(sides.0, sides.1, sides.2, sides.3)
                }
                None => brew_logical_planner::optimizer::link::Linked::declared(sides.0, sides.1, sides.2, sides.3),
            };
            let linked = match built {
                Some(head) if head.form == brew_storage_native::graph_model::link::Form::Monotone => linked.monotone(),
                _ => linked,
            };
            let linked = if built.is_some() && second.is_none() {
                linked.spanned(stored_spans(
                    catalog,
                    (&link.child.table, child_key),
                    (&link.parent.table, parent_key),
                ))
            } else {
                linked
            };
            found.push(match second {
                Some((child, parent)) => linked.and(child, parent),
                None if parent_identity(catalog, &link.parent.table, parent_keys) => {
                    linked.identity()
                }
                None if parent_keyed(catalog, &link.parent.table, parent_keys) => linked.keyed(),
                None => linked,
            });
        }
        found
    }
}

impl Shared {
    /// The counts for this catalog, built if the ones in hand are out of date and reused if not.
    ///
    /// A poisoned lock is treated as a cache that is not there rather than as a failure, because
    /// what is behind it is a set of numbers that can always be built again and a statement that
    /// refused to run over it would be refusing for no reason.
    pub(crate) fn facts(&self, catalog: &Catalog) -> Arc<brew_logical_planner::optimizer::estimate::Facts> {
        let generation = catalog.generation();
        let mut held = match self.inner.facts.lock() {
            Ok(held) => held,
            Err(poisoned) => poisoned.into_inner(),
        };
        if held.generation() != generation {
            *held = Arc::new(Self::measured(catalog, generation));
        }
        Arc::clone(&held)
    }
}

impl Shared {
    /// Everything the optimizer is told about that catalog, read once.
    /// The counts the optimizer is allowed to plan from, which is all of them unless `statistics` is
    /// off.
    ///
    /// The same shape [`Self::relationships`] has and for the same reason. A switch that reached half
    /// the layer would make the comparison the ablation runs say nothing, and the honest way to turn a
    /// statistic off is to not hand it over rather than to ask every reader to remember to check.
    ///
    /// Off leaves the row counts, because a row count is the length of the table rather than something
    /// a store measured. `brew_logical_planner::optimizer::estimate::Facts::without_distincts` says why at more length.
    pub(crate) fn estimates(&self, catalog: &Catalog) -> Arc<brew_logical_planner::optimizer::estimate::Facts> {
        let held = self.facts(catalog);
        if self.inner.settings.rules().enabled(Rule::StatsAll) {
            return held;
        }
        Arc::new(held.without_distincts())
    }
}

impl Shared {
    pub(crate) fn measured(catalog: &Catalog, generation: u64) -> brew_logical_planner::optimizer::estimate::Facts {
        let mut facts = brew_logical_planner::optimizer::estimate::Facts::at(generation);
        for table in catalog.tables().chain(catalog.mirrored_tables()) {
            let name = table.name();
            let rows = u64::try_from(table.rows().len()).unwrap_or(u64::MAX);
            facts.record(&name.catalog, &name.schema, &name.table, rows);
            // Where a distinct count comes from here, which is a property of the table and not of
            // the column. A file counts the entries of a dictionary, or for an integer column the set
            // its writer kept on the frequency pass, and a table in memory reads the sketch
            // `brew-storage`'s `count.rs` built as the rows arrived.
            // Named the long way round because this file has a `Rows` of its own, which is the
            // shape a result set comes back in and has nothing to do with where a table keeps its
            // rows.
            let provenance = match table.rows() {
                brew_catalog::table::Rows::Memory(_) => Provenance::Sketch,
                brew_catalog::table::Rows::Native(_) => Provenance::Dictionary,
                // A table with rows in memory beside the file answers no distinct count at all, so
                // the loop below leaves every one of its columns out and this is never read. It is
                // the sketch rather than the dictionary because the rows nobody has counted are the
                // ones in memory.
                brew_catalog::table::Rows::Grown(_, _) | brew_catalog::table::Rows::Masked(..) => {
                    Provenance::Sketch
                }
            };
            for (at, column) in table.columns().iter().enumerate() {
                // A table that cannot answer leaves the column out, which is a column of a native
                // table that has no dictionary and a column of a memory table with more distinct
                // values in it than its sketch holds. The estimate falls back to the shape it used
                // before there were any of these. Only an exact count is asked for, because this
                // goes into `Facts` and everything in there is read back as exact. The estimate a
                // wider column does have reaches the optimizer the other way, through the plan,
                // where it carries the class that says what it is.
                let Ok(Some(distinct)) = table.rows().distinct_values(at) else {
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
        }
        facts
    }
}

impl Shared {
    /// The plan a query runs.
    pub(crate) fn plan(&self, sql: &str) -> Result<String> {
        let catalog = self.read();
        let context = self.optimizer(&catalog)?;
        Ok(planned(sql, &catalog, &context, &self.session(), self.function_view())?.to_string())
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
    query: &crate::query::Query<'_>,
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
            Some(query.query_id),
        );
    }
    Ok(answer)
}

/// Optimize a plan and say how long it took and how much of that was the rewrites, in that order.
pub(crate) fn optimized(
    plan: &mut Plan,
    context: &brew_logical_planner::optimizer::pass::Context,
) -> Result<(u64, u64)> {
    let (rewrite_ns, optimize_ns) = timed(|| brew_logical_planner::optimizer::optimize_timed(plan, context))?;
    Ok((optimize_ns, rewrite_ns))
}

/// Parse a script in the dialect of the session. Every parse of a statement that a session runs
/// comes through here, `08-the-dialect.md` section 8.1. A PostgreSQL session parses with the
/// PostgreSQL grammar, which folds unquoted names itself, so the identifier case of the session
/// is for the DuckDB grammar only.
///
/// The notices of the PostgreSQL grammar are dropped here. A text that the client sent is parsed
/// by [`parse_statement`], which raises them.
/// The values of the parameters of a statement sent with none, which are the variables of the
/// named ones, as [`supply_parameters`] finds them.
/// Validates that `stmts` contains exactly one [`SqlStatement`].
pub(crate) fn single_statement(stmts: &[Box<dyn SqlStatement>]) -> Result<&dyn SqlStatement> {
    match stmts {
        [stmt] => Ok(stmt.as_ref()),
        [] => Err(Error::binder("no statement to bind")),
        _ => Err(Error::not_implemented("a script of more than one statement")),
    }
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

pub(crate) fn parse_statements(
    session: &Session,
    sql: &str,
) -> Result<Vec<Box<dyn SqlStatement>>> {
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
