//! Statement dispatch, DDL/DML execution, COPY, PRAGMA, and script execution.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};
use std::time::Instant;

use brew_logical_planner::bind::{Bound, Parameters, Returns, Write, missing_relation};
use brew_catalog::{Alteration, Catalog, DEFAULT_CATALOG, Entry, QualifiedName, View, same_name};
use brew_common::{Cancel, Error, Field, LogicalType, Result, Session, SqlState, Value};
use brew_parser::ast;
use brew_parser::statement::{
    DeleteStatement, InsertStatement, SelectStatement, SqlStatement, StatementKind, TypeStatement,
    UpdateStatement,
};
use brew_storage::WriteGuard;
use brew_vector::{Chunk, VECTOR_SIZE, Vector};

use crate::journal::Journal;
use crate::result::{Notice, QueryResult};
use crate::txn::Open;
use crate::{foreign, upsert};

use crate::execution::{
    Asked, Budget, Noted, Planning, Rows, Under, asked_for_mirrors, explained_codegen, explaining,
    run,
};
use crate::persistence::{
    NativeSink, Upkeep, appendable, attach_database, holds_a_file, index, numbered_rows, persist,
    persist_main, replayable, seal, sketch, split, stored, vacuum_main, written_database,
};
use crate::query::{
    kept, optimized, parse_client_statements, parse_statements, plain_parameters_for,
    single_statement, timed,
};
use crate::database::*;
use crate::session::*;

/// The value of an option such as `READ_ONLY`, which is true or false written any way a setting
/// can be.
/// The statements in `sql` when there is more than one of them, and nothing when there is one.
///
/// The split tokenizes the text a second time, so it only happens for text with a semicolon in it,
/// which every script of several statements has and most single statements do not.
///
/// A text that does not tokenize is left whole to the parser, which says so with a position.
pub(crate) fn several(sql: &str) -> Option<Vec<&str>> {
    if !sql.contains(';') {
        return None;
    }
    let found = crate::statements(sql).ok()?;
    (found.len() > 1).then(|| found.iter().map(crate::Statement::sql).collect())
}

impl Shared {
    /// Runs one statement, which may change the database.
    ///
    /// The write lock is taken for the whole statement rather than for the part that writes,
    /// because the part that writes is decided by what the part that reads produced. `INSERT INTO t
    /// SELECT * FROM t` would otherwise read the table under a read lock, let go, and append to
    /// whatever the table had become in between.
    pub(crate) fn execute(
        &self,
        sql: &str,
        cancel: &crate::query::Query<'_>,
    ) -> Result<QueryResult> {
        cancel.check()?;
        if let Some(script) = several(sql) {
            return self.run_script(&script, cancel, Self::execute);
        }
        self.in_transaction(sql, || {
            if let Some(answer) = self.cached_simple(sql, cancel)? {
                return Ok(answer);
            }
            if let Some(answer) = self.cached_native_aggregate(sql, cancel)? {
                return Ok(answer);
            }
            let session = cancel.session(self.session());
            let (stmts, parse_ns) = timed(|| parse_client_statements(&session, sql))?;
            if let Some(answer) = self.prepared_statement(&stmts, sql, cancel) {
                return answer;
            }
            // A statement with its values written in takes the short ways of a prepared one, so an
            // update of one row by its key does not bind and plan a write of the whole table.
            if stmts.first().is_none_or(|stmt| stmt.parameters().is_empty())
                && let Some(answer) = crate::prepared::Short::written(
                    &stmts,
                    session.semantics().identifier_compare(),
                )
                .run(self, crate::prepared::Given::Positional(&[]), sql, cancel)
            {
                return answer;
            }
            let parameters = plain_parameters_for(&session, &stmts)?;
            self.execute_statements(&stmts, sql, &parameters, cancel, parse_ns)
        })
    }
}

impl Shared {
    /// Runs a script of several statements one after another and answers with what the last one
    /// produced, which is what the pin does with a script handed to one query call.
    ///
    /// Every statement but the last one is run as a statement that may write, since only the last
    /// answer is read back. The first one that fails ends the script with its error, and whatever
    /// ran before it stays done, the same as on the pin.
    pub(crate) fn run_script(
        &self,
        script: &[&str],
        cancel: &crate::query::Query<'_>,
        last: impl Fn(&Self, &str, &crate::query::Query<'_>) -> Result<QueryResult>,
    ) -> Result<QueryResult> {
        let Some((final_statement, before)) = script.split_last() else {
            return Err(Error::binder("no statement to bind"));
        };
        // Each statement gets a clock of its own, so a `SET max_execution_time` early in a script
        // limits the statements after it, and a limit is on one statement and not on the script.
        for statement in before {
            self.execute(statement, &self.scope(statement, self.restart(cancel)))?;
        }
        last(self, final_statement, &self.scope(final_statement, self.restart(cancel)))
    }
}

impl Shared {
    /// Runs one parsed statement, with values for its parameters.
    ///
    /// The prepared statement path, and the path an ordinary statement takes once it is parsed, so
    /// that there is one description of what running a statement does.
    ///
    /// `parse_ns` is how long the caller spent getting the AST, because this function is below the
    /// parse and the metrics document is below this. A prepared statement passes zero, which is not
    /// a missing measurement: the parse happened once at `PREPARE` and charging it again to every
    /// execution would make a statement prepared once and run a thousand times report the same
    /// parse a thousand times.
    pub(crate) fn execute_statements(
        &self,
        stmts: &[Box<dyn SqlStatement>],
        sql: &str,
        parameters: &Parameters,
        cancel: &crate::query::Query<'_>,
        parse_ns: u64,
    ) -> Result<QueryResult> {
        if let Some(delete) = stmts.first().and_then(|s| s.downcast_ref::<DeleteStatement>())
            && let Some(options) = delete.truncate_options()
        {
            return self.truncate(stmts, options, sql, parameters, cancel);
        }
        if let [prelude @ .., _] = stmts
            && !prelude.is_empty()
            && prelude.iter().all(|statement| pivot_type(statement.as_ref()))
        {
            // A pivot that takes its values from the data, after the types it reads them from.
            let mut last = None;
            for statement in stmts {
                last = Some(self.execute_statements(
                    std::slice::from_ref(statement),
                    sql,
                    parameters,
                    cancel,
                    parse_ns,
                )?);
            }
            return last.ok_or_else(|| Error::internal("a pivot with no statement"));
        }
        let unwritten = unwritten_definitions(stmts, parameters);
        if !unwritten.is_empty() {
            return self.execute_written(stmts, sql, parameters, cancel, parse_ns, &unwritten);
        }
        if self.inner.triggered.load(Ordering::Acquire)
            && let Some(fired) = self.fired(stmts)?
        {
            return self.atomically(|| {
                self.run_triggered(stmts, sql, parameters, cancel, parse_ns, fired)
            });
        }
        self.execute_unfired(stmts, sql, parameters, cancel, parse_ns)
    }
}

impl Shared {
    /// `TRUNCATE` of a PostgreSQL session, which is one `DELETE` for each table it named.
    ///
    /// The deletes run in one transaction, so a table that is not there truncates none of them.
    /// Every table whose foreign key points into a truncated table has to be truncated too, as
    /// PostgreSQL says, even when it has no rows. `CASCADE` adds them to the list with a notice for
    /// each and without it the statement is refused. The tables that point into others go first,
    /// so that no delete leaves a row behind whose parent is gone. `RESTART IDENTITY` then puts
    /// each sequence a truncated table owns back at its start. A sequence is not part of a
    /// transaction, so a rollback leaves it where the truncate put it.
    pub(crate) fn truncate(
        &self,
        stmts: &[Box<dyn SqlStatement>],
        options: ast::Truncate,
        sql: &str,
        parameters: &Parameters,
        cancel: &crate::query::Query<'_>,
    ) -> Result<QueryResult> {
        let mut tables: Vec<QualifiedName> = Vec::new();
        let mut notices = Vec::new();
        {
            let catalog = self.read();
            for statement in stmts {
                let Some(delete) = statement.downcast_ref::<DeleteStatement>() else { continue };
                let parts: Vec<&str> =
                    delete.ast.name(delete.ast.inserts[delete.delete as usize].name).collect();
                let name = catalog
                    .resolve(&parts)
                    .map_err(|missing| missing_relation(missing, &parts).unplaced())?;
                if !tables.contains(&name) {
                    tables.push(name);
                }
            }
            let mut at = 0;
            while at < tables.len() {
                let pointing: Vec<QualifiedName> = catalog
                    .tables()
                    .filter(|held| held.foreign().iter().any(|key| key.table == tables[at]))
                    .map(|held| held.name().clone())
                    .filter(|name| !tables.contains(name))
                    .collect();
                for name in pointing {
                    if !options.cascade {
                        return Err(Error::binder(
                            "cannot truncate a table referenced in a foreign key constraint",
                        )
                        .state(SqlState::FEATURE_NOT_SUPPORTED)
                        .detail(format!(
                            "Table \"{}\" references \"{}\".",
                            name.table, tables[at].table
                        ))
                        .hint(format!(
                            "Truncate table \"{}\" at the same time, or use TRUNCATE ... CASCADE.",
                            name.table
                        ))
                        .unplaced());
                    }
                    let message = format!("truncate cascades to table \"{}\"", name.table);
                    notices.push(Notice::new(brew_common::notice::Level::Notice, "00000", message));
                    tables.push(name);
                }
                at += 1;
            }
            let mut ordered = Vec::with_capacity(tables.len());
            while !tables.is_empty() {
                let pointed = |name: &QualifiedName| {
                    tables.iter().filter(|other| *other != name).any(|other| {
                        catalog
                            .table(other)
                            .is_ok_and(|held| held.foreign().iter().any(|key| &key.table == name))
                    })
                };
                let next = tables.iter().position(|name| !pointed(name)).unwrap_or(0);
                ordered.push(tables.remove(next));
            }
            tables = ordered;
        }
        let session = cancel.session(self.session());
        *self.conn.truncating.lock().unwrap_or_else(PoisonError::into_inner) = tables.clone();
        let result = self.atomically(|| {
            let mut last = None;
            for name in &tables {
                let delete = format!(
                    "DELETE FROM {}.{}.{}",
                    brew_parser::quoted(&name.catalog),
                    brew_parser::quoted(&name.schema),
                    brew_parser::quoted(&name.table)
                );
                let step = parse_statements(&session, &delete)?;
                last = Some(self.execute_statements(&step, sql, parameters, cancel, 0)?);
            }
            if options.restart {
                let catalog = self.read();
                for held in catalog.sequences() {
                    if held.owner().is_some_and(|owner| tables.contains(owner)) {
                        let counter = held.counter();
                        counter.set(counter.options().start, false)?;
                    }
                }
            }
            last.ok_or_else(|| Error::internal("a truncate of no table"))
        });
        self.conn.truncating.lock().unwrap_or_else(PoisonError::into_inner).clear();
        let result = result?;
        // The result of a delete can be held elsewhere too, and a notice needs one of its own. A
        // client reads no count from a truncate.
        Ok(if notices.is_empty() { result } else { QueryResult::empty().noting(notices) })
    }
}

impl Shared {
    /// Whether the `TRUNCATE` that runs now empties table `name`.
    pub(crate) fn truncating(&self, name: &QualifiedName) -> bool {
        self.conn.truncating.lock().unwrap_or_else(PoisonError::into_inner).contains(name)
    }
}

impl Shared {
    /// [`Shared::execute_ast`] for a statement no trigger fires on, or the one a trigger fired on.
    pub(crate) fn execute_unfired(
        &self,
        stmts: &[Box<dyn SqlStatement>],
        sql: &str,
        parameters: &Parameters,
        cancel: &crate::query::Query<'_>,
        parse_ns: u64,
    ) -> Result<QueryResult> {
        let mut deadline = None;
        loop {
            self.conn.blocked.store(0, Ordering::Release);
            let result = self.execute_once(stmts, sql, parameters, cancel, parse_ns);
            self.keep_temporary(result.is_ok());
            let holder = self.conn.blocked.swap(0, Ordering::AcqRel);
            if result.is_ok() || holder == 0 {
                return result;
            }
            // The statement met a row another transaction holds and changed nothing. It has let go
            // of every lock by now, so it waits for the holder without holding up anyone else and
            // runs again once the holder is done, all within one `lock_timeout`.
            let deadline = *deadline
                .get_or_insert_with(|| Instant::now() + self.inner.settings.lock_timeout());
            if !self.inner.registry.wait_for(holder, deadline) {
                return result;
            }
        }
    }
}

impl Shared {
    /// Runs a statement whose `WITH` holds definitions that change rows.
    ///
    /// Each one runs first, in the order it was written, as a statement of its own that can read
    /// the rows the ones before it produced, and the statement is then bound with all of their rows
    /// in hand. So each sees what the ones before it changed and the statement sees all of it, and a
    /// definition nothing reads still runs, which is what the pin does. They run in one transaction,
    /// the open one when there is one and one of their own otherwise, so a failure in any of them
    /// undoes the rest.
    pub(crate) fn execute_written(
        &self,
        stmts: &[Box<dyn SqlStatement>],
        sql: &str,
        parameters: &Parameters,
        cancel: &crate::query::Query<'_>,
        parse_ns: u64,
        unwritten: &[u32],
    ) -> Result<QueryResult> {
        self.atomically(|| self.run_written(stmts, sql, parameters, cancel, parse_ns, unwritten))
    }
}

impl Shared {
    /// Runs `run` in the open transaction, or in one of its own when none is open, so a failure
    /// anywhere in it undoes all of it.
    pub(crate) fn atomically(
        &self,
        run: impl FnOnce() -> Result<QueryResult>,
    ) -> Result<QueryResult> {
        let own = !self.transacting();
        if own {
            *self.open() = Some(Open::new(false));
        }
        let result = run();
        if !own {
            return result;
        }
        let closed = self.open().take();
        let writing = self.writing();
        let closed = match closed {
            Some(closed) => self.close_transaction(closed, result.is_ok()),
            None => Ok(()),
        };
        let settled = self.settle(writing);
        let result = result?;
        closed?;
        settled?;
        Ok(result)
    }
}

impl Shared {
    /// The triggers an `INSERT`, an `UPDATE` or a `DELETE` fires, in the order they run, or `None`
    /// for any other statement and for one that fires none.
    ///
    /// The refusals the pin makes of the statement because of a trigger on its table are made here,
    /// before anything runs, so they hold for a statement that would change no rows as well.
    pub(crate) fn fired(
        &self,
        stmts: &[Box<dyn SqlStatement>],
    ) -> Result<Option<Vec<brew_catalog::Trigger>>> {
        use brew_catalog::Event;
        let [stmt] = stmts else { return Ok(None) };
        let (ast, at, event) = if let Some(s) = stmt.downcast_ref::<InsertStatement>() {
            (&s.ast, s.insert, Event::Insert)
        } else if let Some(s) = stmt.downcast_ref::<UpdateStatement>() {
            (&s.ast, s.update, Event::Update)
        } else if let Some(s) = stmt.downcast_ref::<DeleteStatement>() {
            (&s.ast, s.delete, Event::Delete)
        } else {
            return Ok(None);
        };
        let written = &ast.inserts[at as usize];
        let parts: Vec<&str> = ast.name(written.name).collect();
        let catalog = self.read();
        // A table that is not there is the statement's own error to make.
        let Ok(table) = catalog.resolve(&parts) else { return Ok(None) };
        let set: Vec<&str> = ast.name(written.columns).collect();
        let mut fired: Vec<brew_catalog::Trigger> = catalog
            .triggers_on(&table)
            .filter(|held| held.event == event)
            .filter(|held| {
                held.columns.is_empty()
                    || held
                        .columns
                        .iter()
                        .any(|column| set.iter().any(|named| same_name(named, column)))
            })
            .cloned()
            .collect();
        if fired.is_empty() {
            return Ok(None);
        }
        let rows = fired.iter().any(|held| held.row);
        if rows && written.returning.is_some() {
            return Err(Error::not_implemented(
                "RETURNING is not yet supported on tables with FOR EACH ROW triggers",
            ));
        }
        if let Some(conflict) = written.conflict {
            if rows {
                return Err(Error::not_implemented(
                    "ON CONFLICT is not yet supported on tables with FOR EACH ROW triggers",
                ));
            }
            let update = matches!(conflict.action, ast::ConflictAction::Update { .. });
            if update && fired.iter().any(|held| held.new_table.is_some()) {
                return Err(Error::not_implemented(
                    "ON CONFLICT DO UPDATE is not yet supported with REFERENCING NEW TABLE AS \
                     triggers",
                ));
            }
        }
        for held in fired.iter().filter(|held| held.row) {
            if catalog.triggers_on(&held.writes).any(|next| next.row && next.event == held.does) {
                return Err(brew_logical_planner::bind::cascading(held));
            }
        }
        // Each side in the order of the names, which is the order the pin runs them in.
        fired.sort_by(|left, right| (!left.before, &left.name).cmp(&(!right.before, &right.name)));
        Ok(Some(fired))
    }
}

impl Shared {
    /// Runs a statement and the triggers it fires, inside the transaction: the `BEFORE` ones, then
    /// the statement, catching the rows it changed, then the `AFTER` ones with those rows.
    pub(crate) fn run_triggered(
        &self,
        stmts: &[Box<dyn SqlStatement>],
        sql: &str,
        parameters: &Parameters,
        cancel: &crate::query::Query<'_>,
        parse_ns: u64,
        fired: Vec<brew_catalog::Trigger>,
    ) -> Result<QueryResult> {
        let (before, after): (Vec<_>, Vec<_>) = fired.into_iter().partition(|held| held.before);
        let mut caught = brew_logical_planner::bind::Caught::default();
        for trigger in &before {
            self.fire(trigger, &caught, cancel)?;
        }
        let capture = brew_logical_planner::bind::Capture::default();
        let mut catching = parameters.clone();
        catching.catch_into(capture.clone());
        let answer = self.execute_unfired(stmts, sql, &catching, cancel, parse_ns)?;
        caught = capture.take();
        for trigger in &after {
            self.fire(trigger, &caught, cancel)?;
        }
        Ok(answer)
    }
}

impl Shared {
    /// Runs one trigger's body, with the rows the statement changed under the names it reads them
    /// by.
    pub(crate) fn fire(
        &self,
        trigger: &brew_catalog::Trigger,
        caught: &brew_logical_planner::bind::Caught,
        cancel: &crate::query::Query<'_>,
    ) -> Result<()> {
        let fields = self.read().table(&trigger.table)?.columns().to_vec();
        let rows = |values: &[Vec<Value>]| brew_logical_planner::bind::Written {
            names: fields.iter().map(|field| field.name.clone()).collect(),
            types: fields.iter().map(|field| field.ty.clone()).collect(),
            rows: values.to_vec(),
            origins: Vec::new(),
        };
        let mut given = Parameters::new();
        if trigger.row {
            let changed = if trigger.event == brew_catalog::Event::Delete {
                &caught.old
            } else {
                &caught.new
            };
            let mut changed = rows(changed);
            changed.names =
                changed.names.iter().map(|name| brew_parser::trigger_column(name)).collect();
            given.relate(brew_parser::TRIGGER_ROWS, changed);
        }
        if let Some(name) = &trigger.new_table {
            given.relate(name.clone(), rows(&caught.new));
        }
        if let Some(name) = &trigger.old_table {
            given.relate(name.clone(), rows(&caught.old));
        }
        let body = parse_statements(&cancel.session(self.session()), &trigger.fired)?;
        self.execute_statements(&body, &trigger.fired, &given, &cancel.internal(), 0)?;
        Ok(())
    }
}

impl Shared {
    /// The part of [`Shared::execute_written`] that runs inside the transaction.
    pub(crate) fn run_written(
        &self,
        stmts: &[Box<dyn SqlStatement>],
        sql: &str,
        parameters: &Parameters,
        cancel: &crate::query::Query<'_>,
        parse_ns: u64,
        unwritten: &[u32],
    ) -> Result<QueryResult> {
        let Some(ast) = stmts.first().and_then(|s| s.ast()) else {
            return self.execute_statements(stmts, sql, parameters, cancel, parse_ns);
        };
        let mut provided = parameters.clone();
        for &cte in unwritten {
            let Some(statement) = ast.cte(cte).dml else { continue };
            let step_stmt: Box<dyn SqlStatement> = match statement {
                ast::Statement::Insert(insert) => {
                    Box::new(InsertStatement { ast: Arc::new(ast.clone()), insert })
                }
                ast::Statement::Update(update) => {
                    Box::new(UpdateStatement { ast: Arc::new(ast.clone()), update })
                }
                ast::Statement::Delete(delete) => {
                    Box::new(DeleteStatement { ast: Arc::new(ast.clone()), delete })
                }
                _ => continue,
            };
            let returning = step_stmt.properties().returns_rows;
            let answer = self.execute_statements(
                std::slice::from_ref(&step_stmt),
                sql,
                &provided,
                &cancel.internal(),
                0,
            )?;
            let written = if returning {
                brew_logical_planner::bind::Written {
                    names: answer.names().to_vec(),
                    types: answer.types().to_vec(),
                    rows: answer.rows().collect(),
                    origins: (0..answer.names().len()).map(|at| answer.origin(at)).collect(),
                }
            } else {
                let changed = answer.changes().unwrap_or(0);
                brew_logical_planner::bind::Written { rows: vec![Vec::new(); changed], ..Default::default() }
            };
            provided.write(cte, written);
        }
        self.execute_statements(stmts, sql, &provided, cancel, parse_ns)
    }
}

impl Shared {
    /// [`Shared::execute_statements`] once, without waiting for a held row.
    pub(crate) fn execute_once(
        &self,
        stmts: &[Box<dyn SqlStatement>],
        sql: &str,
        parameters: &Parameters,
        cancel: &crate::query::Query<'_>,
        parse_ns: u64,
    ) -> Result<QueryResult> {
        if self.private_statement(stmts) {
            return kept(sql, parse_ns, cancel, |noted| {
                self.execute_mirrored(stmts, sql, parameters, cancel, parse_ns, true, noted)
            });
        }
        if self.implicit_statement(stmts) {
            // A transaction of its own, so the rows are found and changed on a copy of the
            // catalog without the writer lock, and only the commit waits for it.
            *self.open() = Some(Open::new(false));
            let result = kept(sql, parse_ns, cancel, |noted| {
                self.execute_mirrored(stmts, sql, parameters, cancel, parse_ns, true, noted)
            });
            let closed = self.open().take();
            let writing = self.writing();
            let closed = match closed {
                Some(closed) => self.close_transaction(closed, result.is_ok()),
                None => Ok(()),
            };
            let settled = self.settle(writing);
            let result = result?;
            closed?;
            settled?;
            return Ok(result);
        }
        if self.reading_statement(stmts) {
            // A query runs without the writer lock, as a caller's `query` does, so a long one
            // keeps no writer and no other query waiting on it. It settles only what it moved,
            // which is the counters of a `nextval`, because settling writes the catalog and so
            // waits for every query still reading it.
            let result = kept(sql, parse_ns, cancel, |noted| {
                self.execute_mirrored(stmts, sql, parameters, cancel, parse_ns, true, noted)
            });
            let moved = self.read().sequences().any(|held| held.counter().moved());
            let settled = if moved { self.settle(self.writing()) } else { Ok(()) };
            let result = result?;
            settled?;
            return Ok(result);
        }
        let writing = self.writing();
        let result = kept(sql, parse_ns, cancel, |noted| {
            self.execute_mirrored(stmts, sql, parameters, cancel, parse_ns, true, noted)
        });
        let settled = self.settle(writing);
        let result = result?;
        settled?;
        Ok(result)
    }
}

impl Shared {
    /// [`Shared::execute_statements`], asking for mirrors the way [`Shared::query_mirrored`] does.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn execute_mirrored(
        &self,
        stmts: &[Box<dyn SqlStatement>],
        sql: &str,
        parameters: &Parameters,
        cancel: &crate::query::Query<'_>,
        parse_ns: u64,
        mirror: bool,
        noted: &mut Noted,
    ) -> Result<QueryResult> {
        if matches!(stmts, [stmt] if stmt.kind() == StatementKind::Select) {
            return self.read_mirrored(stmts, sql, parameters, cancel, parse_ns, mirror, noted);
        }
        let stmt = single_statement(stmts)?;
        let seams = self.seams(sql)?;
        let mut catalog = self.write();
        let context = self.optimizer(&catalog)?;
        let session = cancel.session(self.session());
        let outlined = mirror && self.inner.settings.config().parquet_mirror();
        // A prepared statement keeps its plan under the names it resolved and the settings it was
        // bound with, and sets the values of the next execution into it.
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
            if !wanted.is_empty() || (outlined && asked_for_mirrors(&bound)) {
                // See `query_mirrored`: the plan bound against the file holds its footer.
                drop(bound);
                drop(catalog);
                self.mirror(&wanted);
                return self.execute_mirrored(
                    stmts, sql, parameters, cancel, parse_ns, false, noted,
                );
            }
        }
        if let (Some(kept), Bound::Query(plan)) = (kept, &mut bound) {
            kept.keep(at, parameters, plan);
        }
        let writes = matches!(
            bound,
            Bound::CreateTable(_)
                | Bound::CreateView(_)
                | Bound::DropTable(_)
                | Bound::Schema(_)
                | Bound::Sequence(_)
                | Bound::Type(_)
                | Bound::Trigger(_)
                | Bound::Macro(_)
                | Bound::Alter(_)
                | Bound::Index(_)
                | Bound::Insert(_)
        );
        if let Some((kind, database)) = written_database(&bound)
            && let Some(held) = catalog.attached(database).filter(|held| held.read_only())
        {
            return Err(Error::invalid_input(format!(
                "Cannot execute statement of type \"{kind}\" on database \"{}\" which is \
                     attached in read-only mode!",
                held.name()
            )));
        }
        if writes && self.open().as_ref().is_some_and(|open| open.read_only) {
            return Err(Error::transaction(format!(
                "Cannot write to database \"\"{}\"\" - transaction is launched in read-only mode",
                catalog.default_catalog()
            )));
        }
        // A plain append, an update and a delete have log records, staged once the rows are in,
        // and so does a schema change replay can run again from its text, staged once it is done.
        // Every other change checkpoints when it commits.
        // The replay runs the text in a DuckDB session, so a PostgreSQL statement checkpoints.
        let ddl =
            parameters.is_empty() && session.postgres().is_none() && replayable(&bound, &catalog);
        let logged = ddl
            || matches!(&bound, Bound::Insert(insert)
            if insert.conflict.is_none()
                && (insert.write == Write::Append
                    || insert.name.catalog.eq_ignore_ascii_case(DEFAULT_CATALOG)));
        if writes && !logged {
            self.unlogged();
        }
        *self.conn.making.lock().unwrap_or_else(PoisonError::into_inner) = temporary_made(&bound);
        match bound {
            Bound::Query(mut plan) => {
                // A query only reads the catalog from here, so other sessions read it while the
                // query runs, and a writer waits for the query as it waits for any other reader.
                let catalog = WriteGuard::downgrade(catalog);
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
                // As for a query, which `EXPLAIN ANALYZE` runs.
                let catalog = WriteGuard::downgrade(catalog);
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
            // The statistics of a table are kept up to date as its rows are written, so `ANALYZE`
            // has nothing to gather. `VACUUM` gives back the space deleted rows and tables written
            // again left in the file, of the whole file whichever table it names. PostgreSQL
            // refuses it in a transaction block, and the pin takes it there and writes nothing, as
            // it does on a database without a file.
            Bound::Vacuum(vacuum) => {
                if vacuum.outside_transaction && self.transacting() {
                    return Err(Error::transaction("VACUUM cannot run inside a transaction block")
                        .state(SqlState::ACTIVE_SQL_TRANSACTION)
                        .unplaced());
                }
                drop(catalog);
                if vacuum.vacuum
                    && !self.transacting()
                    && let Some(path) = self.inner.path.as_ref().filter(|_| self.inner.writable)
                {
                    let mut catalog = self.committed();
                    vacuum_main(
                        path,
                        &mut catalog,
                        &self.inner.pages,
                        &mut self.committed_journal(),
                        &Upkeep::of(&self.inner.settings),
                    )?;
                    let links = self.inner.settings.links();
                    sketch(path, &mut catalog, &self.inner.pages, |catalog| {
                        index(path, catalog, &links, &self.inner.pages, None)?;
                        seal(path, catalog, &self.inner.pages)
                    })?;
                }
                let level = brew_common::notice::Level::Warning;
                let notices = vacuum
                    .warnings
                    .into_iter()
                    .map(|warning| Notice::new(level, "01000", warning))
                    .collect();
                Ok(QueryResult::empty().noting(notices))
            }
            Bound::CopyTo(mut copy) => {
                let (optimize_ns, rewrite_ns) = optimized(&mut copy.plan, &context)
                    .inspect_err(|_| crate::export::query_failed(&copy))?;
                let budget = self.budget();
                let under = Under::new(budget, context.facts(), &seams, &session, Rows::ForACaller)
                    .after(Planning { parse_ns, bind_ns, rewrite_ns, optimize_ns });
                let result = run(sql, &copy.plan, &catalog, &cancel.internal(), under)
                    .inspect_err(|_| crate::export::query_failed(&copy))?;
                let zone = session.session_time_zone();
                let threads = self.inner.pool.threads();
                let random = session
                    .random()
                    .ok_or_else(|| Error::internal("COPY requires its connection random source"))?;
                let (rows, files) = crate::export::write(&copy, &result, zone, threads, random)?;
                match copy.partitioned.returns {
                    Returns::Count => QueryResult::changed(rows),
                    Returns::Files => QueryResult::copied_files(
                        rows,
                        files.into_iter().map(|file| file.path).collect(),
                    ),
                    Returns::Stats => crate::export::statistics(files),
                }
            }
            Bound::Setting(setting)
                if setting.pragma && setting.name.eq_ignore_ascii_case("device_card_refresh") =>
            {
                // The card goes into the file, which a checkpoint in flight may be writing.
                drop(catalog);
                self.land_flight(&mut self.committed())?;
                self.refresh_device_card()?;
                Ok(QueryResult::empty())
            }
            Bound::Call(call) => {
                self.inner.settings.call(&call)?;
                self.inner.settings_revision.fetch_add(1, Ordering::Relaxed);
                Ok(QueryResult::empty())
            }
            Bound::Setting(setting) if setting.pragma => {
                self.inner.settings.toggle(&setting.name)?;
                self.inner.settings_revision.fetch_add(1, Ordering::Relaxed);
                Ok(QueryResult::empty())
            }
            Bound::Setting(setting) => {
                let value = setting.value.as_ref();
                let mut local = self.conn.local.lock().unwrap_or_else(PoisonError::into_inner);
                self.inner.settings.apply_from(
                    &mut local,
                    &self.inner.memory,
                    &self.inner.pool,
                    &mut catalog,
                    &setting.name,
                    setting.scope,
                    value,
                )?;
                self.inner.settings_revision.fetch_add(1, Ordering::Relaxed);
                Ok(QueryResult::empty())
            }
            Bound::Variable { name, value } => {
                // The value is computed the way a query is, since that is how the pin computes it,
                // and the one row of the one column is what is kept, at the column's type.
                let value = match value {
                    None => None,
                    Some(mut plan) => {
                        optimized(&mut plan, &context)?;
                        let under = Under::new(
                            self.budget(),
                            context.facts(),
                            &seams,
                            &session,
                            Rows::ForACaller,
                        );
                        let result = run(sql, &plan, &catalog, &cancel.internal(), under)?;
                        let value =
                            if result.is_empty() { Value::Null } else { result.value_at(0, 0) };
                        Some((value, result.column_type(0)))
                    }
                };
                self.inner.settings.set_variable(&name, value);
                self.inner.settings_revision.fetch_add(1, Ordering::Relaxed);
                Ok(QueryResult::empty())
            }
            Bound::Transaction(kind) => {
                drop(catalog);
                self.transaction(kind, cancel)
            }
            Bound::Checkpoint(name) => {
                // A read only database answers this the way the pinned DuckDB does, which is by
                // succeeding and writing nothing. It is not an error there and it is not one here.
                if let Some(name) = name.filter(|name| !name.eq_ignore_ascii_case(DEFAULT_CATALOG))
                {
                    let Some(database) = catalog.attached(&name).filter(|held| !held.internal())
                    else {
                        return Err(Error::binder(format!("Database \"{name}\" not found")));
                    };
                    let file = database.path().filter(|_| !database.read_only()).map(PathBuf::from);
                    let name = database.name().to_string();
                    if let Some(path) = file {
                        persist(&path, &mut catalog, &self.inner.pages, &name)?;
                    }
                    return Ok(QueryResult::empty());
                }
                // What a transaction changed is not committed, so it is not what the file gets, and
                // the pin refuses rather than write the file without it.
                if self.transacting() && self.changed_locally(&catalog) {
                    return Err(Error::transaction(
                        "Cannot CHECKPOINT: the current transaction has transaction local changes",
                    ));
                }
                drop(catalog);
                let mut catalog = self.committed();
                if let Some(path) = self.inner.path.as_ref().filter(|_| self.inner.writable) {
                    persist_main(
                        path,
                        &mut catalog,
                        &self.inner.pages,
                        &mut self.committed_journal(),
                        false,
                        &Upkeep::of(&self.inner.settings),
                    )?;
                    let links = self.inner.settings.links();
                    sketch(path, &mut catalog, &self.inner.pages, |catalog| {
                        index(path, catalog, &links, &self.inner.pages, None)?;
                        seal(path, catalog, &self.inner.pages)
                    })?;
                }
                Ok(QueryResult::empty())
            }
            Bound::Attach(attach) => {
                attach_database(attach, &mut catalog, &self.inner.pages)?;
                Ok(QueryResult::empty())
            }
            Bound::Detach { name, if_exists } => {
                let Some(database) = catalog.attached(&name).filter(|held| !held.internal()) else {
                    if if_exists {
                        return Ok(QueryResult::empty());
                    }
                    catalog.detach(&name)?;
                    return Ok(QueryResult::empty());
                };
                let file = database.path().filter(|_| !database.read_only()).map(PathBuf::from);
                let name = database.name().to_string();
                // Written before it goes, and not when it is the default database, which the
                // detach below refuses.
                if let Some(path) =
                    file.filter(|_| !name.eq_ignore_ascii_case(catalog.default_catalog()))
                {
                    persist(&path, &mut catalog, &self.inner.pages, &name)?;
                }
                catalog.detach(&name)?;
                Ok(QueryResult::empty())
            }
            Bound::CreateTable(mut create) => {
                if holds_a_file(&self.inner, &catalog, &create.name.catalog) {
                    for field in &create.columns {
                        stored(&field.name, &field.ty)?;
                    }
                }
                // A `CREATE TABLE AS SELECT` into a file-backed database is the same write as an
                // `INSERT` into a table that was just created, so it takes the same sink and the
                // rows reach the file without the whole table being held in memory first. Without
                // this the statement builds the answer twice over, once in the root queue and once
                // as the table, and neither copy is charged against the memory limit.
                //
                // Only for a name the catalog does not have. `OR REPLACE` and `IF NOT EXISTS` both
                // have to decide what happens to the old table, and `CREATE OR REPLACE TABLE t AS
                // SELECT * FROM t` reads the table it is about to replace, so neither can have the
                // entry made before the query runs. Making it afterwards is also what leaves no
                // table behind when the query fails.
                // A temporary table never reaches the file, so it never takes this path however
                // well it fits the shape otherwise, and neither does anything at all on a read only
                // database, which is the one other way a statement writes the file without being a
                // checkpoint.
                // Only the database the file is behind, since an attached one is written when it is
                // detached and a table in it has no business in this file.
                let writable = self.inner.writable
                    && create.name.catalog.eq_ignore_ascii_case(DEFAULT_CATALOG)
                    && !self.transacting();
                if let Some(path) = self.inner.path.as_ref().filter(|_| writable) {
                    // The sink writes the file, so a checkpoint writing it on a thread lands first.
                    self.land_flight(&mut catalog)?;
                    let fresh = create.source.is_some() && catalog.table(&create.name).is_err();
                    let alone = fresh && !path.exists() && catalog.stored_tables().count() == 0;
                    if fresh && (alone || appendable(path, &catalog, &create.name)?) {
                        let plan = create.source.as_mut().expect("a source, asked for above");
                        brew_logical_planner::optimizer::optimize_with(plan, &context)?;
                        let table = create.name.table.clone();
                        let fields = create.columns.clone();
                        // No declaration to carry. The table is being created by this statement, so
                        // there is nowhere a declaration could have come from yet.
                        let limit = self.inner.memory.limit();
                        let sink = Arc::new(if alone {
                            NativeSink::create(
                                path,
                                create.name.clone(),
                                fields,
                                None,
                                limit,
                                Vec::new(),
                            )?
                        } else {
                            NativeSink::open(
                                path,
                                create.name.clone(),
                                fields,
                                None,
                                limit,
                                Vec::new(),
                            )?
                        });
                        // The rows go in under a read lock, so queries run while they do. Nothing
                        // else can change the catalog in the gap between the two locks, because
                        // every writer holds `writer` first and this statement is holding it now.
                        drop(catalog);
                        let reading = self.read();
                        #[cfg(test)]
                        if let Some(told) = self.inner.loading.lock().unwrap().take() {
                            let _ = told.send(());
                        }
                        cancel.note(plan, &reading);
                        let query = brew_exec_vectorized::build_measured_into(
                            plan,
                            &crate::system::EngineCatalog(&reading),
                            cancel,
                            &self.inner.memory,
                            &seams,
                            &session,
                            sink,
                        )?;
                        query.run_loading(cancel, &self.inner.pool)?;
                        drop(query);
                        drop(reading);
                        let reader =
                            crate::persisted_store().open_catalog(path, None)?.table(&table)?;
                        let mut catalog = self.write();
                        catalog.create_table(create.name.clone(), create.columns)?;
                        catalog.table_mut(&create.name)?.commit_native(reader)?;
                        let written = catalog.table(&create.name)?.rows().len();
                        return QueryResult::created(Some(written));
                    }
                }
                let name = create.name.clone();
                let skipped = create.if_not_exists && catalog.entry(&name).is_ok();
                self.creating(&name)?;
                let written = create_table(
                    sql,
                    create,
                    &mut catalog,
                    cancel,
                    self.budget(),
                    &context,
                    &seams,
                    &session,
                )?;
                let notices = if skipped {
                    vec![Notice::exists("42P07", "relation", &name.table)]
                } else {
                    Vec::new()
                };
                self.created(name);
                self.stage_ddl(ddl, sql);
                Ok(QueryResult::created(written)?.noting(notices))
            }
            Bound::CreateView(create) => {
                create_view(create, &mut catalog)?;
                self.stage_ddl(ddl, sql);
                Ok(QueryResult::empty())
            }
            Bound::DropTable(drop) => {
                for name in &drop.names {
                    if catalog.entry(name).is_ok_and(|found| found == drop.kind) {
                        catalog.trigger_dependents(name, drop.cascade)?;
                    }
                    match drop.kind {
                        Entry::Table => catalog.drop_table(name)?,
                        Entry::View => catalog.drop_view(name)?,
                    }
                }
                self.stage_ddl(ddl, sql);
                let kind = if drop.kind == Entry::View { "view" } else { "table" };
                let notices = drop.missing.iter().map(|name| Notice::skipped(kind, name)).collect();
                Ok(QueryResult::empty().noting(notices))
            }
            Bound::Schema(change) => {
                let there = catalog.has_schema(&change.catalog, &change.name);
                if change.drop {
                    if there || !change.quiet {
                        catalog.drop_schema(&change.catalog, &change.name, change.cascade)?;
                        return Ok(QueryResult::empty());
                    }
                    let skipped = Notice::skipped("schema", &change.name);
                    return Ok(QueryResult::empty().noting(vec![skipped]));
                }
                if there && change.quiet {
                    let skipped = Notice::exists("42P06", "schema", &change.name);
                    return Ok(QueryResult::empty().noting(vec![skipped]));
                }
                // The native file keeps every table under its bare name and has nowhere to say
                // which schema one is in, so a schema other than `main` in it would come back as
                // `main` on the next open. Refused until the file can say it.
                if holds_a_file(&self.inner, &catalog, &change.catalog) {
                    return Err(Error::not_implemented(
                        "CREATE SCHEMA in a database file, which holds only the main schema so far",
                    ));
                }
                if there && change.or_replace {
                    catalog.drop_schema(&change.catalog, &change.name, false)?;
                }
                catalog.create_schema(&change.catalog, &change.name)?;
                Ok(QueryResult::empty())
            }
            Bound::Sequence(change) => {
                let Some(name) = change.name else {
                    let skipped = change.missing.map(|name| Notice::skipped("sequence", &name));
                    return Ok(QueryResult::empty().noting(skipped.into_iter().collect()));
                };
                if let Some(owner) = change.owner {
                    catalog.own_sequence(&name, owner)?;
                    return Ok(QueryResult::empty());
                }
                if change.drop {
                    catalog.drop_sequence(&name, change.cascade)?;
                    return Ok(QueryResult::empty());
                }
                let counter = brew_common::sequence::Counter::register(&name.table, change.options);
                catalog.create_sequence(name, counter, change.or_replace, change.if_not_exists)?;
                Ok(QueryResult::empty())
            }
            Bound::Type(change) => {
                let Some(name) = change.name else { return Ok(QueryResult::empty()) };
                let ty = match (change.ty, change.labels) {
                    (Some(ty), _) => ty,
                    // The strings the query answers with, in the order it gives them, with the
                    // nulls left out and a string that comes twice kept at its first place, which
                    // is what the pin makes of `ENUM (SELECT ...)`.
                    (None, Some(mut plan)) => {
                        let (optimize_ns, rewrite_ns) = optimized(&mut plan, &context)?;
                        let facts = context.facts();
                        let under =
                            Under::new(self.budget(), facts, &seams, &session, Rows::ForATable)
                                .after(Planning { parse_ns, bind_ns, rewrite_ns, optimize_ns });
                        let answer = run(sql, &plan, &catalog, cancel, under)?;
                        let mut labels: Vec<String> = Vec::new();
                        let mut seen = BTreeSet::new();
                        for row in answer.rows() {
                            let Some(value) = row.into_iter().next() else { continue };
                            if value.is_null() {
                                continue;
                            }
                            let text = match brew_functions::common::cast::cast_value(
                                &value,
                                &LogicalType::Varchar,
                                false,
                            )? {
                                Value::Varchar(text) => text,
                                other => other.to_string(),
                            };
                            if seen.insert(text.clone()) {
                                labels.push(text);
                            }
                        }
                        LogicalType::Enum(labels.into())
                    }
                    (None, None) => {
                        catalog.drop_type(&name, change.cascade)?;
                        return Ok(QueryResult::empty());
                    }
                };
                catalog.create_type(
                    name,
                    ty,
                    change.uses,
                    change.or_replace,
                    change.if_not_exists,
                )?;
                Ok(QueryResult::empty())
            }
            Bound::Macro(change) => {
                let Some(name) = change.name else { return Ok(QueryResult::empty()) };
                let Some(made) = change.made else {
                    catalog.drop_macro(&name, Some(change.table))?;
                    return Ok(QueryResult::empty());
                };
                catalog.create_macro(made, change.or_replace, change.if_not_exists)?;
                Ok(QueryResult::empty())
            }
            Bound::Trigger(change) => {
                // The file has nowhere to keep one yet, and a trigger that went away on the next
                // open would be worse than none.
                let file = holds_a_file(&self.inner, &catalog, &change.table.catalog);
                match change.trigger {
                    Some(_) if file => {
                        return Err(Error::not_implemented(
                            "CREATE TRIGGER in a database file, which cannot keep one yet",
                        ));
                    }
                    Some(trigger) => {
                        self.altering(&change.table)?;
                        catalog.create_trigger(trigger, change.or_replace, change.quiet)?;
                        self.inner.triggered.store(true, Ordering::Release);
                        self.held(change.table.clone());
                    }
                    None => catalog.drop_trigger(&change.table, &change.name, change.quiet)?,
                }
                Ok(QueryResult::empty())
            }
            Bound::Alter(alter) => {
                let (Some(name), Some(alteration)) = (alter.name, alter.alteration) else {
                    return Ok(QueryResult::empty());
                };
                if holds_a_file(&self.inner, &catalog, &name.catalog) {
                    match &alteration {
                        Alteration::AddColumn { field, .. } => stored(&field.name, &field.ty)?,
                        Alteration::Type { column, ty, .. } => {
                            let table = catalog.table(&name)?;
                            let field = table.columns().get(*column);
                            stored(field.map_or("", |field| &field.name), ty)?;
                        }
                        _ => {}
                    }
                }
                self.altering(&name)?;
                self.held(name.clone());
                let rows = match alter.rewrite {
                    Some(mut plan) => {
                        let (optimize_ns, rewrite_ns) = optimized(&mut plan, &context)?;
                        let facts = context.facts();
                        let under =
                            Under::new(self.budget(), facts, &seams, &session, Rows::ForATable)
                                .after(Planning { parse_ns, bind_ns, rewrite_ns, optimize_ns });
                        Some(run(sql, &plan, &catalog, cancel, under)?.into_chunks())
                    }
                    None => None,
                };
                catalog.alter(&name, alteration, rows, self.inner.pool.threads())?;
                Ok(QueryResult::empty())
            }
            Bound::Index(change) => {
                let mut notices = Vec::new();
                // The native file keeps no keys yet, and an index is kept the way a key is, so one
                // in a database file lasts until it is closed.
                match (change.table, change.index) {
                    (Some(table), Some(index)) => {
                        let name = index.name.clone();
                        if !catalog.create_index(&table, index, change.quiet)? {
                            notices.push(Notice::exists("42P07", "relation", &name));
                        }
                    }
                    _ => {
                        let parts: Vec<&str> = change.name.iter().map(String::as_str).collect();
                        if !catalog.drop_index(&parts, change.quiet)? {
                            let name = parts.last().copied().unwrap_or_default();
                            notices.push(Notice::skipped("index", name));
                        }
                    }
                }
                Ok(QueryResult::empty().noting(notices))
            }
            Bound::Insert(mut insert) => {
                // The source runs to completion before anything is appended, which is not an
                // implementation detail. `INSERT INTO t SELECT * FROM t` reads the table it writes,
                // and a version of this that appended chunk by chunk would either read its own
                // output forever or depend on how the scan holds its chunks.
                let (optimize_ns, rewrite_ns) = optimized(&mut insert.source, &context)?;
                // Same as the create above: rows going into a temporary table are rows the file
                // never sees, and a read only database writes no file at all.
                let writable = self.inner.writable
                    && insert.name.catalog.eq_ignore_ascii_case(DEFAULT_CATALOG)
                    && !self.transacting();
                if let Some(path) = self.inner.path.as_ref().filter(|_| {
                    // A table with a foreign key checks every row against another table, which the
                    // sink does not, so it takes the path through the table. A key of its own the
                    // sink does check, once the rows are in and before the file says so.
                    writable
                        && insert.write == Write::Append
                        && insert.returning.is_none()
                        && insert.checks.is_none()
                        && catalog.table(&insert.name).is_ok_and(|table| table.foreign().is_empty())
                }) {
                    // The sink writes the file, so a checkpoint writing it on a thread lands first.
                    self.land_flight(&mut catalog)?;
                    let target = catalog.table(&insert.name)?;
                    // Rows go from the source to the file without the table being held in memory on
                    // the way, which is the difference between loading a table and having to fit
                    // one in RAM. Either the sink writes a fresh file and renames it over the
                    // database, which is only safe while there is nothing in the database to lose,
                    // or it appends a generation to the file that is already there.
                    //
                    // A load that meets neither takes the in-memory path and reaches the file at
                    // the next checkpoint.
                    //
                    // Asked in this order because the second question opens the file's catalog and
                    // the first two are a `stat` and a count.
                    let alone = !path.exists() && catalog.stored_tables().count() == 1;
                    let empty = target.rows().is_empty();
                    // A table ordered through its parent is put in order by the checkpoint, which
                    // needs the rows in memory and the parent beside them, so it loads the slow way.
                    let ordered =
                        target.clustering().is_none_or(|clustering| clustering.parent().is_none());
                    if empty && ordered && (alone || appendable(path, &catalog, &insert.name)?) {
                        let table = target.name().table.clone();
                        let fields = target.columns().to_vec();
                        // The declaration the target already carries, which is the one the binder
                        // put the sort in for. The rows reaching the sink are in this order and the
                        // file has to say so, because the table is rebound to what the file says as
                        // soon as this returns.
                        let clustering = target.clustering().cloned();
                        let limit = self.inner.memory.limit();
                        let keys = target.guards();
                        let sink = Arc::new(if alone {
                            NativeSink::create(
                                path,
                                target.name().clone(),
                                fields,
                                clustering,
                                limit,
                                keys,
                            )?
                        } else {
                            NativeSink::open(
                                path,
                                target.name().clone(),
                                fields,
                                clustering,
                                limit,
                                keys,
                            )?
                        });
                        cancel.note(&insert.source, &catalog);
                        let query = brew_exec_vectorized::build_measured_into(
                            &insert.source,
                            &crate::system::EngineCatalog(&catalog),
                            cancel,
                            &self.inner.memory,
                            &seams,
                            &session,
                            Arc::<NativeSink>::clone(&sink),
                        )?;
                        let ran = query.run_loading(cancel, &self.inner.pool);
                        drop(query);
                        let repeated = sink.repeated.load(Ordering::Relaxed);
                        drop(sink);
                        match ran {
                            // A repeated key. The path through the table below finds it again and
                            // names the first one in the order the rows came, in the pin's words,
                            // which the sink cannot do without holding the rows. A load that
                            // fails that way pays for reading its source twice.
                            Err(_) if repeated => {}
                            Err(error) => return Err(error),
                            Ok(_) => {
                                // By name out of the file's catalog rather than as the one table
                                // in the file, because after an append it is not the one table in
                                // the file.
                                let reader = crate::persisted_store()
                                    .open_catalog(path, None)?
                                    .table(&table)?;
                                let added = reader.row_count();
                                catalog.table_mut(&insert.name)?.commit_native(reader)?;
                                // The rows are in the file already. What is left is a file the
                                // sink may have written without an anchor, which the checkpoint
                                // puts back, and which costs a new catalog and nothing else.
                                self.unlogged();
                                return QueryResult::changed(added);
                            }
                        }
                    }
                }
                let facts = context.facts();
                // The rows an update or a delete reads are the ones its flag picks, which the
                // source's plan alone does not say.
                let budget = self.budget();
                let changes = matches!(insert.write, Write::Update | Write::Delete);
                if changes {
                    cancel.reads().note_change(&insert.source, &catalog);
                }
                let under = Under::new(budget, facts, &seams, &session, Rows::ForATable)
                    .after(Planning { parse_ns, bind_ns, rewrite_ns, optimize_ns });
                let under = if changes { under.without_reads() } else { under };
                let result = run(sql, &insert.source, &catalog, cancel, under)?;
                let workers = self.inner.pool.threads();
                let chunks = result.into_chunks();
                // A statement that fires a trigger hands it the rows it wrote, and an update the
                // rows it changed as they were, which only the table holds by the time it writes.
                let capture = parameters.capture().cloned();
                let mut before = Vec::new();
                let wanted = insert.returning.is_some() || capture.is_some();
                let place = (cancel, &seams, &session);
                let mut checks = insert.checks.take();
                let (count, written) = match insert.write {
                    Write::Append if insert.conflict.is_some() => {
                        let conflict = insert.conflict.take().expect("asked just above");
                        let name = insert.name.clone();
                        let upsert = (conflict, checks.as_mut());
                        let done = self.upsert(sql, &mut catalog, place, &name, upsert, chunks)?;
                        // Rows it may have changed as well as added, which the commit cannot do
                        // again on a table somebody else changed since.
                        let oid = catalog.table(&name)?.oid();
                        // It looked its keys up in the table, which a serializable transaction
                        // takes as a read of all of it.
                        cancel.reads().note_table(oid);
                        self.wrote(oid, |written, _| written.opaque());
                        done
                    }
                    Write::Append => {
                        if let Some(checks) = checks.as_mut() {
                            self.check(sql, &mut catalog, place, &insert.name, checks, &chunks)?;
                        }
                        foreign::missing(&catalog, &insert.name, &chunks)?;
                        self.refuse_keys_since(&catalog, &insert.name, &chunks)?;
                        let added = chunks.iter().map(Chunk::len).sum();
                        let written = if wanted { chunks.clone() } else { Vec::new() };
                        let name = &insert.name;
                        let fields = catalog.table(name)?.columns();
                        let staged = self
                            .journal()
                            .as_ref()
                            .filter(|_| name.catalog.eq_ignore_ascii_case(DEFAULT_CATALOG))
                            .map(|journal| {
                                journal.encode(&name.schema, &name.table, fields, &chunks)
                            });
                        let noted = self.transacting().then(|| chunks.clone());
                        let table = catalog.table_appending(name)?;
                        table.append_all(chunks, workers)?;
                        if let Some(noted) = noted {
                            self.wrote(table.oid(), |written, _| written.appended(noted));
                        }
                        if let Some(payload) = staged
                            && let Some(journal) = self.journal().as_mut()
                        {
                            journal.stage(payload);
                        }
                        (added, written)
                    }
                    // An update that writes the rows it changed beside the file, which reads those
                    // rows and none of the others. See `Insert::patched`.
                    Write::Update if insert.patched.is_some() => {
                        let targets = insert.patched.clone().unwrap_or_default();
                        let name = &insert.name;
                        let logs = self.journal().as_ref().is_some_and(Journal::logs);
                        let watched = self.transacting() || self.registry().watched();
                        let (_, values, count, flagged, scanned) =
                            split(chunks, false, true, false)?;
                        let table = catalog.table(name)?;
                        // The row numbers are the scan's, so they name the table's rows only when
                        // the scan read every row in order, and the source read only the columns
                        // the update sets, so there is nothing to write the table again from.
                        if scanned != table.rows().len() || !catalog.takes_rows(name) {
                            return Err(Error::internal(
                                "an update read only the columns it sets and cannot write the \
                                 table again",
                            ));
                        }
                        let changed = table.patched_rows(&flagged, &targets, &values)?;
                        if let Some(checks) = checks.as_mut() {
                            self.check(sql, &mut catalog, place, name, checks, &changed)?;
                        }
                        foreign::missing(&catalog, name, &changed)?;
                        let table = catalog.table(name)?;
                        let claim = if watched {
                            self.claim(table, false, (&flagged, scanned), None)?
                        } else {
                            None
                        };
                        let oid = table.oid();
                        let staged = logs.then(|| {
                            let journal = self.journal();
                            journal.as_ref()?.encode_update(
                                &name.schema,
                                &name.table,
                                table.columns(),
                                &flagged,
                                &changed,
                            )
                        });
                        catalog.table_mut(name)?.patch_rows(&flagged, &targets, &changed)?;
                        if let Some(marks) = claim {
                            self.claimed(oid, marks);
                        }
                        self.wrote(oid, |written, _| written.updated(&flagged, &changed));
                        if let Some(record) = staged
                            && let Some(journal) = self.journal().as_mut()
                        {
                            journal.stage(record);
                        }
                        (count, changed)
                    }
                    Write::Update | Write::Delete => {
                        let delete = insert.write == Write::Delete;
                        let plain = catalog.table(&insert.name)?.foreign().is_empty();
                        let logs = self.journal().as_ref().is_some_and(Journal::logs);
                        // Which rows changed is what a transaction claims and what one notes for
                        // its commit, and what a write outside one is checked against theirs by.
                        let watched = self.transacting() || self.registry().watched();
                        let needed =
                            wanted || checks.is_some() || !plain || (logs && !delete) || watched;
                        // A delete from a file nothing points into marks its rows gone beside the
                        // file, which needs their numbers and not the rows that stay, as long as
                        // the scan read every row in order.
                        let width = catalog.table(&insert.name)?.columns().len();
                        let rows = catalog.table(&insert.name)?.rows().len();
                        let whole = chunks.iter().map(Chunk::len).sum::<usize>() == rows;
                        let taken = delete && catalog.takes_rows(&insert.name) && whole;
                        // A delete from any other table nothing points into takes its rows out by
                        // number too, see `Table::remove_rows`, rather than build the table again
                        // from the rows it keeps.
                        let truncated = delete && whole && self.truncating(&insert.name);
                        let removed = delete
                            && !taken
                            && whole
                            && (truncated || !catalog.referenced(&insert.name));
                        // The binder reads only the condition when it expects the rows taken, and
                        // a source without the table's columns has no rows to keep.
                        if !taken && chunks.first().is_some_and(|chunk| chunk.width() <= width) {
                            return Err(Error::internal(
                                "a delete read only its condition and cannot keep the other rows",
                            ));
                        }
                        let (kept, changed, count, flagged, scanned) =
                            split(chunks, delete, needed, !taken && !removed)?;
                        if let Some(checks) = checks.as_mut() {
                            self.check(sql, &mut catalog, place, &insert.name, checks, &changed)?;
                        }
                        if !delete {
                            foreign::missing(&catalog, &insert.name, &changed)?;
                        }
                        if !truncated {
                            foreign::lost(&catalog, &insert.name, &kept)?;
                        }
                        let name = &insert.name;
                        let table = catalog.table(name)?;
                        let claim = if watched {
                            self.claim(table, delete, (&flagged, scanned), None)?
                        } else {
                            None
                        };
                        let (oid, len) = (table.oid(), table.rows().len());
                        // The row numbers are the scan's, so they name the table's rows only when
                        // the scan read every row, in order, which it does as long as it read as
                        // many as the table holds.
                        let staged = logs.then(|| {
                            let journal = self.journal();
                            let journal = journal.as_ref()?;
                            if scanned != table.rows().len() {
                                return None;
                            }
                            if delete {
                                journal.encode_delete(&name.schema, &name.table, &flagged)
                            } else {
                                let fields = table.columns();
                                journal.encode_update(
                                    &name.schema,
                                    &name.table,
                                    fields,
                                    &flagged,
                                    &changed,
                                )
                            }
                        });
                        if capture.is_some() && !delete && scanned == len {
                            before = numbered_rows(catalog.table(name)?, &flagged)?;
                        }
                        // An update keeps every row where it was, which is what lets another
                        // transaction's claim on a row still name it afterwards.
                        let table = catalog.table_mut(name)?;
                        if taken {
                            table.take_rows(&flagged)?;
                        } else if removed {
                            table.remove_rows(&flagged, workers)?;
                        } else if delete {
                            table.replace_all(kept, workers)?;
                        } else {
                            table.update_all(kept, workers)?;
                        }
                        if let Some(marks) = claim {
                            self.claimed(oid, marks);
                        }
                        self.wrote(oid, |written, base| {
                            if scanned != len {
                                written.opaque();
                            } else if delete {
                                written.deleted(&flagged, len, base);
                            } else {
                                written.updated(&flagged, &changed);
                            }
                        });
                        if let Some(record) = staged
                            && let Some(journal) = self.journal().as_mut()
                        {
                            journal.stage(record);
                        }
                        (count, changed)
                    }
                };
                if let Some(capture) = &capture {
                    let width = catalog.table(&insert.name)?.columns().len();
                    let rows = written
                        .iter()
                        .flat_map(|chunk| {
                            (0..chunk.len()).map(move |row| chunk.row(row).take(width).collect())
                        })
                        .collect();
                    if insert.write == Write::Delete {
                        capture.catch(Vec::new(), rows);
                    } else {
                        capture.catch(rows, before);
                    }
                }
                let Some(mut returning) = insert.returning else {
                    return QueryResult::changed(count);
                };
                // The list is a query over the table, so for the length of it the table holds the
                // rows the statement wrote and nothing else, and then gets its own back whether
                // the query ran or not.
                let held = catalog.table_mut(&insert.name)?.stand_in(written, workers)?;
                let answer = (|| {
                    let context = self.optimizer(&catalog)?;
                    brew_logical_planner::optimizer::optimize_with(&mut returning, &context)?;
                    let under = Under::new(
                        self.budget(),
                        context.facts(),
                        &seams,
                        &session,
                        Rows::ForACaller,
                    );
                    let result = run(sql, &returning, &catalog, cancel, under)?;
                    Ok(result.with_origins(returning.origins()))
                })();
                catalog.table_mut(&insert.name)?.put_back(held);
                answer
            }
        }
    }
}

impl Shared {
    /// The name, the columns and the defaults of the table `parts` names, for
    /// [`Connection::load_target`].
    pub(crate) fn load_target(
        &self,
        parts: &[&str],
    ) -> Result<(QualifiedName, Vec<Field>, Vec<Option<String>>)> {
        let catalog = self.read();
        let name = catalog.resolve(parts)?;
        let table = catalog.table(&name)?;
        let fields = table.columns().to_vec();
        let defaults = (0..fields.len()).map(|at| table.default(at).map(str::to_owned)).collect();
        Ok((name, fields, defaults))
    }
}

impl Shared {
    /// Writes the columns `values`, each `rows` long and of the type of its field, into `name`,
    /// for [`Connection::load`]. Inside a transaction the rows go into its own catalog and log
    /// without the writer lock. Outside of one they are committed here.
    pub(crate) fn load(
        &self,
        name: &QualifiedName,
        fields: &[Field],
        values: &[Vec<Value>],
        rows: usize,
    ) -> Result<()> {
        if self.open().as_ref().is_some_and(|open| open.read_only) {
            return Err(Error::transaction(
                "cannot execute COPY FROM in a read-only transaction".to_owned(),
            ));
        }
        let mut chunks = Vec::with_capacity(rows.div_ceil(VECTOR_SIZE));
        let mut start = 0;
        while start < rows {
            let end = (start + VECTOR_SIZE).min(rows);
            let columns = fields
                .iter()
                .zip(values)
                .map(|(field, values)| Vector::from_values(field.ty.clone(), &values[start..end]))
                .collect::<Result<Vec<_>>>()?;
            chunks.push(Chunk::new(columns)?);
            start = end;
        }
        if self.transacting() {
            return self.append_chunks(name, chunks);
        }
        let writing = self.writing();
        let appended = self.append_chunks(name, chunks);
        let settled = self.settle(writing);
        appended.and(settled)
    }
}

impl Shared {
    pub(crate) fn append_chunks(&self, name: &QualifiedName, chunks: Vec<Chunk>) -> Result<()> {
        if chunks.iter().all(Chunk::is_empty) {
            return Ok(());
        }
        let mut catalog = self.write();
        if let Some(held) = catalog.attached(&name.catalog).filter(|held| held.read_only()) {
            return Err(Error::invalid_input(format!(
                "Cannot execute statement of type \"INSERT\" on database \"{}\" which is \
                 attached in read-only mode!",
                held.name()
            )));
        }
        let session = self.session();
        if let Some(mut checks) =
            brew_logical_planner::bind::bind_checks(&catalog, &Parameters::default(), &session, name)?
        {
            let seams = self.inner.settings.seams();
            let scope = self.scope("", Cancel::new());
            let place = (&scope, &seams, &session);
            self.check("", &mut catalog, place, name, &mut checks, &chunks)?;
        }
        foreign::missing(&catalog, name, &chunks)?;
        let fields = catalog.table(name)?.columns();
        let staged = self
            .journal()
            .as_ref()
            .filter(|_| name.catalog.eq_ignore_ascii_case(DEFAULT_CATALOG))
            .map(|journal| journal.encode(&name.schema, &name.table, fields, &chunks));
        let workers = self.inner.pool.threads();
        let noted = self.transacting().then(|| chunks.clone());
        let table = catalog.table_mut(name)?;
        table.append_all(chunks, workers)?;
        if let Some(noted) = noted {
            self.wrote(table.oid(), |written, _| written.appended(noted));
        }
        if let Some(payload) = staged
            && let Some(journal) = self.journal().as_mut()
        {
            journal.stage(payload);
        }
        Ok(())
    }
}

impl Shared {
    /// Refuses rows a write is about to keep when one of them fails a `CHECK` of the table, with
    /// the pin's message for the first constraint, in the order written, that a row fails.
    ///
    /// For the length of the query the table holds just these rows, and it gets its own back
    /// whether the query ran or not.
    pub(crate) fn check(
        &self,
        sql: &str,
        catalog: &mut Catalog,
        (cancel, seams, session): (&crate::query::Query<'_>, &brew_common::seam::Settings, &Session),
        name: &QualifiedName,
        checks: &mut brew_logical_planner::bind::Checks,
        rows: &[Chunk],
    ) -> Result<()> {
        if rows.iter().all(|chunk| chunk.is_empty()) {
            return Ok(());
        }
        let workers = self.inner.pool.threads();
        let before = catalog.table_mut(name)?.stand_in(rows.to_vec(), workers)?;
        let answer = (|| {
            let context = self.optimizer(catalog)?;
            brew_logical_planner::optimizer::optimize_with(&mut checks.plan, &context)?;
            let under =
                Under::new(self.budget(), context.facts(), seams, session, Rows::ForACaller);
            run(sql, &checks.plan, catalog, &cancel.internal(), under)
        })();
        catalog.table_mut(name)?.put_back(before);
        let chunks = answer?.into_chunks();
        for (at, message) in checks.messages.iter().enumerate() {
            let failed = chunks.iter().any(|chunk| {
                (0..chunk.len()).any(|row| chunk.value_at(row, at) == Value::Boolean(true))
            });
            if failed {
                return Err(Error::constraint(message.clone()));
            }
        }
        Ok(())
    }
}

impl Shared {
    /// Writes the rows of an `INSERT` that says what to do with a key the table already holds, and
    /// answers how many rows it inserted or updated and which, the updated ones first, which is the
    /// count and the order the pin gives.
    ///
    /// A `DO UPDATE` works its values out with a plan that reads the table and `excluded`. For the
    /// length of that plan the table holds just the rows that clash and a temporary table holds the
    /// new rows they clash with, one of each per clash and in the same order, so the plan pairs them
    /// by place. Both go back to how they were whether the plan ran or not.
    pub(crate) fn upsert(
        &self,
        sql: &str,
        catalog: &mut Catalog,
        (cancel, seams, session): (&crate::query::Query<'_>, &brew_common::seam::Settings, &Session),
        name: &QualifiedName,
        (conflict, checks): (brew_logical_planner::bind::Conflict, Option<&mut brew_logical_planner::bind::Checks>),
        chunks: Vec<Chunk>,
    ) -> Result<(usize, Vec<Chunk>)> {
        let workers = self.inner.pool.threads();
        let table = catalog.table(name)?;
        let types = table.types();
        let fields = table.columns().to_vec();
        let keys = table.guards();
        let all: Vec<usize> = (0..fields.len()).collect();
        let mut stored = Vec::with_capacity(table.rows().chunk_count());
        for at in 0..table.rows().chunk_count() {
            stored.push(table.rows().read(at, &all)?);
        }
        let mut held = upsert::rows_of(&stored);
        let new = upsert::rows_of(&chunks);
        let arrivals = upsert::arrivals(&keys, conflict.key, &held, &new);
        let mut added = Vec::new();
        let mut clashes = Vec::new();
        for (row, arrival) in new.into_iter().zip(&arrivals) {
            match arrival {
                upsert::Arrival::New => added.push(row),
                upsert::Arrival::Held(at) => clashes.push((*at, row)),
                upsert::Arrival::Dropped => {}
            }
        }
        let mut updated = Vec::new();
        match conflict.action {
            brew_logical_planner::bind::ConflictAction::Nothing => {}
            brew_logical_planner::bind::ConflictAction::Replace(columns) => {
                for (at, row) in clashes {
                    for &column in &columns {
                        held[at][column] = row[column].clone();
                    }
                    updated.push(at);
                }
            }
            brew_logical_planner::bind::ConflictAction::Update { columns, mut plan, generate }
                if !clashes.is_empty() =>
            {
                let matched: Vec<Vec<Value>> =
                    clashes.iter().map(|(at, _)| held[*at].clone()).collect();
                let incoming: Vec<Vec<Value>> =
                    clashes.iter().map(|(_, row)| row.clone()).collect();
                let excluded = QualifiedName::excluded();
                let loose =
                    fields.iter().map(|field| Field { not_null: false, ..field.clone() }).collect();
                catalog.create_table(excluded.clone(), loose)?;
                let answer = (|| {
                    let rows = upsert::chunks_of(&types, &incoming)?;
                    catalog.table_mut(&excluded)?.append_all(rows, workers)?;
                    let rows = upsert::chunks_of(&types, &matched)?;
                    let before = catalog.table_mut(name)?.stand_in(rows, workers)?;
                    let answer = (|| {
                        let context = self.optimizer(catalog)?;
                        brew_logical_planner::optimizer::optimize_with(&mut plan, &context)?;
                        let under = Under::new(
                            self.budget(),
                            context.facts(),
                            seams,
                            session,
                            Rows::ForACaller,
                        );
                        run(sql, &plan, catalog, &cancel.internal(), under)
                    })();
                    catalog.table_mut(name)?.put_back(before);
                    answer
                })();
                catalog.drop_table(&excluded)?;
                let values = upsert::rows_of(&answer?.into_chunks());
                for ((at, _), row) in clashes.iter().zip(&values) {
                    if row.last() != Some(&Value::Boolean(true)) {
                        continue;
                    }
                    for (&column, value) in columns.iter().zip(row) {
                        held[*at][column] = value.clone();
                    }
                    updated.push(*at);
                }
                if let Some(mut generate) = generate.filter(|_| !updated.is_empty()) {
                    let changed: Vec<Vec<Value>> =
                        updated.iter().map(|&at| held[at].clone()).collect();
                    let rows = upsert::chunks_of(&types, &changed)?;
                    let before = catalog.table_mut(name)?.stand_in(rows, workers)?;
                    let answer = (|| {
                        let context = self.optimizer(catalog)?;
                        brew_logical_planner::optimizer::optimize_with(&mut generate, &context)?;
                        let under = Under::new(
                            self.budget(),
                            context.facts(),
                            seams,
                            session,
                            Rows::ForACaller,
                        );
                        run(sql, &generate, catalog, &cancel.internal(), under)
                    })();
                    catalog.table_mut(name)?.put_back(before);
                    let rows = upsert::rows_of(&answer?.into_chunks());
                    for (&at, row) in updated.iter().zip(rows) {
                        held[at] = row;
                    }
                }
            }
            brew_logical_planner::bind::ConflictAction::Update { .. } => {}
        }
        let count = updated.len() + added.len();
        let mut written: Vec<Vec<Value>> = updated.iter().map(|&at| held[at].clone()).collect();
        written.extend(added.iter().cloned());
        let rows = upsert::chunks_of(&types, &written)?;
        if let Some(checks) = checks {
            self.check(sql, catalog, (cancel, seams, session), name, checks, &rows)?;
        }
        foreign::missing(catalog, name, &rows)?;
        let table = catalog.table_mut(name)?;
        if updated.is_empty() {
            table.append_all(upsert::chunks_of(&types, &added)?, workers)?;
        } else {
            held.extend(added);
            table.replace_all(upsert::chunks_of(&types, &held)?, workers)?;
        }
        Ok((count, upsert::chunks_of(&types, &written)?))
    }
}

/// The `CREATE VIEW` half of a statement.
///
/// There is nothing to run. The body was bound by the binder to check that it can be, and what is
/// kept is the text, so this is the two modifiers and a catalog call.
pub(crate) fn create_view(create: brew_logical_planner::bind::CreateView, catalog: &mut Catalog) -> Result<()> {
    if create.if_not_exists && catalog.entry(&create.name).is_ok() {
        return Ok(());
    }
    if create.or_replace && catalog.view(&create.name).is_ok() {
        catalog.drop_view(&create.name)?;
    }
    catalog.create_view(View::new(
        create.name,
        create.sql,
        create.statement,
        create.aliases,
        create.columns,
    ))
}

/// The `CREATE TABLE` half of a statement, which answers how many rows its query wrote, or `None`
/// when there was no query or the table was there already.
#[allow(clippy::too_many_arguments)]
pub(crate) fn create_table(
    sql: &str,
    mut create: brew_logical_planner::bind::CreateTable,
    catalog: &mut Catalog,
    cancel: &crate::query::Query<'_>,
    budget: Budget<'_>,
    context: &brew_logical_planner::optimizer::pass::Context,
    seams: &brew_common::seam::Settings,
    session: &Session,
) -> Result<Option<usize>> {
    if create.if_not_exists && catalog.entry(&create.name).is_ok() {
        return Ok(None);
    }
    // A name something already has is refused before the query runs, as the pin does, so a `CREATE
    // TABLE t AS` over a `t` that is there does not read a billion rows to say so.
    if let Ok(found) = catalog.entry(&create.name) {
        let name = &create.name.table;
        if !create.or_replace {
            return Err(Error::catalog(format!("{found} with name \"{name}\" already exists!"))
                .state(SqlState::DUPLICATE_TABLE)
                .pg(format!("relation \"{name}\" already exists"))
                .unplaced());
        }
        if catalog.table(&create.name).is_err() {
            return Err(Error::catalog(format!(
                "Existing object \"{name}\" is of type {found}, trying to replace with type Table"
            )));
        }
    }
    // The query runs before the old table is dropped, so `CREATE OR REPLACE TABLE t AS SELECT * FROM
    // t` reads the table it is about to replace rather than the empty new one.
    let rows = match &mut create.source {
        Some(plan) => {
            brew_logical_planner::optimizer::optimize_with(plan, context)?;
            let under = Under::new(budget, context.facts(), seams, session, Rows::ForATable);
            Some(run(sql, plan, catalog, cancel, under)?)
        }
        None => None,
    };
    if create.or_replace && catalog.table(&create.name).is_ok() {
        catalog.drop_table(&create.name)?;
    }
    for (sequence, options) in &create.serials {
        let counter = brew_common::sequence::Counter::register(&sequence.table, *options);
        catalog.create_sequence(sequence.clone(), counter, false, false)?;
    }
    catalog.create_table(create.name.clone(), create.columns)?;
    for (sequence, _) in &create.serials {
        catalog.own_sequence(sequence, create.name.clone())?;
    }
    if !create.keys.is_empty() {
        catalog.table_mut(&create.name)?.set_keys(create.keys)?;
    }
    if create.defaults.iter().any(Option::is_some) {
        catalog.table_mut(&create.name)?.set_defaults(create.defaults);
    }
    if create.identities.iter().any(Option::is_some) {
        catalog.table_mut(&create.name)?.set_identities(create.identities);
    }
    if create.types.iter().any(Option::is_some) {
        catalog.table_mut(&create.name)?.set_types(create.types);
    }
    if create.collations.iter().any(Option::is_some) {
        catalog.table_mut(&create.name)?.set_collations(create.collations);
    }
    if !create.sequences.is_empty() {
        catalog.table_mut(&create.name)?.set_sequences(create.sequences);
    }
    if !create.checks.is_empty() {
        catalog.table_mut(&create.name)?.set_checks(create.checks);
    }
    if !create.generated.is_empty() {
        catalog.table_mut(&create.name)?.set_generated(create.generated);
    }
    if !create.order.is_empty() {
        catalog.table_mut(&create.name)?.set_order(create.order);
    }
    if !create.apart.is_empty() {
        catalog.table_mut(&create.name)?.set_apart(create.apart);
    }
    if !create.foreign.is_empty() {
        catalog.table_mut(&create.name)?.set_foreign(create.foreign);
    }
    let Some(rows) = rows else { return Ok(None) };
    let written = rows.len();
    catalog.table_mut(&create.name)?.append_all(rows.into_chunks(), budget.pool.threads())?;
    Ok(Some(written))
}

/// Whether `sql` starts with `PREPARE`, `EXECUTE` or `DEALLOCATE`, which a connection answers
/// itself.
pub(crate) fn names_prepared(sql: &str) -> bool {
    let word = sql.trim_start().split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or("");
    ["prepare", "execute", "deallocate"].iter().any(|keyword| word.eq_ignore_ascii_case(keyword))
}

/// Whether `sql` may hold a `WITH` definition that changes rows, which only the path that may
/// write can run. A guess from the words alone, so a query that only names one of them takes that
/// path too and answers the same there.
pub(crate) fn writes_in_with(sql: &str) -> bool {
    let word = sql.trim_start().split(|c: char| !c.is_ascii_alphabetic()).next().unwrap_or("");
    word.eq_ignore_ascii_case("with")
        && ["insert", "update", "delete"]
            .iter()
            .any(|keyword| sql.to_ascii_lowercase().contains(keyword))
}

/// Whether a statement is one of the types the parser writes in front of a pivot that takes its
/// values from the data, which hold those values as their labels.
pub(crate) fn pivot_type(statement: &dyn SqlStatement) -> bool {
    statement.downcast_ref::<TypeStatement>().is_some_and(|ty| {
        ty.ast.name_text(ty.ast.types[ty.user_type as usize].name).starts_with("__pivot_enum_")
    })
}

/// Whether a statement may pivot, which needs the path that may write, since a pivot that takes its
/// values from the data makes the type it reads them from before it runs.
pub(crate) fn mentions_pivot(sql: &str) -> bool {
    sql.to_ascii_lowercase().contains("pivot")
}

/// The data changing `WITH` definitions of `stmts` that have not run yet, in the
/// order they were written, which is the order they run in.
pub(crate) fn unwritten_definitions(
    stmts: &[Box<dyn SqlStatement>],
    parameters: &Parameters,
) -> Vec<u32> {
    let [statement] = stmts else { return Vec::new() };
    let (ast, query) = if let Some(s) = statement.downcast_ref::<SelectStatement>() {
        (&s.ast, s.query)
    } else if let Some(s) = statement.downcast_ref::<InsertStatement>() {
        (&s.ast, s.ast.inserts[s.insert as usize].source)
    } else if let Some(s) = statement.downcast_ref::<UpdateStatement>() {
        (&s.ast, s.ast.inserts[s.update as usize].source)
    } else if let Some(s) = statement.downcast_ref::<DeleteStatement>() {
        (&s.ast, s.ast.inserts[s.delete as usize].source)
    } else {
        return Vec::new();
    };
    // `INSERT ... DEFAULT VALUES` has no source.
    if query == brew_parser::NONE {
        return Vec::new();
    }
    ast.cte_list(ast.query(query).ctes)
        .iter()
        .copied()
        .filter(|&cte| ast.cte(cte).dml.is_some() && parameters.written(cte).is_none())
        .collect()
}
