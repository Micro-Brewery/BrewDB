//! Statement dispatch, DDL/DML execution, COPY, PRAGMA, and script execution.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::{Arc, PoisonError};
use std::time::Instant;

use brew_catalog::{Alteration, Catalog, DEFAULT_CATALOG, Entry, QualifiedName, View, same_name};
use brew_common::{Error, Field, LogicalType, Result, Session, SqlState, Value};
use brew_logical_planner::bind::{Bound, Parameters, Write, missing_relation};
use brew_parser::ast;
use brew_parser::statement::{
    DeleteStatement, InsertStatement, SelectStatement, SqlStatement, StatementKind, TypeStatement,
    UpdateStatement,
};
use brew_storage::WriteGuard;
use brew_vector::Chunk;

use crate::journal::Journal;
use crate::result::{Notice, QueryResult};
use crate::state::DatabaseState;
use crate::txn::Open;
use crate::{foreign, upsert};

use crate::database::*;
use crate::execution::{
    Budget, Noted, Planning, Rows, Under, asked_for_mirrors, explain_codegen, is_explain, run,
};
use crate::persistence::{
    Upkeep, appendable, attach_database, holds_a_file, index, numbered_rows, persist, persist_main,
    replayable, seal, sketch, split, stored, vacuum_main, written_database,
};
use crate::query::{
    kept, optimized, parse_client_statements, parse_statements, plain_parameters_for,
    single_statement, timed,
};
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
            if let Some(answer) = self.cached_cask_aggregate(sql, cancel)? {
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
                && let Some(answer) = self.run_short(
                    &brew_logical_planner::direct::Short::written(
                        &stmts,
                        session.semantics().identifier_compare(),
                    ),
                    brew_logical_planner::direct::Given::Positional(&[]),
                    sql,
                    cancel,
                )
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
            let shared = self.fresh_statement();
            shared.execute(statement, &shared.scope(statement, shared.restart(cancel)))?;
        }
        let shared = self.fresh_statement();
        last(&shared, final_statement, &shared.scope(final_statement, shared.restart(cancel)))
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
        // Planning EXPLAIN must precede DML CTEs, triggers and transaction setup.
        if let [stmt] = stmts
            && let Some(s) = stmt.downcast_ref::<InsertStatement>()
            && s.ast.insert(s.insert).explain == Some(false)
        {
            let state = self.read();
            let session = cancel.session(self.session());
            let Bound::Insert(mut insert) =
                self.bind_sql_statement(stmt.as_ref(), &state, parameters, &session)?
            else {
                return Err(Error::internal("expected INSERT for EXPLAIN"));
            };
            optimized(&mut insert.source, &self.optimizer(&state)?)?;
            let physical =
                brew_physical_planner::plan_physical(&insert.source, insert.source.root())?;
            return crate::execution::explanation("physical_plan", physical.explain(), &session);
        }
        let unwritten = unwritten_definitions(stmts, parameters);
        if !unwritten.is_empty() {
            return self.execute_written(stmts, sql, parameters, cancel, parse_ns, &unwritten);
        }
        if self.instance.triggered.load(Ordering::Acquire)
            && let Some(fired) = self.fired(stmts)?
        {
            return self.atomically(|| {
                self.run_triggered(stmts, sql, parameters, cancel, parse_ns, fired)
            });
        }
        if let [stmt] = stmts
            && let Some(s) = stmt.downcast_ref::<InsertStatement>()
            && s.has_returning()
            && s.ast.insert(s.insert).conflict.is_some()
        {
            return self
                .atomically(|| self.execute_unfired(stmts, sql, parameters, cancel, parse_ns));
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
            let state = self.read();
            let snapshot = self.config_snapshot();
            let catalog = snapshot.names(&state.catalog);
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
                let state = self.read();
                for held in state.catalog.sequences() {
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
                .get_or_insert_with(|| Instant::now() + self.config_snapshot().lock_timeout());
            if !self.instance.registry.wait_for(holder, deadline) {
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
        let state = self.read();
        let snapshot = self.config_snapshot();
        let catalog = snapshot.names(&state.catalog);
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
        let fields = self.read().catalog.table(&trigger.table)?.columns().to_vec();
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
                brew_logical_planner::bind::Written {
                    rows: vec![Vec::new(); changed],
                    ..Default::default()
                }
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
            let moved = self.read().catalog.sequences().any(|held| held.counter().moved());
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
        if matches!(
            stmts,
            [stmt] if matches!(stmt.kind(), StatementKind::Select | StatementKind::Explain)
        ) {
            return self.read_mirrored(stmts, sql, parameters, cancel, parse_ns, mirror, noted);
        }
        let stmt = single_statement(stmts)?;
        let seams = self.seams(sql)?;
        let mut state = self.write();
        let context = self.optimizer(&state)?;
        let session = cancel.session(self.session());
        let outlined = mirror && self.config_snapshot().open.parquet_mirror();
        // A prepared statement keeps its plan under the names it resolved and the settings it was
        // bound with, and sets the values of the next execution into it.
        let kept = parameters.kept();
        let search_path = brew_catalog::SearchPath::of(&session);
        let at = (
            brew_catalog::NameResolver::new(&state.catalog, search_path).naming(),
            self.revision(),
        );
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
            if outlined {
                self.bind_sql_statement_outlined(stmt, &state, parameters, &session)
            } else {
                self.bind_sql_statement(stmt, &state, parameters, &session)
            }
        })?;
        noted.bind_ns = bind_ns;
        if mirror {
            let wanted = self.wanted_mirrors(&bound);
            if !wanted.is_empty() || (outlined && asked_for_mirrors(&bound)) {
                // See `query_mirrored`: the plan bound against the file holds its footer.
                drop(bound);
                drop(state);
                self.mirror(&wanted);
                return self
                    .execute_mirrored(stmts, sql, parameters, cancel, parse_ns, false, noted);
            }
        }
        if let (Some(kept), Bound::Query(plan)) = (kept, &mut bound)
            && !is_explain(plan)
        {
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
            && let Some(held) = state.catalog.attached(database).filter(|held| held.read_only())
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
                brew_catalog::NameResolver::new(&state.catalog, search_path).default_catalog()
            )));
        }
        // A plain append, an update and a delete have log records, staged once the rows are in,
        // and so does a schema change replay can run again from its text, staged once it is done.
        // Every other change checkpoints when it commits.
        // The replay runs the text in a DuckDB session, so a PostgreSQL statement checkpoints.
        let ddl = parameters.is_empty()
            && session.postgres().is_none()
            && replayable(&bound, search_path);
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
                // A query only reads the state from here, so other sessions read it while the
                // query runs, and a writer waits for the query as it waits for any other reader.
                let state = WriteGuard::downgrade(state);
                let (optimize_ns, rewrite_ns) = optimized(&mut plan, &context)?;
                if cancel.is_top_level() && parameters.is_empty() {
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
                        cancel,
                        &session,
                        self.qc_options(),
                    )?
                } else if parameters.is_empty() {
                    self.answer(sql, &plan, &state, cancel, under)?
                } else {
                    run(sql, &plan, &state, cancel, under)?
                };
                Ok(result.with_origins(plan.origins()))
            }
            Bound::Vacuum(vacuum) => {
                if vacuum.outside_transaction && self.transacting() {
                    return Err(Error::transaction("VACUUM cannot run inside a transaction block")
                        .state(SqlState::ACTIVE_SQL_TRANSACTION)
                        .unplaced());
                }
                drop(state);
                if vacuum.vacuum
                    && !self.transacting()
                    && let Some(path) =
                        self.instance.path.as_ref().filter(|_| self.instance.writable)
                {
                    let mut state = self.committed();
                    vacuum_main(
                        path,
                        &mut state,
                        &self.instance.pages,
                        &mut self.committed_journal(),
                        &Upkeep::of(&self.config_snapshot()),
                    )?;
                    let links = self.config_snapshot().links();
                    sketch(path, &mut state, &self.instance.pages, |state| {
                        index(path, state, &links, &self.instance.pages, None)?;
                        seal(path, state, &self.instance.pages)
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
                // `COPY ... TO` only reads the state, matching `Bound::Query` and `Bound::Explain`.
                let state = WriteGuard::downgrade(state);
                let (optimize_ns, rewrite_ns) = optimized(&mut copy.plan, &context)?;
                let budget = self.budget();
                let under = Under::new(budget, context.facts(), &seams, &session, Rows::ForACaller)
                    .after(Planning { parse_ns, bind_ns, rewrite_ns, optimize_ns });
                crate::export::write(
                    copy.target.as_ref(),
                    self.budget().pool.threads(),
                    cancel,
                    || {
                        let result = run(sql, &copy.plan, &state, &cancel.internal(), under);
                        drop(state);
                        result
                    },
                )
            }
            Bound::Setting(setting)
                if setting.pragma && setting.name.eq_ignore_ascii_case("device_card_refresh") =>
            {
                // The card goes into the file, which a checkpoint in flight may be writing.
                drop(state);
                self.land_flight(&mut self.committed())?;
                self.refresh_device_card()?;
                Ok(QueryResult::empty())
            }
            Bound::Call(call) => {
                self.instance.settings.call(&call)?;
                self.instance.settings_revision.fetch_add(1, Ordering::Relaxed);
                Ok(QueryResult::empty())
            }
            Bound::Setting(setting) if setting.pragma => {
                let warnings = self.config_snapshot().config.text("warnings_as_errors")? == "true";
                if let Some((name, value)) =
                    brew_functions::config::toggle(warnings, &setting.name)?
                {
                    let mut local = self.conn.local.lock().unwrap_or_else(PoisonError::into_inner);
                    self.instance.settings.apply_from(
                        &mut local,
                        &self.instance.memory,
                        &self.instance.pool,
                        &mut state,
                        name,
                        ast::Scope::Unwritten,
                        Some(&Value::Varchar(value.to_string())),
                    )?;
                }
                self.instance.settings_revision.fetch_add(1, Ordering::Relaxed);
                Ok(QueryResult::empty())
            }
            Bound::Setting(setting) => {
                let value = setting.value.as_ref();
                let mut local = self.conn.local.lock().unwrap_or_else(PoisonError::into_inner);
                self.instance.settings.apply_from(
                    &mut local,
                    &self.instance.memory,
                    &self.instance.pool,
                    &mut state,
                    &setting.name,
                    setting.scope,
                    value,
                )?;
                self.instance.settings_revision.fetch_add(1, Ordering::Relaxed);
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
                        let result = run(sql, &plan, &state, &cancel.internal(), under)?;
                        let value =
                            if result.is_empty() { Value::Null } else { result.value_at(0, 0) };
                        Some((value, result.column_type(0)))
                    }
                };
                let mut local = self.conn.local.lock().unwrap_or_else(PoisonError::into_inner);
                self.instance.settings.set_variable(&mut local, &name, value);
                self.instance.settings_revision.fetch_add(1, Ordering::Relaxed);
                Ok(QueryResult::empty())
            }
            Bound::Transaction(kind) => {
                drop(state);
                self.transaction(kind, cancel)
            }
            Bound::Checkpoint(name) => {
                // A read only database answers this the way the pinned DuckDB does, which is by
                // succeeding and writing nothing. It is not an error there and it is not one here.
                if let Some(name) = name.filter(|name| !name.eq_ignore_ascii_case(DEFAULT_CATALOG))
                {
                    let Some(database) =
                        state.catalog.attached(&name).filter(|held| !held.internal())
                    else {
                        return Err(Error::binder(format!("Database \"{name}\" not found")));
                    };
                    let file = database.path().filter(|_| !database.read_only()).map(PathBuf::from);
                    let name = database.name().to_string();
                    if let Some(path) = file {
                        persist(&path, &mut state, &self.instance.pages, &name)?;
                    }
                    return Ok(QueryResult::empty());
                }
                // What a transaction changed is not committed, so it is not what the file gets, and
                // the pin refuses rather than write the file without it.
                if self.transacting() && self.changed_locally(&state) {
                    return Err(Error::transaction(
                        "Cannot CHECKPOINT: the current transaction has transaction local changes",
                    ));
                }
                drop(state);
                let mut state = self.committed();
                if let Some(path) = self.instance.path.as_ref().filter(|_| self.instance.writable) {
                    persist_main(
                        path,
                        &mut state,
                        &self.instance.pages,
                        &mut self.committed_journal(),
                        false,
                        &Upkeep::of(&self.config_snapshot()),
                    )?;
                    let links = self.config_snapshot().links();
                    sketch(path, &mut state, &self.instance.pages, |state| {
                        index(path, state, &links, &self.instance.pages, None)?;
                        seal(path, state, &self.instance.pages)
                    })?;
                }
                Ok(QueryResult::empty())
            }
            Bound::Attach(attach) => {
                attach_database(attach, &mut state, &self.instance.pages, search_path)?;
                Ok(QueryResult::empty())
            }
            Bound::Detach { name, if_exists } => {
                let Some(database) = state.catalog.attached(&name).filter(|held| !held.internal())
                else {
                    if if_exists {
                        return Ok(QueryResult::empty());
                    }
                    state.detach(&name, search_path)?;
                    self.refresh_search(&state.catalog)?;
                    return Ok(QueryResult::empty());
                };
                let file = database.path().filter(|_| !database.read_only()).map(PathBuf::from);
                let name = database.name().to_string();
                // Written before it goes, and not when it is the default database, which the
                // detach below refuses.
                if let Some(path) = file.filter(|_| {
                    !name.eq_ignore_ascii_case(
                        brew_catalog::NameResolver::new(&state.catalog, search_path)
                            .default_catalog(),
                    )
                }) {
                    persist(&path, &mut state, &self.instance.pages, &name)?;
                }
                state.detach(&name, search_path)?;
                self.refresh_search(&state.catalog)?;
                Ok(QueryResult::empty())
            }
            Bound::CreateTable(mut create) => {
                if holds_a_file(&self.instance, &state.catalog, &create.name.catalog) {
                    for field in &create.columns {
                        stored(&field.name, &field.ty)?;
                    }
                }
                let writable = self.instance.writable
                    && create.name.catalog.eq_ignore_ascii_case(DEFAULT_CATALOG)
                    && !self.transacting();
                if let Some(path) = self.instance.path.as_ref().filter(|_| writable) {
                    // The sink writes the file, so a checkpoint writing it on a thread lands first.
                    self.land_flight(&mut state)?;
                    let fresh =
                        create.source.is_some() && state.catalog.table(&create.name).is_err();
                    let alone = fresh
                        && !path.exists()
                        && state
                            .catalog
                            .stored_tables()
                            .filter(|t| state.row_storage_by_oid(t.oid()).is_some())
                            .count()
                            == 0;
                    if fresh && (alone || appendable(path, &state, &create.name)?) {
                        let plan = create.source.as_mut().expect("a source, asked for above");
                        brew_logical_planner::optimizer::optimize_with(plan, &context)?;
                        let table = create.name.table.clone();
                        let pending = brew_catalog::TableMeta::new(
                            create.name.clone(),
                            create.columns.clone(),
                        )?;
                        let target = brew_logical_planner::InsertTarget {
                            name: create.name.clone(),
                            oid: pending.oid(),
                            fields: create.columns.as_slice().into(),
                        };
                        let (load, sink) = crate::insert::ParallelWrite::load(
                            path,
                            &target,
                            None,
                            &[],
                            self.budget().memory,
                            alone,
                        )?;
                        drop(state);
                        let reading = self.read();
                        #[cfg(test)]
                        if let Some(told) = self.instance.loading.lock().unwrap().take() {
                            let _ = told.send(());
                        }
                        cancel.note(plan, &reading.catalog);
                        let resolver: &DatabaseState = &reading;
                        let query = brew_exec_vectorized::build_measured_into(
                            plan,
                            &resolver,
                            cancel,
                            self.budget().memory,
                            &seams,
                            &session,
                            sink.clone(),
                        )?;
                        query.run_loading(cancel, self.budget().pool)?;
                        drop(query);
                        drop(reading);
                        load.publish(
                            &sink,
                            &brew_storage::engine::WriteContext {
                                rows: sink.received(),
                                max_threads: self.budget().pool.threads(),
                                cancel,
                            },
                        )?;
                        let reader =
                            crate::persisted_store().open_catalog(path, None)?.table(&table)?;
                        let mut state = self.write();
                        state.create_table(create.name.clone(), create.columns)?;
                        state.row_storage_mut(&create.name)?.commit_snapshot(reader)?;
                        let written = state.row_storage(&create.name)?.rows().len();
                        return QueryResult::created(Some(written));
                    }
                }
                let name = create.name.clone();
                let skipped = create.if_not_exists && state.catalog.entry(&name).is_ok();
                self.creating(&name)?;
                let written = create_table(
                    sql,
                    create,
                    &mut state,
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
                create_view(create, &mut state.catalog)?;
                self.stage_ddl(ddl, sql);
                Ok(QueryResult::empty())
            }
            Bound::DropTable(drop) => {
                for name in &drop.names {
                    if state.catalog.entry(name).is_ok_and(|found| found == drop.kind) {
                        state.catalog.trigger_dependents(name, drop.cascade)?;
                    }
                    match drop.kind {
                        Entry::Table => state.drop_table(name)?,
                        Entry::View => state.catalog.drop_view(name)?,
                    }
                }
                self.stage_ddl(ddl, sql);
                let kind = if drop.kind == Entry::View { "view" } else { "table" };
                let notices = drop.missing.iter().map(|name| Notice::skipped(kind, name)).collect();
                Ok(QueryResult::empty().noting(notices))
            }
            Bound::Schema(change) => {
                let there = state.catalog.has_schema(&change.catalog, &change.name);
                if change.drop {
                    if there || !change.quiet {
                        state.drop_schema(&change.catalog, &change.name, change.cascade)?;
                        self.refresh_search(&state.catalog)?;
                        return Ok(QueryResult::empty());
                    }
                    let skipped = Notice::skipped("schema", &change.name);
                    return Ok(QueryResult::empty().noting(vec![skipped]));
                }
                if there && change.quiet {
                    let skipped = Notice::exists("42P06", "schema", &change.name);
                    return Ok(QueryResult::empty().noting(vec![skipped]));
                }
                if holds_a_file(&self.instance, &state.catalog, &change.catalog) {
                    return Err(Error::not_implemented(
                        "CREATE SCHEMA in a database file, which holds only the main schema so far",
                    ));
                }
                if there && change.or_replace {
                    state.drop_schema(&change.catalog, &change.name, false)?;
                    self.refresh_search(&state.catalog)?;
                }
                state.catalog.create_schema(&change.catalog, &change.name)?;
                Ok(QueryResult::empty())
            }
            Bound::Sequence(change) => {
                let Some(name) = change.name else {
                    let skipped = change.missing.map(|name| Notice::skipped("sequence", &name));
                    return Ok(QueryResult::empty().noting(skipped.into_iter().collect()));
                };
                if let Some(owner) = change.owner {
                    state.catalog.own_sequence(&name, owner)?;
                    return Ok(QueryResult::empty());
                }
                if change.drop {
                    state.drop_sequence(&name, change.cascade)?;
                    return Ok(QueryResult::empty());
                }
                let counter = brew_common::sequence::Counter::register(&name.table, change.options);
                state.catalog.create_sequence(
                    name,
                    counter,
                    change.or_replace,
                    change.if_not_exists,
                )?;
                Ok(QueryResult::empty())
            }
            Bound::Type(change) => {
                let Some(name) = change.name else { return Ok(QueryResult::empty()) };
                let ty = match (change.ty, change.labels) {
                    (Some(ty), _) => ty,
                    (None, Some(mut plan)) => {
                        let (optimize_ns, rewrite_ns) = optimized(&mut plan, &context)?;
                        let facts = context.facts();
                        let under =
                            Under::new(self.budget(), facts, &seams, &session, Rows::ForATable)
                                .after(Planning { parse_ns, bind_ns, rewrite_ns, optimize_ns });
                        let answer = run(sql, &plan, &state, cancel, under)?;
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
                        state.catalog.drop_type(&name, change.cascade)?;
                        return Ok(QueryResult::empty());
                    }
                };
                state.catalog.create_type(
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
                    state.catalog.drop_macro(&name, Some(change.table))?;
                    return Ok(QueryResult::empty());
                };
                state.catalog.create_macro(made, change.or_replace, change.if_not_exists)?;
                Ok(QueryResult::empty())
            }
            Bound::Trigger(change) => {
                let file = holds_a_file(&self.instance, &state.catalog, &change.table.catalog);
                match change.trigger {
                    Some(_) if file => {
                        return Err(Error::not_implemented(
                            "CREATE TRIGGER in a database file, which cannot keep one yet",
                        ));
                    }
                    Some(trigger) => {
                        self.altering(&change.table)?;
                        state.catalog.create_trigger(trigger, change.or_replace, change.quiet)?;
                        self.instance.triggered.store(true, Ordering::Release);
                        self.held(change.table.clone());
                    }
                    None => {
                        state.catalog.drop_trigger(&change.table, &change.name, change.quiet)?
                    }
                }
                Ok(QueryResult::empty())
            }
            Bound::Alter(alter) => {
                let (Some(name), Some(alteration)) = (alter.name, alter.alteration) else {
                    return Ok(QueryResult::empty());
                };
                if holds_a_file(&self.instance, &state.catalog, &name.catalog) {
                    match &alteration {
                        Alteration::AddColumn { field, .. } => stored(&field.name, &field.ty)?,
                        Alteration::Type { column, ty, .. } => {
                            let table = state.catalog.table(&name)?;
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
                        Some(run(sql, &plan, &state, cancel, under)?.into_chunks())
                    }
                    None => None,
                };
                state.alter(&name, alteration, rows, self.budget().pool.threads())?;
                Ok(QueryResult::empty())
            }
            Bound::Index(change) => {
                let mut notices = Vec::new();
                use brew_logical_planner::bind::IndexChange;
                match change {
                    IndexChange::Create { table, index, quiet } => {
                        let name = index.name.clone();
                        if !state.create_index(&table, index, quiet)? {
                            notices.push(Notice::exists("42P07", "relation", &name));
                        }
                    }
                    IndexChange::Drop(name) => {
                        state.drop_index(&[&name.catalog, &name.schema, &name.table], false)?;
                    }
                    IndexChange::Missing(name) => notices.push(Notice::skipped("index", &name)),
                }
                Ok(QueryResult::empty().noting(notices))
            }
            Bound::Insert(mut insert) => {
                let (optimize_ns, rewrite_ns) = optimized(&mut insert.source, &context)?;
                let analyze = stmt
                    .downcast_ref::<InsertStatement>()
                    .is_some_and(|s| s.ast.insert(s.insert).explain == Some(true));
                let workers = self.budget().pool.threads();
                let capture = parameters.capture().cloned();
                let mut before = Vec::new();
                let wanted = insert.returning.is_some() || capture.is_some();
                let place = (cancel, &seams, &session);
                let mut checks = insert.checks.take();
                let changes = || {
                    cancel.reads().note_change(&insert.source, &state.catalog);
                    let under = Under::new(
                        self.budget(),
                        context.facts(),
                        &seams,
                        &session,
                        Rows::ForATable,
                    )
                    .after(Planning { parse_ns, bind_ns, rewrite_ns, optimize_ns })
                    .without_reads();
                    run(sql, &insert.source, &state, cancel, under).map(QueryResult::into_chunks)
                };
                let mut projected = None;
                let mut measured = None;
                let mut explained = None;
                let (count, written) = match insert.write {
                    Write::Append => {
                        let mut env = crate::insert::InsertOperation {
                            shared: self,
                            state: &mut state,
                            name: &insert.name,
                            returning: if insert.conflict.is_none() {
                                insert.returning.as_deref_mut()
                            } else {
                                None
                            },
                            projected: None,
                            checks: checks.as_mut(),
                            sql,
                            query: cancel,
                            expressions: Some((&seams, &session)),
                        };
                        let mut done =
                            env.execute(&insert.source, insert.conflict.take(), wanted, analyze)?;
                        done.metrics.timing.parse_ns = parse_ns;
                        done.metrics.timing.bind_ns = bind_ns;
                        done.metrics.timing.rewrite_ns = rewrite_ns;
                        done.metrics.timing.optimize_ns = optimize_ns;
                        done.metrics.timing.total_ns +=
                            parse_ns + bind_ns + rewrite_ns + optimize_ns;
                        projected = env.projected;
                        measured = Some(done.metrics);
                        explained = done.explained;
                        (done.outcome.count, done.outcome.written)
                    }
                    Write::Update if insert.patched.is_some() => {
                        let chunks = changes()?;
                        let targets = insert.patched.clone().unwrap_or_default();
                        let name = &insert.name;
                        let logs = self.journal().as_ref().is_some_and(Journal::logs);
                        let watched = self.transacting() || self.registry().watched();
                        let (_, values, count, flagged, scanned) =
                            split(chunks, false, true, false)?;
                        let (_, storage) = state.table_and_storage(name)?;
                        if scanned != storage.rows().len() || !state.takes_rows(name) {
                            return Err(Error::internal(
                                "an update read only the columns it sets and cannot write the \
                                 table again",
                            ));
                        }
                        let changed = storage.patched_rows(&flagged, &targets, &values)?;
                        if let Some(checks) = checks.as_mut() {
                            self.check(sql, &mut state, place, name, checks, &changed)?;
                        }
                        foreign::missing(&state, name, &changed)?;
                        let (table, storage) = state.table_and_storage(name)?;
                        let claim = if watched {
                            self.claim(table, storage, false, (&flagged, scanned), None)?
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
                        state.row_storage_mut(name)?.patch_rows(&flagged, &targets, &changed)?;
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
                        let chunks = changes()?;
                        let delete = insert.write == Write::Delete;
                        let plain = state.catalog.table(&insert.name)?.foreign().is_empty();
                        let logs = self.journal().as_ref().is_some_and(Journal::logs);
                        let watched = self.transacting() || self.registry().watched();
                        let needed =
                            wanted || checks.is_some() || !plain || (logs && !delete) || watched;
                        let (meta, storage) = state.table_and_storage(&insert.name)?;
                        let width = meta.columns().len();
                        let rows = storage.rows().len();
                        let whole = chunks.iter().map(Chunk::len).sum::<usize>() == rows;
                        let taken = delete && state.takes_rows(&insert.name) && whole;
                        let truncated = delete && whole && self.truncating(&insert.name);
                        let removed = delete
                            && !taken
                            && whole
                            && (truncated || !state.catalog.referenced(&insert.name));
                        if !taken && chunks.first().is_some_and(|chunk| chunk.width() <= width) {
                            return Err(Error::internal(
                                "a delete read only its condition and cannot keep the other rows",
                            ));
                        }
                        let (kept, changed, count, flagged, scanned) =
                            split(chunks, delete, needed, !taken && !removed)?;
                        if let Some(checks) = checks.as_mut() {
                            self.check(sql, &mut state, place, &insert.name, checks, &changed)?;
                        }
                        if !delete {
                            foreign::missing(&state, &insert.name, &changed)?;
                        }
                        if !truncated {
                            foreign::lost(&state, &insert.name, &kept)?;
                        }
                        let name = &insert.name;
                        let (table, storage) = state.table_and_storage(name)?;
                        let claim = if watched {
                            self.claim(table, storage, delete, (&flagged, scanned), None)?
                        } else {
                            None
                        };
                        let (oid, len) = (table.oid(), storage.rows().len());
                        let staged = logs.then(|| {
                            let journal = self.journal();
                            let journal = journal.as_ref()?;
                            if scanned != storage.rows().len() {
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
                            before = numbered_rows(storage, &flagged)?;
                        }
                        let (_, storage) = state.table_mut(name)?;
                        if taken {
                            storage.take_rows(&flagged)?;
                        } else if removed {
                            storage.remove_rows(&flagged, workers)?;
                        } else if delete {
                            storage.replace_all(kept, workers)?;
                        } else {
                            storage.update_all(kept, workers)?;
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
                    let width = state.catalog.table(&insert.name)?.columns().len();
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
                let mut result = match (projected, insert.returning) {
                    (Some(result), _) => result,
                    (None, Some(mut plan)) => self.project_returning(
                        sql,
                        &state,
                        place,
                        &insert.name,
                        written,
                        &mut plan,
                    )?,
                    (None, None) => QueryResult::changed(count)?,
                };
                if let Some(plan) = explained {
                    result = crate::execution::explanation(
                        "analyzed_plan",
                        format!("{plan}\nInserted rows: {count}"),
                        &session,
                    )?;
                }
                if let Some(metrics) = measured {
                    brew_common::metrics::remember(&metrics);
                    result = result.measured(metrics);
                }
                Ok(result)
            }
        }
    }
}

impl Shared {
    pub(crate) fn project_returning(
        &self,
        sql: &str,
        state: &DatabaseState,
        (cancel, seams, session): (
            &crate::query::Query<'_>,
            &brew_common::seam::Settings,
            &Session,
        ),
        name: &QualifiedName,
        written: Vec<Chunk>,
        returning: &mut brew_logical_planner::Plan,
    ) -> Result<QueryResult> {
        let preview = self.preview(state, name, written)?;
        let context = self.optimizer(&preview)?;
        brew_logical_planner::optimizer::optimize_with(returning, &context)?;
        let under = Under::new(self.budget(), context.facts(), seams, session, Rows::ForACaller);
        Ok(run(sql, returning, &preview, cancel, under)?.with_origins(returning.origins()))
    }

    // Restrict scans of the target to this statement's candidate rows. The catalog
    // and all other tables remain visible, including for extension-backed targets.
    fn preview(
        &self,
        state: &DatabaseState,
        name: &QualifiedName,
        rows: Vec<Chunk>,
    ) -> Result<DatabaseState> {
        let mut preview = state.clone();
        let table = state.catalog.table(name)?;
        let mut storage = crate::persisted_store().create_table(
            &name.catalog,
            &name.schema,
            &name.table,
            table.columns().to_vec(),
        )?;
        let local = Arc::get_mut(&mut storage)
            .and_then(brew_storage::engine::TableStorage::row_storage_mut)
            .ok_or_else(|| Error::internal("missing temporary storage for DML"))?;
        local.append_all(rows, self.budget().pool.threads())?;
        preview.tables.insert(table.oid(), storage);
        Ok(preview)
    }

    pub(crate) fn check(
        &self,
        sql: &str,
        state: &mut DatabaseState,
        (cancel, seams, session): (
            &crate::query::Query<'_>,
            &brew_common::seam::Settings,
            &Session,
        ),
        name: &QualifiedName,
        checks: &mut brew_logical_planner::bind::Checks,
        rows: &[Chunk],
    ) -> Result<()> {
        if rows.iter().all(|chunk| chunk.is_empty()) {
            return Ok(());
        }
        let preview = self.preview(state, name, rows.to_vec())?;
        let answer = (|| {
            let context = self.optimizer(&preview)?;
            brew_logical_planner::optimizer::optimize_with(&mut checks.plan, &context)?;
            let under =
                Under::new(self.budget(), context.facts(), seams, session, Rows::ForACaller);
            run(sql, &checks.plan, &preview, &cancel.internal(), under)
        })();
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
    pub(crate) fn upsert(
        &self,
        sql: &str,
        state: &mut DatabaseState,
        (cancel, seams, session): (
            &crate::query::Query<'_>,
            &brew_common::seam::Settings,
            &Session,
        ),
        name: &QualifiedName,
        (conflict, checks): (
            brew_logical_planner::bind::Conflict,
            Option<&mut brew_logical_planner::bind::Checks>,
        ),
        mut batch: crate::insert::InsertBatch,
    ) -> Result<(usize, Vec<Chunk>)> {
        let workers = self.budget().pool.threads();
        let (table, storage) = state.table_and_storage(name)?;
        let types = table.types();
        let fields = table.columns().to_vec();
        let keys = table.guards();
        let all: Vec<usize> = (0..fields.len()).collect();
        let mut stored = Vec::with_capacity(storage.rows().chunk_count());
        for at in 0..storage.rows().chunk_count() {
            stored.push(storage.rows().read(at, &all)?);
        }
        let mut held = upsert::rows_of(&stored);
        let new = upsert::rows_of(&batch.chunks);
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
                let mut preview =
                    self.preview(state, name, upsert::chunks_of(&types, &matched)?)?;
                preview.create_table(excluded.clone(), loose)?;
                preview
                    .row_storage_mut(&excluded)?
                    .append_all(upsert::chunks_of(&types, &incoming)?, workers)?;
                let context = self.optimizer(&preview)?;
                brew_logical_planner::optimizer::optimize_with(&mut plan, &context)?;
                let under =
                    Under::new(self.budget(), context.facts(), seams, session, Rows::ForACaller);
                let values = upsert::rows_of(
                    &run(sql, &plan, &preview, &cancel.internal(), under)?.into_chunks(),
                );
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
                    let preview = self.preview(state, name, rows)?;
                    let context = self.optimizer(&preview)?;
                    brew_logical_planner::optimizer::optimize_with(&mut generate, &context)?;
                    let under = Under::new(
                        self.budget(),
                        context.facts(),
                        seams,
                        session,
                        Rows::ForACaller,
                    );
                    let rows = upsert::rows_of(
                        &run(sql, &generate, &preview, &cancel.internal(), under)?.into_chunks(),
                    );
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
        if updated.is_empty() {
            let mut env = crate::insert::InsertOperation {
                shared: self,
                state,
                name,
                returning: None,
                projected: None,
                checks,
                sql,
                query: cancel,
                expressions: Some((seams, session)),
            };
            batch.select(rows)?;
            let outcome = crate::insert::InsertInput::Selected(batch).write(&mut env, true)?;
            return Ok((outcome.count, outcome.written));
        }
        if let Some(checks) = checks {
            self.check(sql, state, (cancel, seams, session), name, checks, &rows)?;
        }
        foreign::missing(state, name, &rows)?;
        held.extend(added);
        state.table_mut(name)?.1.replace_all(upsert::chunks_of(&types, &held)?, workers)?;
        Ok((count, rows))
    }
}

/// The `CREATE VIEW` half of a statement.
///
/// There is nothing to run. The body was bound by the binder to check that it can be, and what is
/// kept is the text, so this is the two modifiers and a catalog call.
pub(crate) fn create_view(
    create: brew_logical_planner::bind::CreateView,
    catalog: &mut Catalog,
) -> Result<()> {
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
    state: &mut DatabaseState,
    cancel: &crate::query::Query<'_>,
    budget: Budget<'_>,
    context: &brew_logical_planner::optimizer::pass::Context,
    seams: &brew_common::seam::Settings,
    session: &Session,
) -> Result<Option<usize>> {
    if create.if_not_exists && state.catalog.entry(&create.name).is_ok() {
        return Ok(None);
    }
    if let Ok(found) = state.catalog.entry(&create.name) {
        let name = &create.name.table;
        if !create.or_replace {
            return Err(Error::catalog(format!("{found} with name \"{name}\" already exists!"))
                .state(SqlState::DUPLICATE_TABLE)
                .pg(format!("relation \"{name}\" already exists"))
                .unplaced());
        }
        if state.catalog.table(&create.name).is_err() {
            return Err(Error::catalog(format!(
                "Existing object \"{name}\" is of type {found}, trying to replace with type Table"
            )));
        }
    }
    let rows = match &mut create.source {
        Some(plan) => {
            brew_logical_planner::optimizer::optimize_with(plan, context)?;
            let under = Under::new(budget, context.facts(), seams, session, Rows::ForATable);
            Some(run(sql, plan, state, cancel, under)?)
        }
        None => None,
    };
    if create.or_replace && state.catalog.table(&create.name).is_ok() {
        state.drop_table(&create.name)?;
    }
    for (sequence, options) in &create.serials {
        let counter = brew_common::sequence::Counter::register(&sequence.table, *options);
        state.catalog.create_sequence(sequence.clone(), counter, false, false)?;
    }
    state.create_table(create.name.clone(), create.columns)?;
    for (sequence, _) in &create.serials {
        state.catalog.own_sequence(sequence, create.name.clone())?;
    }
    if !create.keys.is_empty() {
        state.set_keys(&create.name, create.keys)?;
    }
    if create.defaults.iter().any(Option::is_some) {
        state.catalog.table_mut(&create.name)?.set_defaults(create.defaults);
    }
    if create.identities.iter().any(Option::is_some) {
        state.catalog.table_mut(&create.name)?.set_identities(create.identities);
    }
    if create.types.iter().any(Option::is_some) {
        state.catalog.table_mut(&create.name)?.set_types(create.types);
    }
    if create.collations.iter().any(Option::is_some) {
        state.catalog.table_mut(&create.name)?.set_collations(create.collations);
    }
    if !create.sequences.is_empty() {
        state.catalog.table_mut(&create.name)?.set_sequences(create.sequences);
    }
    if !create.checks.is_empty() {
        state.catalog.table_mut(&create.name)?.set_checks(create.checks);
    }
    if !create.generated.is_empty() {
        state.catalog.table_mut(&create.name)?.set_generated(create.generated);
    }
    if !create.order.is_empty() {
        state.catalog.table_mut(&create.name)?.set_order(create.order);
    }
    if !create.apart.is_empty() {
        state.catalog.table_mut(&create.name)?.set_apart(create.apart);
    }
    if !create.foreign.is_empty() {
        state.catalog.table_mut(&create.name)?.set_foreign(create.foreign);
    }
    let Some(rows) = rows else { return Ok(None) };
    let written = rows.len();
    state.row_storage_mut(&create.name)?.append_all(rows.into_chunks(), budget.pool.threads())?;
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
