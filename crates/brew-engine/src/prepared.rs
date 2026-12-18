//! A statement parsed once and run many times, with values for its parameters.

use std::sync::{Arc, Mutex, PoisonError};

use brew_catalog::{Catalog, QualifiedName};
use brew_common::{
    Cancel, DeclaredType, Error, Field, LogicalType, Memory, Origin, Result, Session, Value,
};
use brew_logical_planner::bind::{Kept, Parameters};
use brew_logical_planner::direct::{Fill, Given, Shape, Short, numbered_one_to_n};
use brew_parser::statement::{SqlStatement, StatementKind};
use brew_physical_planner::direct_exec::{self, DirectRead, DirectWriteEnv, DirectWriteOutcome};
use brew_storage::Spot;
use brew_storage::engine::TableStorage;
use brew_txn::{ReadScope, ReadSetEntry, TableAppend, TableUpdate};
use brew_vector::Chunk;

use crate::connection::single;
use crate::database::Shared;
use crate::query::kept;
use crate::query_context::QueryContext;
use crate::result::QueryResult;
use crate::state::DatabaseState;

/// What [`Prepared::describe`] found.
#[derive(Debug, Clone, PartialEq)]
pub struct Description {
    /// The type of each parameter, in the order of [`Prepared::parameters`], or `None` where
    /// nothing in the statement settles it.
    pub parameters: Vec<Option<LogicalType>>,
    /// The PostgreSQL type of each parameter, in the same order, where a cast or the declaration
    /// of a column wrote one, such as `varchar(10)`.
    pub written: Vec<Option<DeclaredType>>,
    /// The columns the statement answers, or `None` for a statement that answers no rows.
    pub fields: Option<Vec<Field>>,
    /// The table column that each of `fields` reads with no change, where there is one.
    pub origins: Vec<Option<Origin>>,
    /// The error that planning a query of a PostgreSQL session with no parameters raises, from
    /// the folding of its constant parts. PostgreSQL sends it at `Bind`.
    pub planning: Option<Error>,
}

/// A prepared statement.
///
/// The statement is parsed here, and bound with the values of its first execution in hand. The
/// bound plan is kept, and a later execution with values of the same types sets them into it and
/// skips the binder, as long as the catalog's names and the settings are as they were (see
/// [`Kept`]). It is optimized at each execution, with the values in hand: an analytical query is
/// planned against the data it reads, so a plan built without knowing that `$1` is `1` or
/// `1000000` is a plan built blind. A read, write or insert by key skips all of that and runs on a
/// short way of its own.
///
/// What a parameter can be written as is DuckDB's list: `?` numbered by where it is, `?1` and `$1`
/// numbered by hand, and `$name`. A parameter used twice is one parameter, because it is one value
/// to provide.
///
/// ```
/// use brew_engine::Database;
/// # brew_storage::persisted::register_default_persisted_store(std::sync::Arc::new(
/// #     brew_storage_cask::CaskStore::new(),
/// # ));
/// use brew_common::Value;
///
/// let db = Database::new();
/// db.execute("CREATE TABLE t (a INTEGER)")?;
/// db.execute("INSERT INTO t VALUES (1), (2), (3)")?;
///
/// let counted = db.prepare("SELECT count(*) FROM t WHERE a > ?")?;
/// assert_eq!(counted.value(&[Value::Integer(1)])?, Value::BigInt(2));
/// assert_eq!(counted.value(&[Value::Integer(2)])?, Value::BigInt(1));
/// # Ok::<(), brew_common::Error>(())
/// ```
#[derive(Debug, Clone)]
pub struct Prepared {
    shared: Shared,
    /// The flag of the connection that prepared the statement, so that an interrupt of the
    /// connection stops an execution, as it stops any other statement.
    cancel: Cancel,
    sql: String,
    statements: Vec<Box<dyn SqlStatement>>,
    names: Vec<String>,
    short: Short,
    /// Whether the parameters are `1` to `n` and nothing else, so that `n` values by position are
    /// exactly the values the statement wants, with nothing missing and nothing left over.
    numbered: bool,
    /// The last description, with the stamp and the declared types it was found with. A client of
    /// the extended protocol asks for one before each execution.
    described: Arc<Mutex<Option<Described>>>,
    /// The PostgreSQL type that the client declared for each parameter, in the order of `names`.
    types: Vec<Option<DeclaredType>>,
    /// The plans bound for the statement that it runs again with other values, for an execution
    /// none of the short ways takes.
    kept: Kept,
}

/// A description that [`Prepared::describe`] keeps.
#[derive(Debug)]
struct Described {
    stamp: (u64, u64, Session),
    declared: Vec<Option<LogicalType>>,
    description: Description,
}

/// Thin [`DirectWriteEnv`] adapter bridging [`direct_exec::run_write`] to `brew-engine`'s
/// transaction state, WAL journal, row claim registry, and SSI tracker.
struct EngineDirectWriteEnv<'a, 'q> {
    shared: &'a Shared,
    state: &'a mut DatabaseState,
    path: &'a brew_catalog::SearchPath,
    query_context: &'a QueryContext<'q>,
}

impl DirectWriteEnv for EngineDirectWriteEnv<'_, '_> {
    fn catalog(&self) -> &Catalog {
        &self.state.catalog
    }

    fn search_path(&self) -> &brew_catalog::SearchPath {
        self.path
    }

    fn table_storage(&self, name: &QualifiedName) -> Result<&dyn TableStorage> {
        self.state.table_storage(name)
    }

    fn insert_selected(&mut self, name: &QualifiedName, row: &[Value]) -> Result<()> {
        self.query_context.cancel.check()?;
        self.shared
            .conn
            .txn
            .prepare_append(self.state, name, TableAppend::SelectedRow(row))?
            .apply(self.state, self.shared.budget().pool.threads())
    }

    fn update(
        &mut self,
        name: &QualifiedName,
        spot: Spot,
        targets: &[usize],
        values: &[Value],
        image: &Chunk,
        additive: Option<bool>,
    ) -> Result<bool> {
        self.shared.conn.txn.update(
            self.state,
            name,
            TableUpdate::Point { spot, targets, values, image, additive },
            !self.shared.config_snapshot().lock_timeout().is_zero(),
            self.shared.budget().pool.threads(),
            |_| self.query_context.cancel.check(),
        )
    }

    fn delete(&mut self, name: &QualifiedName, row_number: u64) -> Result<()> {
        self.shared.conn.txn.delete(
            self.state,
            name,
            brew_txn::TableDelete::Point(row_number),
            !self.shared.config_snapshot().lock_timeout().is_zero(),
            self.shared.budget().pool.threads(),
            |_| self.query_context.cancel.check(),
        )
    }

    fn fill_defaults(
        &mut self,
        name: &QualifiedName,
        rows: &mut [Vec<Value>],
        fills: &[(usize, Fill)],
    ) -> Result<()> {
        let table = self.state.catalog.table(name)?;
        direct_exec::apply_fill_defaults(
            rows,
            fills,
            table,
            || self.query_context.transaction_start(),
            |utc| self.shared.config_snapshot().session.local_micros(utc),
        )
    }

    fn insert(&mut self, name: &QualifiedName, rows: &[&[Value]]) -> Result<()> {
        self.query_context.cancel.check()?;
        let mut env = crate::insert::InsertOperation {
            shared: self.shared,
            state: self.state,
            name,
            returning: None,
            projected: None,
            checks: None,
            sql: "",
            query_context: self.query_context,
            expressions: None,
        };
        crate::insert::InsertInput::Rows(rows).write(&mut env, false).map(|_| ())
    }

    fn on_read(&mut self, read: DirectRead) {
        self.query_context.reads().record(read_entry(read));
    }
}

fn read_entry(read: DirectRead) -> ReadSetEntry {
    match read {
        DirectRead::Table(oid) => ReadSetEntry::table(oid),
        DirectRead::Key { oid, fields, values } => {
            ReadSetEntry { oid, scope: ReadScope::Key { fields, values } }
        }
    }
}

impl Shared {
    /// Runs `short` via the direct read or write fast path, or returns `None` when none of its
    /// recognized shapes takes the statement and it should fall back to general bind/plan/execute.
    pub(crate) fn run_short(
        &self,
        short: &Short,
        given: Given<'_>,
        sql: &str,
        query_context: &QueryContext<'_>,
    ) -> Option<Result<QueryResult>> {
        if let Err(error) = query_context.cancel.check() {
            return Some(Err(error));
        }
        if let Some(lookup) = &short.lookup
            && let Some(done) =
                self.run_direct_read(Shape::Lookup(lookup), given, sql, query_context)
        {
            return Some(done);
        }
        if let Some(range) = &short.range
            && let Some(done) = self.run_direct_read(Shape::Range(range), given, sql, query_context)
        {
            return Some(done);
        }
        if let Some(front) = &short.front
            && let Some(done) = self.run_direct_read(Shape::Front(front), given, sql, query_context)
        {
            return Some(done);
        }
        // The short ways do not fire triggers, so a write goes the long way once there is one.
        if self.triggered() {
            return None;
        }
        if let Some(direct) = &short.direct
            && let Some(done) =
                self.run_direct_write(Shape::Insert(direct), given, sql, query_context)
        {
            return Some(done);
        }
        if let Some(write) = &short.write
            && let Some(done) =
                self.run_direct_write(Shape::Write(write), given, sql, query_context)
        {
            return Some(done);
        }
        if let Some(upsert) = &short.upsert
            && let Some(done) =
                self.run_direct_write(Shape::Upsert(upsert), given, sql, query_context)
        {
            return Some(done);
        }
        None
    }

    /// Runs a direct keyed read (`Lookup`, `Range`, or `Front`) through [`direct_exec::run_read`].
    pub(crate) fn run_direct_read(
        &self,
        shape: Shape<'_>,
        given: Given<'_>,
        sql: &str,
        query_context: &QueryContext<'_>,
    ) -> Option<Result<QueryResult>> {
        let state = self.read();
        if let Err(error) = self.check_catalog_available() {
            return Some(Err(error));
        }
        let resolver: &DatabaseState = &state;
        let mut unanswered = false;
        let snapshot = self.config_snapshot();
        let result = kept(sql, 0, query_context, |_| {
            match direct_exec::run_read(
                &state.catalog,
                snapshot.search(),
                &resolver,
                shape,
                given,
                || snapshot.session.semantics().default_descending(),
            ) {
                Some(Ok(outcome)) => {
                    query_context.reads().record(read_entry(outcome.read));
                    Ok(self.direct_result(
                        outcome.names,
                        outcome.types,
                        outcome.origins,
                        outcome.zoned,
                        outcome.chunks,
                    ))
                }
                Some(Err(err)) => Err(err),
                None => {
                    unanswered = true;
                    Err(Error::internal("direct read declined"))
                }
            }
        });
        (!unanswered).then_some(result)
    }

    /// Runs a direct keyed write (`Insert`, `Write`, or `Upsert`) through
    /// [`direct_exec::run_write`].
    pub(crate) fn run_direct_write(
        &self,
        shape: Shape<'_>,
        given: Given<'_>,
        sql: &str,
        query_context: &QueryContext<'_>,
    ) -> Option<Result<QueryResult>> {
        if matches!(shape, Shape::Write(_) | Shape::Upsert(_)) {
            // Reacquire the state and resolve the key on every attempt. The
            // coordinator waits only for a holder named by a failed claim.
            return self
                .conn
                .txn
                .wait_for_holder(
                    || self.config_snapshot().lock_timeout(),
                    || {
                        query_context.cancel.check()?;
                        self.run_direct_write_once(shape, given, sql, query_context).transpose()
                    },
                )
                .transpose();
        }
        self.run_direct_write_once(shape, given, sql, query_context)
    }

    fn run_direct_write_once(
        &self,
        shape: Shape<'_>,
        given: Given<'_>,
        sql: &str,
        query_context: &QueryContext<'_>,
    ) -> Option<Result<QueryResult>> {
        if !self.instance.writable {
            return None;
        }
        // An aborted or read only transaction is refused by the plan, in its words.
        let transacting = match self.conn.txn.access() {
            Some(open) if open.aborted || open.read_only => return None,
            open => open.is_some(),
        };
        let writing = (!transacting).then(|| self.writing());
        let mut state = self.write();
        if let Err(error) = self.check_catalog_available() {
            return Some(Err(error));
        }
        if self.triggered() {
            return None;
        }
        let mut unanswered = false;
        let mut mutated = false;
        let result = kept(sql, 0, query_context, |_| {
            let snapshot = self.config_snapshot();
            let mut env = EngineDirectWriteEnv {
                path: snapshot.search(),
                shared: self,
                state: &mut state,
                query_context,
            };
            match direct_exec::run_write(&mut env, shape, given) {
                Some(Ok(outcome)) => {
                    mutated = outcome.mutated();
                    match outcome {
                        DirectWriteOutcome::Changed { rows, .. } => QueryResult::changed(rows),
                        DirectWriteOutcome::Returning(ret) => Ok(self.direct_result(
                            ret.names,
                            ret.types,
                            ret.origins,
                            ret.zoned,
                            ret.chunks,
                        )),
                    }
                }
                Some(Err(err)) => Err(err),
                None => {
                    unanswered = true;
                    Err(Error::internal("direct write declined"))
                }
            }
        });
        drop(state);
        if unanswered {
            return None;
        }
        let settled = match writing {
            Some(writing) if mutated => self.settle(writing),
            Some(writing) => {
                drop(writing);
                Ok(())
            }
            None => Ok(()),
        };
        Some(result.and_then(|result| settled.map(|()| result)))
    }

    /// Wraps direct-path `chunks` in a [`QueryResult`] using cached target metadata.
    fn direct_result(
        &self,
        names: Arc<[String]>,
        types: Arc<[LogicalType]>,
        origins: Arc<[Option<Origin>]>,
        zoned: bool,
        chunks: Vec<Chunk>,
    ) -> QueryResult {
        let reservation = Memory::unlimited().reservation();
        let result = QueryResult::new(names, types, chunks, reservation).with_origins(&origins);
        // The session is built under a lock every statement shares, and only a zoned value
        // reads it.
        if zoned { result.in_session(self.session()) } else { result }
    }

    /// Formats the direct-path `EXPLAIN` string for `shape`, or `None` if it falls back to the
    /// pipeline.
    pub(crate) fn point_plan(&self, shape: Shape<'_>) -> Option<String> {
        // Inside a transaction everything skips the plan, but a write not in one that is read
        // only. Nothing does in one that is aborted.
        let is_write = matches!(shape, Shape::Insert(_) | Shape::Write(_) | Shape::Upsert(_));
        if is_write && !self.instance.writable {
            return None;
        }
        let refused = match self.conn.txn.access() {
            Some(open) if is_write => open.aborted || open.read_only,
            Some(open) => open.aborted,
            None => false,
        };
        if refused {
            return None;
        }
        let snapshot = self.entry_snapshot();
        let state = self.checked_read().ok()?;
        let resolver: &DatabaseState = &state;
        direct_exec::direct_plan(&state.catalog, snapshot.search(), &resolver, shape)
    }

    /// The types `duckdb_prepared_statements()` gives a prepared statement's answer, or `None`
    /// where the pin gives none.
    pub(crate) fn result_types(
        &self,
        stmts: &[Box<dyn SqlStatement>],
        names: &[String],
        session: &Session,
        state: &DatabaseState,
    ) -> Option<Vec<LogicalType>> {
        let [stmt] = stmts else { return None };
        if !matches!(
            stmt.kind(),
            StatementKind::Select
                | StatementKind::Insert
                | StatementKind::Update
                | StatementKind::Delete
        ) {
            return None;
        }
        direct_exec::result_types(names, |parameters| {
            self.bind_sql_statement(stmt.as_ref(), state, parameters, session)
        })
    }

    /// What a description of a statement depends on: the catalog, the database settings and the
    /// session. Two equal stamps describe a statement the same way.
    fn stamp(&self) -> Result<(u64, u64, Session)> {
        let generation = self.checked_read()?.catalog.generation();
        Ok((generation, self.revision(), self.session()))
    }
}

impl Prepared {
    /// Parses `sql` and reads the parameters out of it.
    pub(crate) fn new(shared: Shared, sql: &str, cancel: Cancel) -> Result<Self> {
        shared.check_catalog_available()?;
        let session = shared.session();
        let statements = crate::query::parse_client_statements(&session, sql)?;
        let names = crate::query::statement_parameters(&statements);
        let short = Short::of(&statements, session.semantics().identifier_compare());
        let numbered = numbered_one_to_n(&names);
        let sql = sql.to_string();
        let described = Arc::default();
        let kept = Kept::default();
        let types = Vec::new();
        Ok(Self { shared, cancel, sql, statements, names, short, numbered, described, types, kept })
    }

    /// Gives the parameters the PostgreSQL types that the client declared, in the order of
    /// [`Prepared::parameters`], with `None` for no type. A parameter alone in the select list is
    /// a column of its declared type, so `SELECT $1` of a `name` is a `name` and not a `text`.
    pub fn declare(&mut self, types: Vec<Option<DeclaredType>>) {
        self.types = types;
        *self.described.lock().unwrap_or_else(PoisonError::into_inner) = None;
        // A plan bound under the types declared before is not the plan these bind.
        self.kept = Kept::default();
    }

    /// `parameters` with the declared types.
    fn typed(&self, mut parameters: Parameters) -> Parameters {
        for (name, ty) in self.names.iter().zip(&self.types) {
            if let Some(ty) = ty {
                parameters.declare(name.clone(), *ty);
            }
        }
        parameters
    }

    /// The statement as it was written.
    #[must_use]
    pub fn sql(&self) -> &str {
        &self.sql
    }

    /// Whether the statement is a query, an `INSERT`, an `UPDATE` or a `DELETE`. PostgreSQL binds
    /// these when it parses them, and binds every other statement only when it runs.
    #[must_use]
    pub fn binds_at_parse(&self) -> bool {
        matches!(
            self.statements.as_slice(),
            [stmt] if matches!(
                stmt.kind(),
                StatementKind::Select
                    | StatementKind::Insert
                    | StatementKind::Update
                    | StatementKind::Delete
            )
        )
    }

    /// The parameters the statement uses, once each, in the order they were written.
    ///
    /// The identifier of a positional parameter is its number as a string, so a statement written
    /// with `?` twice has parameters `1` and `2`.
    #[must_use]
    pub fn parameters(&self) -> &[String] {
        &self.names
    }

    /// What the statement takes and gives, found without running it: the type of each parameter,
    /// in the order of [`Prepared::parameters`], and the columns it answers.
    ///
    /// `declared` has the types the caller knows, in the same order, with `None` for one it does
    /// not know. A parameter of no known type takes the type of the first cast the binder puts on
    /// it, which is the type of what it is compared with, what it is passed to or the column it is
    /// written to. One that no cast reaches stays `None`, and a PostgreSQL client calls that `text`.
    ///
    /// # Errors
    ///
    /// Anything binding the statement reports, such as a table or a column that is not there.
    pub fn describe(&self, declared: &[Option<LogicalType>]) -> Result<Description> {
        let stamp = self.shared.stamp()?;
        let mut kept = self.described.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(held) = kept.as_ref()
            && held.stamp == stamp
            && held.declared == declared
        {
            return Ok(held.description.clone());
        }
        let described =
            self.shared.describe(&self.statements, &self.names, declared, &self.types)?;
        let parameters = self
            .names
            .iter()
            .map(|name| {
                described
                    .resolved
                    .iter()
                    .find(|(held, _)| held.eq_ignore_ascii_case(name))
                    .map(|(_, ty)| ty.clone())
            })
            .collect();
        let written = self
            .names
            .iter()
            .map(|name| {
                described
                    .written
                    .iter()
                    .find(|(held, _)| held.eq_ignore_ascii_case(name))
                    .map(|(_, ty)| *ty)
            })
            .collect();
        let description = Description {
            parameters,
            written,
            fields: described.fields,
            origins: described.origins,
            planning: described.planning,
        };
        let declared = declared.to_vec();
        *kept = Some(Described { stamp, declared, description: description.clone() });
        Ok(description)
    }

    /// What the statement runs as, as it stands against the database now: a point plan for one of
    /// the shapes that skip binding and planning, named the way `engine-v4/13-the-point-path.md`
    /// section 13.4 does, and `PIPELINE` for anything bound, planned and run as a pipeline each
    /// time.
    ///
    /// The point plans are `InsertOne t`, `InsertRows t`, `POINT Lookup t(key)`,
    /// `UpdateOne t(key) SET column`, `DeltaOne t(key) SET column`, `DeleteOne t(key)`,
    /// `Range t(key)` for a range by a key or by the first columns of a key or an index, and
    /// `Upsert t(key)`. They hold for values of the key's and the columns' types. Inside a
    /// transaction all of them take the short way too, until the transaction aborts.
    /// A benchmark checks this before it measures, so a statement that would fall back to the
    /// pipeline is found out by name rather than by a slow number.
    #[must_use]
    pub fn explain(&self) -> String {
        let plan = self
            .short
            .shapes()
            .into_iter()
            .flatten()
            .find_map(|shape| self.shared.point_plan(shape));
        plan.unwrap_or_else(|| "PIPELINE".to_owned())
    }

    /// Runs the statement with values by position, numbered from one.
    ///
    /// # Errors
    ///
    /// If a parameter was given no value, if a value was given for a parameter the statement does
    /// not use, or anything binding and running the statement reports.
    pub fn execute(&self, values: &[Value]) -> Result<QueryResult> {
        drop(brew_common::notice::take());
        let shared = self.shared.statement();
        let query_context = shared.query_context(&self.sql, shared.restart(&self.cancel));
        let result = shared.in_transaction(&self.sql, || {
            // The short ways, which have the values they want and nothing else, read them where
            // they are rather than copying them into parameters to look them up by name again.
            if self.numbered
                && values.len() == self.names.len()
                && let Some(done) = shared.run_short(
                    &self.short,
                    Given::Positional(values),
                    &self.sql,
                    &query_context,
                )
            {
                return done;
            }
            let mut parameters = self.typed(Parameters::positional(values.to_vec()));
            parameters.keep_in(self.kept.clone());
            self.run(&shared, &parameters, &query_context)
        });
        result.map_err(|error| self.shared.process_error(error))
    }

    /// Runs the statement with values by name, which is what `$name` wants.
    ///
    /// A name is matched without regard to case, which is what DuckDB does for this and for nothing
    /// else. Positional parameters can be given this way too, under the identifiers `1`, `2` and so
    /// on, since a position is only a name that happens to be a number.
    ///
    /// # Errors
    ///
    /// The same as [`Prepared::execute`].
    pub fn execute_named(&self, values: &[(&str, Value)]) -> Result<QueryResult> {
        drop(brew_common::notice::take());
        let shared = self.shared.statement();
        let query_context = shared.query_context(&self.sql, shared.restart(&self.cancel));
        let mut parameters = Parameters::new();
        for (name, value) in values {
            parameters.set(*name, value.clone());
        }
        let mut parameters = self.typed(parameters);
        parameters.keep_in(self.kept.clone());
        let result =
            shared.in_transaction(&self.sql, || self.run(&shared, &parameters, &query_context));
        result.map_err(|error| self.shared.process_error(error))
    }

    /// Runs the statement with values by position and returns the single value it produced.
    ///
    /// # Errors
    ///
    /// Everything [`Prepared::execute`] can raise, plus an error if the result is not one row of one
    /// column.
    pub fn value(&self, values: &[Value]) -> Result<Value> {
        single(&self.execute(values)?)
    }

    /// Checks the values against the statement and runs it.
    fn run(
        &self,
        shared: &Shared,
        parameters: &Parameters,
        query_context: &QueryContext<'_>,
    ) -> Result<QueryResult> {
        self.check(parameters)?;
        if let Some(done) =
            shared.run_short(&self.short, Given::Named(parameters), &self.sql, query_context)
        {
            return done;
        }
        // Zero for the parse, because this statement was parsed once at `PREPARE` and the whole
        // point of it is that this execution did not parse anything.
        shared.execute_statements(&self.statements, &self.sql, parameters, query_context, 0)
    }

    /// Both halves of the mismatch, in DuckDB's words.
    ///
    /// Missing first, because that is the order duckdb v1.4.1 reports them in when both are true:
    /// running a statement written with `$a` and `$b` by position says the values for `a` and `b`
    /// were not provided rather than that the values for `1` and `2` were not wanted.
    fn check(&self, parameters: &Parameters) -> Result<()> {
        let missing: Vec<&str> = self
            .names
            .iter()
            .filter(|name| parameters.get(name).is_none())
            .map(String::as_str)
            .collect();
        if !missing.is_empty() {
            return Err(Error::invalid_input(format!(
                "Values were not provided for the following prepared statement parameters: {}",
                missing.join(", ")
            )));
        }
        let excess: Vec<&str> = parameters
            .names()
            .filter(|name| !self.names.iter().any(|held| held.eq_ignore_ascii_case(name)))
            .collect();
        if !excess.is_empty() {
            return Err(Error::invalid_input(format!(
                "Parameter argument/count mismatch, identifiers of the excess parameters: {}",
                excess.join(", ")
            )));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use brew_common::Value;
    use brew_logical_planner::bind::Parameters;
    use brew_logical_planner::direct::{Direct, Given, Shape};

    use crate::Database;

    /// The tests in `tests/direct_insert.rs` check that the short way lands what the plan lands,
    /// which they would also do if the short way were never taken. This checks that it is.
    #[test]
    fn a_plain_table_takes_the_short_way() {
        let db = Database::new();
        db.execute("CREATE TABLE t (id BIGINT, name VARCHAR, price DOUBLE, qty INTEGER)")
            .expect("creates");
        let prepared = db.prepare("INSERT INTO t VALUES (?, ?, ?, NULL)").expect("prepares");
        let direct = prepared.short.direct.as_ref().expect("the shape is recognised");
        let values = vec![Value::BigInt(1), Value::Varchar("a".into()), Value::Integer(2)];
        let taken = prepared.shared.run_direct_write(
            Shape::Insert(direct),
            Given::Positional(&values),
            prepared.sql(),
            &prepared.shared.default_query_context(prepared.sql()),
        );
        assert_eq!(taken.expect("taken").expect("runs").value_at(0, 0), Value::BigInt(1));
        let named = Parameters::positional(values);
        let taken = prepared.shared.run_direct_write(
            Shape::Insert(direct),
            Given::Named(&named),
            prepared.sql(),
            &prepared.shared.default_query_context(prepared.sql()),
        );
        assert_eq!(taken.expect("taken").expect("runs").value_at(0, 0), Value::BigInt(1));
        assert_eq!(db.table_len("t").expect("counts"), 2);

        for sql in [
            "INSERT INTO t VALUES (?, ?, ?, ?) RETURNING id + 1",
            "INSERT INTO t VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING RETURNING id",
            "INSERT INTO t SELECT ?, ?, ?, ?",
            "INSERT INTO t VALUES (?, ?, ?, 1 + ?)",
        ] {
            assert!(db.prepare(sql).expect("prepares").short.direct.is_none(), "{sql}");
        }
        let stmts = brew_parser::statement::from_ast(
            brew_parser_duckdb::parse_ast("SELECT ?").expect("parses"),
        );
        assert!(Direct::of(stmts[0].as_ref(), brew_common::IdentifierCompare::default()).is_none());
    }

    #[test]
    fn a_read_by_key_takes_the_short_way() {
        let db = Database::new();
        db.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, name VARCHAR)").expect("creates");
        db.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b')").expect("inserts");
        let prepared = db.prepare("SELECT name FROM t WHERE id = ?").expect("prepares");
        let lookup = prepared.short.lookup.as_ref().expect("the shape is recognised");
        let values = vec![Value::BigInt(2)];
        let taken = prepared.shared.run_direct_read(
            Shape::Lookup(lookup),
            Given::Positional(&values),
            prepared.sql(),
            &prepared.shared.default_query_context(prepared.sql()),
        );
        let result = taken.expect("taken").expect("runs");
        assert_eq!(result.value_at(0, 0), Value::Varchar("b".into()));
        let values = vec![Value::Varchar("2".into())];
        let taken = prepared.shared.run_direct_read(
            Shape::Lookup(lookup),
            Given::Positional(&values),
            prepared.sql(),
            &prepared.shared.default_query_context(prepared.sql()),
        );
        assert!(taken.is_none(), "a value the plan would cast goes to the plan");
        let prepared = db.prepare("SELECT name FROM t WHERE name = ?").expect("prepares");
        let lookup = prepared.short.lookup.as_ref().expect("the shape is recognised");
        let values = vec![Value::Varchar("b".into())];
        let taken = prepared.shared.run_direct_read(
            Shape::Lookup(lookup),
            Given::Positional(&values),
            prepared.sql(),
            &prepared.shared.default_query_context(prepared.sql()),
        );
        assert!(taken.is_none(), "name is no key");

        for sql in [
            "SELECT name FROM t WHERE id = ? LIMIT 1",
            "SELECT name FROM t WHERE id = ? OR id = ?",
            "SELECT name FROM t WHERE id = 1 + ?",
            "SELECT DISTINCT name FROM t WHERE id = ?",
            "SELECT upper(name) FROM t WHERE id = ?",
            "SELECT t.name FROM t, t AS u WHERE t.id = ?",
            "SELECT name FROM t",
        ] {
            assert!(db.prepare(sql).expect("prepares").short.lookup.is_none(), "{sql}");
        }
    }

    #[test]
    fn a_short_range_by_key_takes_the_short_way() {
        let db = Database::new();
        db.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, name VARCHAR)").expect("creates");
        db.execute("INSERT INTO t VALUES (3, 'c'), (1, 'a'), (2, 'b')").expect("inserts");
        let prepared =
            db.prepare("SELECT name FROM t WHERE id >= ? ORDER BY id LIMIT ?").expect("prepares");
        let range = prepared.short.range.as_ref().expect("the shape is recognised");
        let values = vec![Value::BigInt(2), Value::BigInt(5)];
        let taken = prepared.shared.run_direct_read(
            Shape::Range(range),
            Given::Positional(&values),
            prepared.sql(),
            &prepared.shared.default_query_context(prepared.sql()),
        );
        let result = taken.expect("taken").expect("runs");
        assert_eq!(result.len(), 2);
        assert_eq!(result.value_at(0, 0), Value::Varchar("b".into()));
        assert_eq!(result.value_at(1, 0), Value::Varchar("c".into()));
        let values = vec![Value::BigInt(2), Value::BigInt(5000)];
        let taken = prepared.shared.run_direct_read(
            Shape::Range(range),
            Given::Positional(&values),
            prepared.sql(),
            &prepared.shared.default_query_context(prepared.sql()),
        );
        assert!(taken.is_none(), "a long range goes to the plan");

        for sql in [
            "SELECT name FROM t WHERE id >= ? ORDER BY name LIMIT 1",
            "SELECT name FROM t WHERE id >= ? ORDER BY id",
            "SELECT name FROM t WHERE id >= ? ORDER BY id LIMIT 1 OFFSET 1",
            "SELECT name FROM t WHERE id >= ? ORDER BY id, name LIMIT 1",
            "SELECT name FROM t WHERE id >= ? AND id < ? ORDER BY id LIMIT 1",
            "SELECT name AS id FROM t WHERE id >= ? ORDER BY id LIMIT 1",
            "SELECT name FROM t WHERE id >= ? ORDER BY 1 LIMIT 1",
            "SELECT name FROM t WHERE id <> ? ORDER BY id LIMIT 1",
            "SELECT name FROM t WHERE id >= ? ORDER BY id LIMIT 5000",
        ] {
            assert!(db.prepare(sql).expect("prepares").short.range.is_none(), "{sql}");
        }
    }

    #[test]
    fn a_range_over_the_front_of_an_index_takes_the_short_way() {
        let db = Database::new();
        db.execute("CREATE TABLE t (a INTEGER, b VARCHAR, c BIGINT, v VARCHAR)").expect("creates");
        db.execute("CREATE INDEX t_abc ON t (a, b, c)").expect("indexes");
        db.execute("INSERT INTO t SELECT i % 3, 'b' || (i % 5), i, 'v' || i FROM range(30) r(i)")
            .expect("inserts");
        for (sql, plan) in [
            ("SELECT v FROM t WHERE a = ? AND b = ? ORDER BY c DESC LIMIT 1", "Range t(a, b, c)"),
            ("SELECT v FROM t WHERE b = ? AND a = ? ORDER BY c", "Range t(b, a, c)"),
            (
                "SELECT * FROM t WHERE a = ? AND b = ? AND c >= ? ORDER BY c LIMIT ?",
                "Range t(a, b, c)",
            ),
            ("SELECT * FROM t WHERE a = ? AND c < ?", "PIPELINE"),
            ("SELECT * FROM t WHERE a = ? ORDER BY b", "Range t(a, b)"),
            ("SELECT * FROM t WHERE a = ?", "Range t(a)"),
            ("SELECT * FROM t WHERE b = ?", "PIPELINE"),
            ("SELECT * FROM t WHERE a = ? ORDER BY c", "PIPELINE"),
        ] {
            let prepared = db.prepare(sql).expect("prepares");
            assert!(prepared.short.front.is_some(), "{sql}");
            assert_eq!(prepared.explain(), plan, "{sql}");
        }
        let prepared = db
            .prepare("SELECT c, v FROM t WHERE a = ? AND b = ? ORDER BY c DESC LIMIT 2")
            .expect("prepares");
        let front = prepared.short.front.as_ref().expect("the shape is recognised");
        let values = vec![Value::Integer(1), Value::Varchar("b1".into())];
        let taken = prepared.shared.run_direct_read(
            Shape::Front(front),
            Given::Positional(&values),
            prepared.sql(),
            &prepared.shared.default_query_context(prepared.sql()),
        );
        let result = taken.expect("taken").expect("runs");
        assert_eq!(
            result.rows().collect::<Vec<_>>(),
            vec![
                vec![Value::BigInt(16), Value::Varchar("v16".into())],
                vec![Value::BigInt(1), Value::Varchar("v1".into())],
            ]
        );

        for sql in [
            "SELECT v FROM t WHERE a >= ? ORDER BY a LIMIT 1",
            "SELECT v FROM t WHERE a = ? AND c >= ? AND c < ?",
            "SELECT v FROM t WHERE a = ? AND b >= ? ORDER BY c",
            "SELECT v FROM t WHERE a = ? ORDER BY b, c",
            "SELECT v AS b FROM t WHERE a = ? ORDER BY b",
            "SELECT v FROM t WHERE a = ? ORDER BY 1",
            "SELECT v FROM t WHERE a = ? LIMIT 1 OFFSET 1",
            "SELECT v FROM t WHERE a = ? LIMIT 5000",
            "SELECT v FROM t WHERE a = ? OR b = ?",
            "SELECT v FROM t WHERE a <> ?",
        ] {
            assert!(db.prepare(sql).expect("prepares").short.front.is_none(), "{sql}");
        }
    }

    #[test]
    fn a_write_by_key_takes_the_short_way() {
        let db = Database::new();
        db.execute("CREATE TABLE t (id BIGINT PRIMARY KEY, name VARCHAR, n BIGINT)")
            .expect("creates");
        db.execute("INSERT INTO t SELECT i, 'v' || i, i FROM range(3000) r(i)").expect("inserts");
        let prepared =
            db.prepare("UPDATE t SET name = ?, n = n + ? WHERE id = ?").expect("prepares");
        let write = prepared.short.write.as_ref().expect("the shape is recognised");
        let values = vec![Value::Varchar("b".into()), Value::BigInt(5), Value::BigInt(2)];
        let taken = prepared.shared.run_direct_write(
            Shape::Write(write),
            Given::Positional(&values),
            prepared.sql(),
            &prepared.shared.default_query_context(prepared.sql()),
        );
        assert_eq!(taken.expect("taken").expect("runs").value_at(0, 0), Value::BigInt(1));
        let values = vec![Value::Varchar("c".into()), Value::BigInt(5), Value::BigInt(-2)];
        let taken = prepared.shared.run_direct_write(
            Shape::Write(write),
            Given::Positional(&values),
            prepared.sql(),
            &prepared.shared.default_query_context(prepared.sql()),
        );
        assert_eq!(taken.expect("taken").expect("runs").value_at(0, 0), Value::BigInt(0));
        let read = db.execute("SELECT name, n FROM t WHERE id = 2").expect("reads");
        assert_eq!(read.value_at(0, 0), Value::Varchar("b".into()));
        assert_eq!(read.value_at(0, 1), Value::BigInt(7));
        let values = vec![Value::Varchar("c".into()), Value::BigInt(i64::MAX), Value::BigInt(2)];
        let taken = prepared.shared.run_direct_write(
            Shape::Write(write),
            Given::Positional(&values),
            prepared.sql(),
            &prepared.shared.default_query_context(prepared.sql()),
        );
        assert!(taken.is_none(), "a sum that overflows goes to the plan");
        let prepared = db.prepare("UPDATE t SET id = ? WHERE id = ?").expect("prepares");
        let write = prepared.short.write.as_ref().expect("the shape is recognised");
        let values = vec![Value::BigInt(-1), Value::BigInt(2)];
        let taken = prepared.shared.run_direct_write(
            Shape::Write(write),
            Given::Positional(&values),
            prepared.sql(),
            &prepared.shared.default_query_context(prepared.sql()),
        );
        assert!(taken.is_none(), "a key written goes to the plan");

        for sql in [
            "UPDATE t SET name = ? WHERE id = ? RETURNING id",
            "UPDATE t SET name = ? WHERE id = ? OR id = ?",
            "UPDATE t SET name = upper(?) WHERE id = ?",
            "UPDATE t SET n = n * ? WHERE id = ?",
            "UPDATE t SET n = id + ? WHERE id = ?",
            "UPDATE t SET name = ? FROM t AS u WHERE t.id = ?",
            "UPDATE t SET name = ?",
        ] {
            assert!(db.prepare(sql).expect("prepares").short.write.is_none(), "{sql}");
        }
        let delete = db.prepare("DELETE FROM t WHERE id = ?").expect("prepares");
        assert!(delete.short.write.as_ref().is_some_and(|write| write.delete));
    }

    #[test]
    fn direct_updates_report_the_conflict_without_fallback() {
        let db = Database::new();
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER)").unwrap();
        db.execute("INSERT INTO t VALUES (1, 10)").unwrap();
        db.execute("SET lock_timeout = '0'").unwrap();
        let holder = db.connect();
        holder.execute("BEGIN").unwrap();
        holder.execute("UPDATE t SET v = 4 WHERE id = 1").unwrap();
        for (sql, values) in [
            ("UPDATE t SET v = 3 WHERE id = 1", &[][..]),
            ("UPDATE t SET v = v + ? WHERE id = 1", &[Value::Integer(1)]),
            ("INSERT OR REPLACE INTO t VALUES (1, 3)", &[]),
            (
                "INSERT INTO t VALUES (1, ?) ON CONFLICT (id) DO UPDATE SET v = excluded.v",
                &[Value::Integer(3)],
            ),
        ] {
            let stmt = db.prepare(sql).unwrap();
            let error = stmt
                .shared
                .run_direct_write(
                    stmt.short.shape().unwrap(),
                    Given::Positional(values),
                    sql,
                    &stmt.shared.default_query_context(sql),
                )
                .expect("must not decline a conflict")
                .unwrap_err();
            assert!(error.to_string().contains("Conflict on update!"), "{sql}: {error}");
        }
        holder.execute("ROLLBACK").unwrap();
        assert_eq!(db.value("SELECT v FROM t").unwrap(), Value::Integer(10));
    }

    #[test]
    fn a_direct_delete_does_not_decline_a_miss_or_a_conflict() {
        let db = Database::new();
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)").unwrap();
        db.execute("INSERT INTO t VALUES (1), (2)").unwrap();
        db.execute("SET lock_timeout = '0'").unwrap();
        let holder = db.connect();
        holder.execute("BEGIN").unwrap();
        holder.execute("DELETE FROM t WHERE id = 1").unwrap();

        let attempt = |delete: &super::Prepared, values: &[Value]| {
            delete
                .shared
                .run_direct_write(
                    delete.short.shape().unwrap(),
                    Given::Positional(values),
                    delete.sql(),
                    &delete.shared.default_query_context(delete.sql()),
                )
                .expect("must not fall back to the scan")
        };
        let literal = db.prepare("DELETE FROM t WHERE id = 1").unwrap();
        let parameter = db.prepare("DELETE FROM t WHERE id = ?").unwrap();
        let values = [Value::Integer(1)];
        for result in [attempt(&literal, &[]), attempt(&parameter, &values)] {
            let error = result.unwrap_err();
            assert!(error.to_string().contains("Conflict on tuple deletion!"), "{error}");
        }
        holder.execute("ROLLBACK").unwrap();
        assert_eq!(attempt(&parameter, &values).unwrap().changes(), Some(1));
        assert_eq!(attempt(&literal, &[]).unwrap().changes(), Some(0));
    }

    /// A plan bound once runs again with the values of each execution and the facts the tables
    /// have by then, so it answers what binding again would have.
    #[test]
    fn a_plan_bound_once_runs_again_with_other_values() {
        let db = Database::new();
        db.execute("CREATE TABLE o (w INTEGER, d INTEGER, i INTEGER)").expect("creates");
        db.execute("CREATE TABLE s (w INTEGER, i INTEGER, q INTEGER)").expect("creates");
        db.execute("INSERT INTO o SELECT r % 3, r % 10, r FROM range(100) t(r)").expect("inserts");
        db.execute("INSERT INTO s SELECT r % 3, r, r % 20 FROM range(100) t(r)").expect("inserts");
        let level = "SELECT count(DISTINCT s.i) FROM o, s WHERE o.w = ? AND o.d = ? AND s.w = o.w \
                     AND s.i = o.i AND s.q < ?";
        let grouped = "SELECT max(c) FROM (SELECT i, count(*) AS c FROM o WHERE w = ? GROUP BY i)";
        let kept = [db.prepare(level).expect("prepares"), db.prepare(grouped).expect("prepares")];
        let same = |at: usize, values: &[Value]| {
            let sql = [level, grouped][at];
            let fresh = db.prepare(sql).expect("prepares").value(values).expect("runs");
            assert_eq!(kept[at].value(values).expect("runs"), fresh, "{sql} with {values:?}");
        };
        let ints = |values: &[i32]| values.iter().map(|&v| Value::Integer(v)).collect::<Vec<_>>();

        same(0, &ints(&[1, 1, 10]));
        assert_eq!(kept[0].kept.len(), 1, "the plan is kept");
        same(0, &ints(&[2, 5, 15]));
        same(1, &ints(&[1]));
        assert_eq!(kept[1].kept.len(), 1, "the plan is kept");
        // Rows that put `i` out of order and land beside a group already seen.
        db.execute("INSERT INTO o VALUES (1, 1, 1), (1, 1, 1), (0, 0, NULL)").expect("inserts");
        db.execute("DELETE FROM s WHERE i = 1").expect("deletes");
        same(0, &ints(&[1, 1, 10]));
        same(1, &ints(&[1]));
        assert_eq!(kept[1].value(&ints(&[1])).expect("runs"), Value::BigInt(3));
        same(0, &[Value::BigInt(0), Value::Integer(0), Value::Integer(19)]);
        assert_eq!(kept[0].kept.len(), 2, "one plan for each set of types");

        // A change of what the names resolve to binds again.
        db.execute("ALTER TABLE s ADD COLUMN extra INTEGER").expect("alters");
        same(0, &ints(&[0, 3, 4]));
        assert_eq!(kept[0].kept.len(), 1, "the plans of the names before are let go");

        // A value read while binding, or the clock, leaves nothing to keep.
        for sql in [
            "SELECT count(*) FROM (SELECT * FROM o LIMIT ?)",
            "SELECT count(*) FROM o WHERE w = ? AND now() IS NOT NULL",
            "SELECT count(*) FROM range(?)",
        ] {
            let prepared = db.prepare(sql).expect("prepares");
            prepared.value(&ints(&[2])).expect("runs");
            assert!(prepared.kept.is_empty(), "{sql}");
        }
    }
}
