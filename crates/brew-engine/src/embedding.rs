//! Operations used by the embedding facade.

use std::sync::PoisonError;

use brew_catalog::Catalog;
use brew_common::{Cancel, Field, Result, Value};

use crate::connection::single;
use crate::prepared::Prepared;
use crate::result::QueryResult;
use crate::state::DatabaseState;

use crate::database::*;

/// Compatibility only. Take the completed result so that the catalog and
/// writer guards have both been released before a caller catches a panic.
#[track_caller]
fn require_catalog<T>(result: Result<T>) -> T {
    result.unwrap_or_else(|error| panic!("{}", error.message()))
}

impl Database {
    /// The queries the compiled engine handed back to the vectorized engine, latest last, each as the
    /// refusal and then the statement.
    #[must_use]
    pub fn refusals(&self) -> Vec<String> {
        self.shared.instance.refusals.lock().unwrap_or_else(PoisonError::into_inner).clone()
    }
}

impl Database {
    /// How many times the compiled engine's queries moved between its tiers from one morsel of a
    /// pipeline to the next, over this database's life, which only `SET qc_switch` makes them do.
    /// The tier differential reads it to know its switches landed inside live state.
    #[must_use]
    pub fn tier_switches(&self) -> brew_exec_compiled::Switches {
        *self.shared.instance.switches.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Database {
    /// How many pipeline functions have moved up from `direct` to `clif` while they ran, over the
    /// life of the process and not only this database's, since the compiles run on threads of
    /// their own and are counted when they are done.
    #[must_use]
    pub fn tier_ups(&self) -> u64 {
        brew_exec_compiled::moved_up()
    }
}

impl Database {
    /// One setting, by the name `SET` uses for it, in the spelling DuckDB prints.
    ///
    /// The Rust side of reading a setting back. `SELECT current_setting('threads')` is the SQL side
    /// and it answers with the same text, typed as whatever the setting holds.
    ///
    /// # Errors
    ///
    /// For a name that is not a setting, with the names there are.
    pub fn setting(&self, name: &str) -> Result<String> {
        // The row order declarations are read off the catalog rather than out of the settings,
        // because that is where they live. Handled here rather than a layer down for the plain
        // reason that a `Settings` cannot see a catalog and this can.
        if crate::settings::is_clustering(name) {
            return self.try_with_catalog(Catalog::clustering);
        }
        self.shared.entry_snapshot().value(name)
    }
}

impl Database {
    /// Which implementation runs at each seam, as this session has left it.
    ///
    /// The session half of the three surfaces. The other two reach the same place: a process flag
    /// is a `SET` the shell runs before anything else, and a per query hint is this with the
    /// query's own pins laid on top, which is [`Database::seams_for`].
    #[must_use]
    pub fn seams(&self) -> brew_common::seam::Settings {
        self.shared.config_snapshot().seams()
    }
}

impl Database {
    /// The seam settings one query runs under, which is [`Database::seams`] plus its hints.
    ///
    /// `SELECT /*+ hash.table(unchained) */ ...` pins a seam for one statement and leaves the
    /// session alone, which is what a researcher comparing two implementations of one thing over a
    /// suite needs, because the alternative is a `SET` before every query and a `RESET` after it
    /// that somebody eventually forgets.
    ///
    /// # Errors
    ///
    /// A parse error, and everything a hint naming a seam nobody has raises.
    pub fn seams_for(&self, sql: &str) -> Result<brew_common::seam::Settings> {
        self.shared.seams(sql)
    }
}

impl Database {
    /// Parses a statement so it can be run more than once, with values for its parameters.
    ///
    /// The same call as [`crate::Connection::prepare`].
    ///
    /// # Errors
    ///
    /// A parse error. A name that does not resolve or a type that does not work out is an error at
    /// execution rather than here, because a parameter has no type until it has a value.
    pub fn prepare(&self, sql: &str) -> Result<Prepared> {
        Prepared::new(self.shared.clone(), sql, Cancel::new())
            .map_err(|error| self.shared.process_error(error))
    }
}

impl Database {
    /// Reads the catalog.
    ///
    /// A closure rather than a returned reference, because the catalog is behind a lock and a
    /// reference out of it would outlive the guard. The lock is held for the call and no longer.
    ///
    /// # Panics
    /// If a load requires reopening the database. Use [`Self::try_with_catalog`] to handle this error.
    pub fn with_catalog<T>(&self, read: impl FnOnce(&Catalog) -> T) -> T {
        require_catalog(self.try_with_catalog(read))
    }

    /// Reads the catalog while holding the state guard.
    ///
    /// # Errors
    /// If a load requires reopening the database, the closure is never called.
    pub fn try_with_catalog<T>(&self, read: impl FnOnce(&Catalog) -> T) -> Result<T> {
        let state = self.shared.checked_read()?;
        Ok(read(&state.catalog))
    }
}

// The writer and state locks cover the whole edit. Restore the previous tables on
// error or unwind, keeping any OIDs already handed out to the callback reserved.
struct CatalogEdit<'a> {
    state: &'a mut DatabaseState,
    before: Option<DatabaseState>,
}

impl Drop for CatalogEdit<'_> {
    fn drop(&mut self) {
        if let Some(before) = self.before.take() {
            self.state.restore(before);
        }
    }
}

impl Database {
    /// Writes the catalog.
    ///
    /// Public because a program that builds its own catalog rather than parsing SQL to build one is
    /// a real thing an embedded database gets used for.
    ///
    /// What the closure changed checkpoints when it returns, since there is no telling what it was.
    /// A checkpoint that fails is tried again by the next commit.
    ///
    /// # Panics
    /// If the database requires reopening or table storage cannot be prepared.
    /// Use [`Self::try_with_catalog_mut`] to handle these errors.
    pub fn with_catalog_mut<T>(&self, write: impl FnOnce(&mut Catalog) -> T) -> T {
        require_catalog(self.try_with_catalog_mut(write))
    }

    /// Writes the catalog once, with the same deferred checkpoint errors as [`Self::with_catalog_mut`].
    ///
    /// # Errors
    /// If a load requires reopening the database, the closure is never called.
    /// If preparing storage fails after the call, the old catalog and tables are restored.
    /// The closure's return value is opaque, including when it is itself a `Result`.
    pub fn try_with_catalog_mut<T>(&self, write: impl FnOnce(&mut Catalog) -> T) -> Result<T> {
        // Drop a rejected callback result only after releasing both locks.
        let written;
        let writing = self.shared.writing();
        self.shared.check_catalog_available()?;
        {
            let mut state = self.shared.write();
            let mut edit = CatalogEdit { before: Some(state.clone()), state: &mut state };
            written = write(&mut edit.state.catalog);
            edit.state.reconcile_after_catalog_mut()?;
            self.shared.conn.txn.unlogged();
            edit.before = None;
        }
        let _ = self.shared.settle(writing);
        Ok(written)
    }
}

impl Database {
    /// Defines a table.
    ///
    /// The name is `table`, `schema.table` or `catalog.schema.table`, and anything unqualified goes
    /// to the default catalog and schema, which is what an unqualified name in a query resolves
    /// against too.
    ///
    /// # Errors
    ///
    /// If the name has more than three parts, if the catalog or the schema does not exist, if the
    /// table already exists, or if two of the columns have the same name.
    pub fn create_table(&self, name: &str, columns: Vec<Field>) -> Result<()> {
        let snapshot = self.shared.entry_snapshot();
        let parts: Vec<&str> = name.split('.').collect();
        let writing = self.shared.writing();
        self.shared.check_catalog_available()?;
        self.shared.conn.txn.unlogged();
        let created = {
            let mut state = self.shared.write();
            state
                .catalog
                .resolve_for_create(snapshot.search(), &parts)
                .and_then(|name| state.create_table(name, columns))
        };
        let settled = self.shared.settle(writing);
        created.and(settled)
    }
}

impl Database {
    /// Drops a table.
    ///
    /// # Errors
    ///
    /// If the name does not resolve or the table does not exist.
    pub fn drop_table(&self, name: &str) -> Result<()> {
        let snapshot = self.shared.entry_snapshot();
        let parts: Vec<&str> = name.split('.').collect();
        let writing = self.shared.writing();
        self.shared.check_catalog_available()?;
        self.shared.conn.txn.unlogged();
        let dropped = {
            let mut state = self.shared.write();
            state
                .catalog
                .resolve(snapshot.search(), &parts)
                .and_then(|name| state.drop_table(&name))
        };
        let settled = self.shared.settle(writing);
        dropped.and(settled)
    }
}

impl Database {
    /// Appends rows to a table, each row left to right in the table's column order.
    ///
    /// The row shaped write path, because the caller with rows in hand is the common case and the
    /// caller with columns in hand can reach [`Database::with_catalog_mut`] and append a
    /// [`brew_vector::Chunk`] directly. Values are converted to the column's type on the way in, so
    /// an `Integer` lands in a `BIGINT` column.
    ///
    /// # Errors
    ///
    /// If the name does not resolve, if a row is not as wide as the table, or if a value cannot be
    /// converted to its column's type.
    pub fn append(&self, name: &str, rows: &[Vec<Value>]) -> Result<()> {
        let connection = crate::Connection::new(self.shared.statement());
        let target = connection.load_target(&name.split('.').collect::<Vec<_>>())?;
        connection.write_input(&target, crate::insert::Input::Rows(rows))
    }
}

impl Database {
    /// How many rows a table holds.
    ///
    /// # Errors
    ///
    /// If the name does not resolve or the table does not exist.
    pub fn table_len(&self, name: &str) -> Result<usize> {
        let snapshot = self.shared.entry_snapshot();
        let parts: Vec<&str> = name.split('.').collect();
        let state = self.shared.checked_read()?;
        let resolved = state.catalog.resolve(snapshot.search(), &parts)?;
        let storage = state.table_storage(&resolved)?;
        let count = storage
            .statistics()
            .row_count()
            .and_then(|stat| stat.value().copied())
            .and_then(|n| usize::try_from(n).ok())
            .unwrap_or(0);
        Ok(count)
    }
}

impl Database {
    /// Every table in the database, unqualified, in creation order.
    ///
    /// Unqualified because that is what a person typing `.tables` wants to read and what they would
    /// then type into a query. Two tables of the same name in different schemas both appear, which
    /// is the same thing DuckDB's `.tables` does.
    ///
    /// # Panics
    /// If a load requires reopening the database. Use [`Self::try_table_names`] to handle this error.
    #[must_use]
    pub fn table_names(&self) -> Vec<String> {
        require_catalog(self.try_table_names())
    }

    /// Lists table names in creation order.
    ///
    /// # Errors
    /// If a load requires reopening the database.
    pub fn try_table_names(&self) -> Result<Vec<String>> {
        self.try_with_catalog(|catalog| {
            catalog.tables().map(|table| table.name().table.clone()).collect()
        })
    }
}

impl Database {
    /// The `CREATE TABLE` that would define a table as it stands.
    ///
    /// Built from the catalog rather than remembered from the statement that made it, so a table
    /// defined by [`Database::create_table`] describes itself as well as one defined by SQL. It
    /// carries the column names, the types and `NOT NULL`, and nothing else, because nothing else
    /// is in the catalog yet. Defaults, primary keys and check constraints appear here the day the
    /// catalog holds them.
    ///
    /// # Errors
    ///
    /// If the name does not resolve or the table does not exist.
    pub fn table_sql(&self, name: &str) -> Result<String> {
        let snapshot = self.shared.entry_snapshot();
        let parts: Vec<&str> = name.split('.').collect();
        let state = self.shared.checked_read()?;
        let resolved = state.catalog.resolve(snapshot.search(), &parts)?;
        let table = state.catalog.table(&resolved)?;
        let columns: Vec<String> = table
            .columns()
            .iter()
            .map(|field| {
                let null = if field.not_null { " NOT NULL" } else { "" };
                format!("{} {}{null}", field.name, field.ty)
            })
            .collect();
        Ok(format!("CREATE TABLE {}({});", resolved.table, columns.join(", ")))
    }
}

impl Database {
    /// Runs one query and returns every row it produced.
    ///
    /// The same call as [`crate::Connection::query`], for a program that has one database and no reason to
    /// name a connection.
    ///
    /// The query timeout in [`Database::config`] applies, and nothing can interrupt it, because an
    /// interrupt needs somebody holding the other end of a token and a bare database hands out no
    /// token. [`crate::Connection::interrupt`] is that other end.
    ///
    /// # Errors
    ///
    /// A parse error, a binder error, or anything the operators raise while running, which is
    /// mostly cast failures and arithmetic that leaves the range of its type.
    pub fn query(&self, sql: &str) -> Result<QueryResult> {
        let shared = self.shared.statement();
        shared
            .query(sql, &shared.default_query_context(sql))
            .map_err(|error| shared.process_error(error))
    }
}

impl Database {
    /// Runs one statement, which may change the database.
    ///
    /// # Errors
    ///
    /// A parse error, a binder error, a catalog error, or anything the operators raise.
    pub fn execute(&self, sql: &str) -> Result<QueryResult> {
        let shared = self.shared.statement();
        shared
            .execute(sql, &shared.default_query_context(sql))
            .map_err(|error| shared.process_error(error))
    }
}

impl Database {
    /// The plan for a query, in the textual form `docs/specs/history/07-execution.md` describes, without running
    /// it.
    ///
    /// The same plan `EXPLAIN` prints, without the estimates and as a `String` rather than a result
    /// set, which is what the plan tests and the optimizer work read. The text round trips:
    /// `brew_logical_planner::Plan::parse` of this string gives back the plan it was printed from, and that is
    /// why the estimates are not on it.
    ///
    /// # Errors
    ///
    /// A parse error or a binder error.
    pub fn plan(&self, sql: &str) -> Result<String> {
        self.shared.statement().plan(sql).map_err(|error| self.shared.process_error(error))
    }
}

impl Database {
    /// Runs a query and returns the single value it produced.
    ///
    /// A convenience for `SELECT count(*) FROM t` and the rest of the one cell queries, which are
    /// most of what a program embedded in something else asks.
    ///
    /// # Errors
    ///
    /// Everything [`Database::query`] can raise, plus an error if the result is not one row of one
    /// column.
    pub fn value(&self, sql: &str) -> Result<Value> {
        single(&self.query(sql)?)
    }
}

impl Database {
    /// Create an independent connection with validated initial settings.
    pub fn connect_with(&self, options: crate::SessionConfig) -> Result<crate::Connection> {
        self.shared.with_session_config(&options)
    }
}

impl Database {
    /// A stable view of the values visible to the next statement.
    #[must_use]
    pub fn config_snapshot(&self) -> crate::ConfigSnapshot {
        self.shared.entry_snapshot().config.as_ref().clone()
    }

    /// Run a single query with overrides that expire when the query returns.
    pub fn query_with(&self, sql: &str, options: crate::QueryConfig) -> Result<QueryResult> {
        drop(brew_common::notice::take());
        if crate::command::several(sql).is_some() {
            return Err(brew_common::Error::invalid_input("query_with requires one statement"));
        }
        let shared = self.shared.with_query_config(&options)?;
        let query_context = shared.default_query_context(sql);
        shared.query(sql, &query_context).map_err(|error| shared.process_error(error))
    }
}
