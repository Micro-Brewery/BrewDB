//! Operations used by the embedding facade.

use std::sync::PoisonError;

use brew_catalog::{Catalog, QualifiedName};
use brew_common::{Cancel, Error, Field, LogicalType, Result, Value};
use brew_vector::Chunk;

use crate::connection::single;
use crate::prepared::Prepared;
use crate::result::QueryResult;

use crate::database::*;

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
            return Ok(self.shared.read().catalog.clustering());
        }
        match crate::settings::search_setting(name) {
            Some(true) => return Ok(self.shared.read().catalog.default_schema().to_string()),
            Some(false) => return Ok(self.shared.read().catalog.search_path()),
            None => {}
        }
        self.shared.reading(name, |settings| settings.value(name))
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
        self.shared.instance.settings.seams()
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
    pub fn with_catalog<T>(&self, read: impl FnOnce(&Catalog) -> T) -> T {
        read(&self.shared.read().catalog)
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
    pub fn with_catalog_mut<T>(&self, write: impl FnOnce(&mut Catalog) -> T) -> T {
        let writing = self.shared.writing();
        self.shared.unlogged();
        let written = {
            let mut state = self.shared.write();
            let written = write(&mut state.catalog);
            state.reconcile_after_catalog_mut();
            written
        };
        let _ = self.shared.settle(writing);
        written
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
        let parts: Vec<&str> = name.split('.').collect();
        let writing = self.shared.writing();
        self.shared.unlogged();
        let created = {
            let mut state = self.shared.write();
            state
                .catalog
                .resolve_for_create(&parts)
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
        let parts: Vec<&str> = name.split('.').collect();
        let writing = self.shared.writing();
        self.shared.unlogged();
        let dropped = {
            let mut state = self.shared.write();
            state.catalog.resolve(&parts).and_then(|name| state.drop_table(&name))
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
        let writing = self.shared.writing();
        let appended = self.append_held(name, rows);
        let settled = self.shared.settle(writing);
        appended.and(settled)
    }
}

impl Database {
    /// [`Database::append`] with the writer lock held, up to the commit.
    pub(crate) fn append_held(&self, name: &str, rows: &[Vec<Value>]) -> Result<()> {
        let parts: Vec<&str> = name.split('.').collect();
        let mut state = self.shared.write();
        let resolved = state.catalog.resolve(&parts)?;
        let (meta, cask) = state.table_mut(&resolved)?;
        let types: Vec<LogicalType> = meta.columns().iter().map(|field| field.ty.clone()).collect();
        // Rows whose values already have their columns' types go in as they are, which is the
        // common case, and only a batch with something to convert is copied.
        let fits = |value: &Value, ty: &LogicalType| value.is_null() || &value.logical_type() == ty;
        if rows
            .iter()
            .all(|row| row.len() == types.len() && row.iter().zip(&types).all(|(v, t)| fits(v, t)))
        {
            cask.append_rows(rows)?;
            self.shared.stage_rows(&resolved, meta.columns(), rows);
            return Ok(());
        }
        let mut converted = Vec::with_capacity(rows.len());
        for (index, row) in rows.iter().enumerate() {
            if row.len() != types.len() {
                return Err(Error::invalid_input(format!(
                    "row {index} has {} values and the table has {} columns",
                    row.len(),
                    types.len()
                )));
            }
            let row = row
                .iter()
                .zip(&types)
                .map(|(value, ty)| brew_functions::common::cast::cast_value(value, ty, false))
                .collect::<Result<Vec<Value>>>()?;
            converted.push(row);
        }
        cask.append_rows(&converted)?;
        self.shared.stage_rows(&resolved, meta.columns(), &converted);
        Ok(())
    }
}

impl Database {
    /// Resolves metadata for the facade appender on this connection.
    #[doc(hidden)]
    pub fn appender_target(&self, name: &str) -> Result<crate::connection::LoadTarget> {
        let parts: Vec<&str> = name.split('.').collect();
        let state = self.shared.read();
        let resolved = state.catalog.resolve(&parts)?;
        let table = state.catalog.table(&resolved)?;
        let fields = table.columns().to_vec();
        let defaults = (0..fields.len()).map(|at| table.default(at).map(str::to_owned)).collect();
        drop(state);
        Ok(crate::connection::LoadTarget::new(resolved, fields, defaults))
    }
}

impl Database {
    /// Writes chunks a facade appender built, the way an `INSERT` of the same rows
    /// would: `CHECK`, `NOT NULL`, keys and foreign keys, then the log, then the commit.
    pub fn append_chunks(&self, name: &QualifiedName, chunks: Vec<Chunk>) -> Result<()> {
        let writing = self.shared.writing();
        let appended = self.shared.append_chunks(name, chunks);
        let settled = self.shared.settle(writing);
        appended.and(settled)
    }
}

impl Database {
    /// How many rows a table holds.
    ///
    /// # Errors
    ///
    /// If the name does not resolve or the table does not exist.
    pub fn table_len(&self, name: &str) -> Result<usize> {
        let parts: Vec<&str> = name.split('.').collect();
        let state = self.shared.read();
        let resolved = state.catalog.resolve(&parts)?;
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
    #[must_use]
    pub fn table_names(&self) -> Vec<String> {
        self.shared.read().catalog.tables().map(|table| table.name().table.clone()).collect()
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
        let parts: Vec<&str> = name.split('.').collect();
        let state = self.shared.read();
        let resolved = state.catalog.resolve(&parts)?;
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
        self.shared
            .query(sql, &self.shared.token(sql))
            .map_err(|error| self.shared.process_error(error))
    }
}

impl Database {
    /// Runs one statement, which may change the database.
    ///
    /// # Errors
    ///
    /// A parse error, a binder error, a catalog error, or anything the operators raise.
    pub fn execute(&self, sql: &str) -> Result<QueryResult> {
        self.shared
            .execute(sql, &self.shared.token(sql))
            .map_err(|error| self.shared.process_error(error))
    }
}

impl Database {
    /// The plan for a query, in the textual form `docs/specs/07-execution.md` describes, without running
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
        self.shared.plan(sql).map_err(|error| self.shared.process_error(error))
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
