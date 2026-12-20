//! The database facade delegates ownership to brew-engine.
use crate::{Config, Connection, Prepared, QueryResult};
use brew_catalog::{Catalog, QualifiedName};
use brew_common::{Field, Memory, Result, Value};
/// A handle on a database and its original connection.
#[derive(Debug, Clone)]
pub struct Database {
    engine: brew_engine::Database,
}
impl Default for Database {
    fn default() -> Self {
        Self::new()
    }
}
impl Database {
    /// Add a scalar overload to this instance's function environment.
    pub fn register_scalar(
        &self,
        descriptor: crate::functions::FunctionDescriptor,
        function: std::sync::Arc<dyn crate::functions::ScalarFunction>,
    ) -> Result<crate::functions::FunctionId> {
        self.engine.register_scalar(descriptor, function)
    }
    /// An immutable registry snapshot; registration never mutates previously captured views.
    #[must_use]
    pub fn functions(&self) -> crate::functions::FunctionView {
        self.engine.functions()
    }
    /// Register a table function (and its declared aliases) on this database instance.
    ///
    /// # Errors
    /// Rejects conflicting names and aliases without publishing a partial registration.
    pub fn register_table_function(
        &self,
        function: std::sync::Arc<dyn crate::functions::TableFunction>,
    ) -> Result<crate::functions::FunctionId> {
        self.engine.register_table_function(function)
    }
    /// Register a replacement-scan hook invoked for unresolved single-part table names.
    pub fn register_replacement_scan(
        &self,
        hook: std::sync::Arc<dyn crate::functions::ReplacementScan>,
    ) {
        self.engine.register_replacement_scan(hook);
    }
    /// An immutable, lock-free snapshot of all registered table functions on this database.
    #[must_use]
    pub fn table_functions(&self) -> crate::functions::TableFunctionView {
        self.engine.table_functions()
    }

    /// An empty database with the default catalog and schema, held in memory.
    #[must_use]
    pub fn new() -> Self {
        Self::with_config(Config::default())
    }

    /// An empty database held in memory, opened with these settings.
    ///
    /// # Panics
    /// If the compiled-in function declarations conflict.
    #[must_use]
    pub fn with_config(config: Config) -> Self {
        crate::ensure_cask_store_registered();
        let functions = brew_engine::builtin_functions(brew_storage_file::register_builtins)
            .expect("the built-in function declarations must be unique");
        Self { engine: brew_engine::Database::with_functions(config, functions) }
    }

    /// What this database is running with now.
    ///
    /// By value rather than by reference, because `SET` changes it while the database is open and a
    /// reference into the settings would be a lock held for as long as the caller kept it. A
    /// `Config` is three numbers, so a copy costs nothing worth avoiding.
    #[must_use]
    pub fn config(&self) -> Config {
        self.engine.config()
    }

    /// What this database was opened with, which is what `RESET` puts a setting back to.
    #[must_use]
    pub fn opened_with(&self) -> Config {
        self.engine.opened_with()
    }

    /// The queries the compiled engine handed back to the vectorized engine, latest last, each as the
    /// refusal and then the statement.
    #[must_use]
    pub fn refusals(&self) -> Vec<String> {
        self.engine.refusals()
    }

    /// How many times the compiled engine's queries moved between its tiers from one morsel of a
    /// pipeline to the next, over this database's life, which only `SET qc_switch` makes them do.
    /// The tier differential reads it to know its switches landed inside live state.
    #[must_use]
    pub fn tier_switches(&self) -> brew_engine::Switches {
        self.engine.tier_switches()
    }

    /// How many pipeline functions have moved up from `direct` to `clif` while they ran, over the
    /// life of the process and not only this database's, since the compiles run on threads of
    /// their own and are counted when they are done.
    #[must_use]
    pub fn tier_ups(&self) -> u64 {
        self.engine.tier_ups()
    }

    /// One setting, by the name `SET` uses for it, in the spelling DuckDB prints.
    ///
    /// The Rust side of reading a setting back. `SELECT current_setting('threads')` is the SQL side
    /// and it answers with the same text, typed as whatever the setting holds.
    ///
    /// # Errors
    ///
    /// For a name that is not a setting, with the names there are.
    pub fn setting(&self, name: &str) -> Result<String> {
        self.engine.setting(name)
    }

    /// Which implementation runs at each seam, as this session has left it.
    ///
    /// The session half of the three surfaces. The other two reach the same place: a process flag
    /// is a `SET` the shell runs before anything else, and a per query hint is this with the
    /// query's own pins laid on top, which is [`Database::seams_for`].
    #[must_use]
    pub fn seams(&self) -> brew_common::seam::Settings {
        self.engine.seams()
    }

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
        self.engine.seams_for(sql)
    }

    /// The memory budget every query against this database is held to.
    ///
    /// One budget for the database rather than one per query, which is what
    /// [`Config::memory_limit`] means: two queries running at once share the limit rather than
    /// getting one each. Public because [`brew_common::Memory::used`] is the only way to see what
    /// is being held, and a program that sets a limit wants to know how close it is.
    #[must_use]
    pub fn memory(&self) -> &Memory {
        self.engine.memory()
    }

    /// Opens a database by name.
    ///
    /// `:memory:` and the empty string are an in memory database, which are DuckDB's two spellings
    /// of it. Anything else names a file in the Cask format, holding every table of the
    /// database. A name that does not exist yet is a database with nothing in it, and the file is
    /// written by `CHECKPOINT` and again when the last handle on the database goes away.
    ///
    /// # Errors
    ///
    /// When the file exists and is not a Cask database this build can read.
    pub fn open(path: &str) -> Result<Self> {
        Self::open_with(path, Config::default())
    }

    /// Opens a database by name, with these settings.
    ///
    /// # Errors
    ///
    /// When the file exists and is not a Cask database this build can read.
    pub fn open_with(path: &str, config: Config) -> Result<Self> {
        crate::ensure_cask_store_registered();
        let functions = brew_engine::builtin_functions(brew_storage_file::register_builtins)?;
        brew_engine::Database::open_with_functions(path, config, functions)
            .map(|engine| Self { engine })
    }

    /// Says that the statement about to run is the last one this database will be asked, so a
    /// read keeps what it decodes only when the same statement reads it again.
    ///
    /// What a read keeps is there for the next statement, and a program that runs one statement
    /// and exits, which is how a script or a benchmark uses the shell, never has one. The answers
    /// do not change, and a statement after this one is still answered, only without what the
    /// last one would have kept for it.
    pub fn last_statement(&self) {
        self.engine.last_statement()
    }

    /// A connection to this database.
    #[must_use]
    pub fn connect(&self) -> Connection {
        self.engine.connect()
    }

    /// Writes the file and hands back what went wrong, which dropping the database cannot do.
    ///
    /// The same write the last handle does on its way out, said out loud. A program that wants to
    /// know whether its last session reached the disk calls this, and one that does not gets the
    /// write anyway and never hears about a failure, which is the best a `Drop` can manage.
    ///
    /// Safe to call and then drop, because a checkpoint over a file that already holds exactly what
    /// the catalog does returns without writing anything. Safe to call while other handles are
    /// open too: it writes what the catalog says now, and the handle that goes out last writes
    /// whatever has changed since.
    ///
    /// # Errors
    ///
    /// Everything `CHECKPOINT` raises. An in memory database and a read only one both have nothing
    /// to write and are always `Ok`.
    pub fn close(self) -> Result<()> {
        self.engine.close()
    }

    /// Parses a statement so it can be run more than once, with values for its parameters.
    ///
    /// The same call as [`Connection::prepare`].
    ///
    /// # Errors
    ///
    /// A parse error. A name that does not resolve or a type that does not work out is an error at
    /// execution rather than here, because a parameter has no type until it has a value.
    pub fn prepare(&self, sql: &str) -> Result<Prepared> {
        self.engine.prepare(sql)
    }

    /// Reads the catalog.
    ///
    /// A closure rather than a returned reference, because the catalog is behind a lock and a
    /// reference out of it would outlive the guard. The lock is held for the call and no longer.
    ///
    /// # Panics
    /// If a load requires reopening the database. Use [`Self::try_with_catalog`] to handle this error.
    pub fn with_catalog<T>(&self, read: impl FnOnce(&Catalog) -> T) -> T {
        self.engine.with_catalog(read)
    }

    /// Reads the catalog while holding the state guard.
    ///
    /// # Errors
    /// If a load requires reopening the database, the closure is never called.
    pub fn try_with_catalog<T>(&self, read: impl FnOnce(&Catalog) -> T) -> Result<T> {
        self.engine.try_with_catalog(read)
    }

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
        self.engine.with_catalog_mut(write)
    }

    /// Writes the catalog once, with the same deferred checkpoint errors as [`Self::with_catalog_mut`].
    ///
    /// # Errors
    /// If a load requires reopening the database, the closure is never called.
    /// If preparing storage fails after the call, the old catalog and tables are restored.
    /// The closure's return value is opaque, including when it is itself a `Result`.
    pub fn try_with_catalog_mut<T>(&self, write: impl FnOnce(&mut Catalog) -> T) -> Result<T> {
        self.engine.try_with_catalog_mut(write)
    }

    /// Registers a pluggable [`brew_storage::engine::StorageEngine`] factory on this database.
    pub fn register_storage_engine(
        &self,
        engine: std::sync::Arc<dyn brew_storage::engine::StorageEngine>,
    ) {
        self.engine.register_storage_engine(engine);
    }

    /// Registers an external [`brew_storage::engine::TableStorage`] under `name`, creating matching
    /// catalog metadata from `storage.schema()`.
    ///
    /// # Errors
    ///
    /// Returns a catalog error if the target catalog/schema does not exist or a table with the same
    /// name already exists.
    pub fn register_table_storage(
        &self,
        name: QualifiedName,
        storage: std::sync::Arc<dyn brew_storage::engine::TableStorage>,
    ) -> Result<()> {
        self.engine.register_table_storage(name, storage)
    }

    /// Reads the [`brew_storage::engine::TableStorage`] backing `name` under the database read lock.
    ///
    /// # Errors
    ///
    /// Returns a catalog error if `name` does not exist.
    pub fn with_table_storage<T>(
        &self,
        name: &QualifiedName,
        read: impl FnOnce(&dyn brew_storage::engine::TableStorage) -> T,
    ) -> Result<T> {
        self.engine.with_table_storage(name, read)
    }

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
        self.engine.create_table(name, columns)
    }

    /// Drops a table.
    ///
    /// # Errors
    ///
    /// If the name does not resolve or the table does not exist.
    pub fn drop_table(&self, name: &str) -> Result<()> {
        self.engine.drop_table(name)
    }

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
        self.engine.append(name, rows)
    }

    /// An [`Appender`](crate::Appender) on a table, which takes rows a value at a time and
    /// writes them at [`flush`](crate::Appender::flush) and [`close`](crate::Appender::close).
    ///
    /// # Errors
    ///
    /// If the name does not resolve to a table.
    pub fn appender(&self, name: &str) -> Result<crate::Appender> {
        self.engine.appender(name)
    }

    /// How many rows a table holds.
    ///
    /// # Errors
    ///
    /// If the name does not resolve or the table does not exist.
    pub fn table_len(&self, name: &str) -> Result<usize> {
        self.engine.table_len(name)
    }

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
        self.engine.table_names()
    }

    /// Lists table names in creation order.
    ///
    /// # Errors
    /// If a load requires reopening the database.
    pub fn try_table_names(&self) -> Result<Vec<String>> {
        self.engine.try_table_names()
    }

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
        self.engine.table_sql(name)
    }

    /// Runs one query and returns every row it produced.
    ///
    /// The same call as [`Connection::query`], for a program that has one database and no reason to
    /// name a connection.
    ///
    /// The query timeout in [`Database::config`] applies, and nothing can interrupt it, because an
    /// interrupt needs somebody holding the other end of a token and a bare database hands out no
    /// token. [`Connection::interrupt`] is that other end.
    ///
    /// # Errors
    ///
    /// A parse error, a binder error, or anything the operators raise while running, which is
    /// mostly cast failures and arithmetic that leaves the range of its type.
    pub fn query(&self, sql: &str) -> Result<QueryResult> {
        self.engine.query(sql)
    }

    /// Runs one statement, which may change the database.
    ///
    /// # Errors
    ///
    /// A parse error, a binder error, a catalog error, or anything the operators raise.
    pub fn execute(&self, sql: &str) -> Result<QueryResult> {
        self.engine.execute(sql)
    }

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
        self.engine.plan(sql)
    }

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
        self.engine.value(sql)
    }
}

/// A shared set of configuration definitions and global defaults for one or more databases.
#[derive(Debug, Clone)]
pub struct Runtime(brew_engine::Runtime);

impl Runtime {
    pub fn new(config: crate::GlobalConfig) -> Result<Self> {
        Self::with_registry(config, |_| Ok(()))
    }

    pub fn with_registry(
        config: crate::GlobalConfig,
        register: impl FnOnce(&mut crate::config::RegistryBuilder) -> Result<()>,
    ) -> Result<Self> {
        crate::ensure_cask_store_registered();
        brew_engine::Runtime::with_registry(config, register).map(Self)
    }

    #[must_use]
    pub fn registry(&self) -> &crate::config::ConfigRegistry {
        self.0.registry()
    }

    /// Open a file or use ":memory:" for a private in-memory database.
    pub fn open(&self, path: &str, config: crate::DatabaseConfig) -> Result<Database> {
        self.0.open(path, config).map(|engine| Database { engine })
    }
}

impl Database {
    pub fn connect_with(&self, config: crate::SessionConfig) -> Result<Connection> {
        self.engine.connect_with(config)
    }

    #[must_use]
    pub fn config_snapshot(&self) -> crate::ConfigSnapshot {
        self.engine.config_snapshot()
    }

    pub fn query_with(&self, sql: &str, config: crate::QueryConfig) -> Result<QueryResult> {
        self.engine.query_with(sql, config)
    }
}
