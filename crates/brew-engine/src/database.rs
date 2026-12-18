//! Instance assembly, resources and database lifetime.

use std::collections::{BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock};

use brew_catalog::{CatalogHandle, CatalogManager, QualifiedName};
use brew_common::memory::MemoryControl;
use brew_common::{Memory, Result};
use brew_pipeline::{Pool, keep_pages};
use brew_storage::engine::{StorageEngine, TableStorage};
use brew_storage::memory_engine::InMemoryStorageEngine;
use brew_storage::{ReadGuard, ReadMostly, WriteGuard};

use crate::config::Config;
use crate::connection::Connection;
use crate::persistence::{Flight, Journal};
use crate::settings::Settings;
use crate::state::DatabaseState;
use brew_txn::Manager;

use crate::persistence::{
    Upkeep, attached_files, persist, persist_main, recover_database, restore_catalog,
};
use crate::query::CachedCaskAggregate;
use crate::session::*;

/// The name that means no file, which is DuckDB's spelling and SQLite's before it.
pub(crate) const MEMORY: &str = ":memory:";

/// An in process database.
///
/// One catalog, held in memory, with no file behind it. `ATTACH` and the storage format are E2, and
/// the shape of this type does not change when they arrive: a database with a file behind it is a
/// catalog whose tables read from a block manager rather than from a `Vec` of chunks, which is a
/// change under [`brew_storage::engine::TableStorage`] and not a change here.
///
/// A handle rather than the thing itself. Cloning one is cheap and gives another handle on the same
/// database, and [`Database::connect`] gives a [`Connection`], which is the same sharing with a
/// name that says what it is for. The catalog is behind a lock, so every method here takes `&self`
/// and a write from one thread is serialized against a read from another rather than refused by the
/// compiler. That is what an embedded database has to do, because the program embedding it is the
/// one that decided how many threads it has.
#[derive(Debug, Clone)]
pub struct Database {
    pub(crate) shared: Shared,
}

/// The state one database is, however many handles are on it.
#[derive(Debug, Clone)]
pub(crate) struct Shared {
    pub(crate) bound: Option<Arc<BoundConfig>>,
    pub(crate) instance: Arc<DatabaseInstance>,
    /// The connection this handle speaks for. A [`Database`] is a connection of its own, and each
    /// [`Database::connect`] makes another.
    pub(crate) conn: Arc<Conn>,
}

impl Shared {
    pub(crate) fn function_view(&self) -> brew_functions::common::FunctionView {
        self.instance.functions.lock().unwrap_or_else(PoisonError::into_inner).view()
    }

    pub(crate) fn replacement_scans(&self) -> Vec<Arc<dyn brew_functions::table::ReplacementScan>> {
        self.instance.replacement_scans.lock().unwrap_or_else(PoisonError::into_inner).clone()
    }
    pub(crate) fn bind_context<'a>(
        &self,
        state: &'a DatabaseState,
        session: &'a brew_common::Session,
    ) -> brew_logical_planner::BindContext<'a> {
        brew_logical_planner::BindContext::new(&state.catalog, session)
            .with_table_resolver(state)
            .with_functions(self.function_view())
            .with_replacement_scans(self.replacement_scans())
    }

    pub(crate) fn bind_sql_statement(
        &self,
        stmt: &dyn brew_parser::statement::SqlStatement,
        state: &DatabaseState,
        parameters: &brew_logical_planner::bind::Parameters,
        session: &brew_common::Session,
    ) -> Result<brew_logical_planner::bind::Bound> {
        let bind = self.bind_context(state, session);
        let ctx = brew_logical_planner::StatementContext::new(&bind, parameters);
        brew_logical_planner::Binder::bind(&ctx, stmt)
    }

    /// A handle on a new database, speaking for its first connection.
    pub(crate) fn first(instance: DatabaseInstance) -> Self {
        let instance = Arc::new(instance);
        let conn = Arc::new(Conn::new(&instance, 0));
        Self { instance, conn, bound: None }
    }
}

impl Shared {
    /// A handle on the same database for a new connection.
    pub(crate) fn another(&self) -> Self {
        let worker = self.instance.workers.fetch_add(1, Ordering::Relaxed);
        let conn = Arc::new(Conn::new(&self.instance, worker));
        Self { instance: Arc::clone(&self.instance), conn, bound: None }
    }
}

#[derive(Debug)]
pub(crate) struct DatabaseInstance {
    pub(crate) functions: Mutex<brew_functions::common::FunctionRegistry>,
    pub(crate) replacement_scans: Mutex<Vec<Arc<dyn brew_functions::table::ReplacementScan>>>,
    /// Registered storage engine implementations, keyed by lowercase engine name.
    pub(crate) storage_engines: RwLock<HashMap<String, Arc<dyn StorageEngine>>>,
    pub(crate) transactions: Arc<Manager<DatabaseState, Flight>>,
    /// Held by whatever might write the file or change the catalog, for as long as it does, and
    /// always taken before the catalog lock.
    ///
    /// The catalog lock used to be this as well, which meant a load held it for writing from its
    /// first row to its last and no query could start on the same database until it was done. A
    /// load into a new table only has to change the catalog at the end, once its rows are in the
    /// file, so it takes this for the whole load and the catalog lock for writing only for the two
    /// ends, and reads can run while the rows go in. Every other writer takes this too, which is
    /// what stops a checkpoint or a second load from writing the file under the first one.
    pub(crate) writer: Mutex<()>,
    /// Never let a stale catalog overwrite a generation we could not install.
    pub(crate) load_error: std::sync::OnceLock<brew_common::Error>,
    /// How many connections were made after the first, which numbers the next one.
    pub(crate) workers: AtomicUsize,
    /// Told when a load has let go of the catalog, so a test can run a query in the middle of one.
    #[cfg(test)]
    pub(crate) loading: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    #[cfg(test)]
    pub(crate) load_fault: Mutex<Option<crate::insert::tests::Fault>>,
    pub(crate) path: Option<PathBuf>,
    /// Whether this database may write its file, which is [`Config::read_only`] turned around.
    ///
    /// Read in the two places the file is written, which is `CHECKPOINT` and the write on the way
    /// out below. Kept here rather than read back off the settings because the write on the way out
    /// happens while the database is being dropped, and a setting is a `SET` away from being
    /// something else by then.
    pub(crate) writable: bool,
    pub(crate) settings: Settings,
    pub(crate) memory: MemoryControl,
    pub(crate) pool: Pool,
    /// The pages every table of the file keeps between queries. One per database, and handed to
    /// the catalog each checkpoint opens, so a checkpoint does not start a second budget.
    pub(crate) pages: Arc<dyn brew_storage::persisted::PersistedPageCache>,
    /// The counts the last statement planned from, kept for the next one.
    ///
    /// What is stored carries the catalog generation it was read at, so the next statement can tell
    /// whether it is still current by comparing two numbers rather than by walking every table and
    /// every column again. A set that is out of date is replaced, and one that is not is handed on
    /// as it is, which is safe to do because nothing writes to a set after it is built.
    ///
    /// The lock is its own rather than the catalog's because this is not part of the catalog, and it
    /// is never contended: every caller is already holding the catalog lock when it gets here.
    pub(crate) facts: Mutex<Arc<brew_logical_planner::optimizer::estimate::Facts>>,
    /// The relationships the last statement planned from, kept for the next one.
    ///
    /// Cached the same way and for the same reason, and on one more key: what is declared comes
    /// from a setting, so a `SET graph_links` between two statements has to be seen even when the
    /// catalog has not moved. The pair that is stored is the generation and the setting text the
    /// list was read at, and either one changing rereads it.
    pub(crate) relationships:
        Mutex<(u64, String, Arc<Vec<brew_logical_planner::optimizer::link::Linked>>)>,
    /// The Parquet files this database tried to mirror and could not, with the options they were
    /// read under, so that a file whose load fails pays for the failure once and not on every
    /// query. See [`crate::mirror`].
    pub(crate) declined: Mutex<BTreeSet<(String, bool)>>,
    /// A successful setting statement invalidates the one cached Cask aggregate plan.
    pub(crate) settings_revision: AtomicU64,
    pub(crate) cask_aggregate_plan: Mutex<Option<CachedCaskAggregate>>,
    /// What the compiled engine handed back under `SET engine = 'compiled'`, one line per query
    /// and the latest [`REFUSALS_KEPT`] of them, for [`Database::refusals`].
    pub(crate) refusals: Mutex<Vec<String>>,
    /// How many times the compiled engine's queries moved between its tiers, for
    /// [`Database::tier_switches`].
    pub(crate) switches: Mutex<brew_exec_compiled::Switches>,
    /// Whether a trigger was ever made here, which is what every `INSERT`, `UPDATE` and `DELETE`
    /// asks before it looks for one. Never set back, since a trigger in a transaction that rolled
    /// back costs a look and nothing more.
    pub(crate) triggered: AtomicBool,
}

/// The file is written when the last handle on the database goes away.
///
/// A table created in one run is in the file for the next one without anybody having to say
/// `CHECKPOINT`, which is what DuckDB does and what a program embedding a database expects of it.
/// This runs once however many handles and connections there were, because the state is behind an
/// `Arc` and this is the drop of the thing inside it.
///
/// The error is swallowed, because a `Drop` has nowhere to put one. [`Database::close`] is the same
/// write with the error handed back, for a program that wants to know. Nothing is written for an in
/// memory database, which has no file, or for a read only one, which was asked not to.
impl Drop for DatabaseInstance {
    fn drop(&mut self) {
        // What the transactions still open changed is in their own states, so this one is only
        // what was committed.
        let state = &mut *self.transactions.committed();
        if let Some(path) =
            self.path.as_ref().filter(|_| self.writable && self.load_error.get().is_none())
        {
            let journal = &mut *self.transactions.journal();
            let upkeep = Upkeep::of(&self.settings.current());
            let _ = persist_main(path, state, &self.pages, journal, true, &upkeep);
        }
        // Every attached file gets the same write, which is what the pin does for one that was
        // never detached.
        for (name, path) in attached_files(&state.catalog) {
            let _ = persist(&path, state, &self.pages, &name);
        }
    }
}

impl Default for Database {
    fn default() -> Self {
        Self::new()
    }
}

/// The two things a database sets up before it will run anything, neither of which is per query.
///
/// The threads are the obvious one. The other is the system allocator, which by default hands every
/// large block back to the kernel the moment a query is done with it and then faults the same pages
/// in again on the next one, and which is asked here to stop. Both of them are process wide or
/// database wide rather than query wide, both of them are cheap to set and expensive to find out
/// about later, and opening a database is the one place that knows a query is coming.
/// How many bytes of pages a database keeps between queries, which is half of its memory limit.
///
/// Half, because the other half is what a query's hash tables and sorts get, and those have to
/// spill when they run out while a page that is let go can always be read again. No limit keeps
/// every page, which is what DuckDB does too.
pub(crate) fn page_budget(limit: Option<u64>) -> usize {
    limit.map_or(usize::MAX, |limit| usize::try_from(limit / 2).unwrap_or(usize::MAX))
}

pub(crate) fn runtime(config: &Config) -> Pool {
    keep_pages();
    let pool = Pool::new(config.threads());
    if config.yielding() { pool.yielding() } else { pool }
}

impl Database {
    /// Register one scalar overload for this database. Existing bound plans retain their lease;
    /// new bindings and cached descriptions observe the new registry version.
    pub fn register_scalar(
        &self,
        descriptor: brew_expr::function::FunctionDescriptor,
        function: Arc<dyn brew_expr::function::ScalarFunction>,
    ) -> Result<brew_expr::function::FunctionId> {
        let snapshot = self.shared.entry_snapshot();
        let state = self.shared.checked_read()?;
        if std::iter::once(&descriptor.name).chain(&descriptor.aliases).any(|name| {
            brew_logical_planner::bind::registration_name_conflict(
                name,
                &state.catalog,
                snapshot.search(),
            )
        }) {
            return Err(brew_common::Error::binder(
                "user registration conflicts with a builtin function name",
            ));
        }
        let mut registry =
            self.shared.instance.functions.lock().unwrap_or_else(PoisonError::into_inner);
        let selected = registry.register_scalar(descriptor, function)?;
        self.shared.instance.settings_revision.fetch_add(1, Ordering::Relaxed);
        Ok(selected.id())
    }
    /// Capture a read-only function registry view.
    #[must_use]
    pub fn functions(&self) -> brew_functions::common::FunctionView {
        self.shared.function_view()
    }

    /// Register a table function (including any declared aliases) on this database instance.
    ///
    /// # Errors
    /// Rejects aliases or names already owned by a table function or table macro.
    pub fn register_table_function(
        &self,
        function: Arc<dyn brew_functions::table::TableFunction>,
    ) -> Result<brew_expr::function::FunctionId> {
        // Keep the extension alive until both guards drop. On a name conflict its
        // destructor may call back into the database to inspect other functions.
        let registration = brew_functions::table::TableRegistration::new(Arc::clone(&function))?;
        let snapshot = self.shared.entry_snapshot();
        let state = self.shared.checked_read()?;
        for name in registration.names() {
            if matches!(name, "query" | "query_table" | "test_all_types" | "test_vector_types")
                || state.catalog.resolve_macro(snapshot.search(), &[name], Some(true)).is_some()
            {
                return Err(brew_common::Error::binder(format!(
                    "table function registration conflict for {name}"
                )));
            }
        }
        let mut functions =
            self.shared.instance.functions.lock().unwrap_or_else(PoisonError::into_inner);
        let id = functions.register_table(registration)?;
        self.shared.instance.settings_revision.fetch_add(1, Ordering::Relaxed);
        Ok(id)
    }

    /// Register a replacement-scan hook invoked for unresolved single-part table names.
    pub fn register_replacement_scan(&self, hook: Arc<dyn brew_functions::table::ReplacementScan>) {
        self.shared
            .instance
            .replacement_scans
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(hook);
        self.shared.instance.settings_revision.fetch_add(1, Ordering::Relaxed);
    }

    /// Registers a pluggable [`StorageEngine`] on this database instance under its name.
    pub fn register_storage_engine(&self, engine: Arc<dyn StorageEngine>) {
        self.shared
            .instance
            .storage_engines
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(engine.name().to_ascii_lowercase(), engine);
        self.shared.instance.settings_revision.fetch_add(1, Ordering::Relaxed);
    }

    /// Registers an external [`TableStorage`] under `name`, creating its matching catalog metadata
    /// from `storage.schema()`.
    ///
    /// # Errors
    ///
    /// Returns an error if the target catalog/schema does not exist or the table name already exists.
    pub fn register_table_storage(
        &self,
        name: QualifiedName,
        storage: Arc<dyn TableStorage>,
    ) -> Result<()> {
        let writing = self.shared.writing();
        self.shared.check_catalog_available()?;
        self.shared.conn.txn.unlogged();
        let registered = {
            let mut state = self.shared.write();
            state.register_table_storage(name, storage)
        };
        let settled = self.shared.settle(writing);
        registered.and(settled)
    }

    /// Inspects the [`TableStorage`] backing `name` under a read guard.
    ///
    /// # Errors
    ///
    /// Returns an error if `name` does not resolve to an existing table.
    pub fn with_table_storage<T>(
        &self,
        name: &QualifiedName,
        f: impl FnOnce(&dyn TableStorage) -> T,
    ) -> Result<T> {
        let state = self.shared.checked_read()?;
        let storage = state.table_storage(name)?;
        Ok(f(storage))
    }

    /// Capture an immutable, lock-free snapshot of all registered table functions.
    #[must_use]
    pub fn table_functions(&self) -> brew_functions::table::TableFunctionView {
        self.shared.function_view().tables().clone()
    }

    /// An empty database with the default catalog and schema, held in memory.
    #[must_use]
    pub fn new() -> Self {
        Self::with_config(Config::default())
    }
}

impl Database {
    /// An empty database held in memory, opened with these settings.
    ///
    /// # Panics
    ///
    /// If the compiled-in default function set contains conflicting definitions.
    #[must_use]
    pub fn with_config(config: Config) -> Self {
        let functions =
            crate::functions::builtins().expect("default function set has no conflicts");
        Self::with_functions(config, functions)
    }

    /// Build an in-memory instance with the function set assembled by the caller.
    #[must_use]
    pub fn with_functions(
        config: Config,
        functions: brew_functions::common::FunctionRegistry,
    ) -> Self {
        Self::in_memory(Settings::new(config), functions)
    }

    fn in_memory(settings: Settings, functions: brew_functions::common::FunctionRegistry) -> Self {
        crate::ensure_runtime_registered();
        let config = settings.config();
        let memory = MemoryControl::new(config.memory_limit(), settings.runtime.memory.as_ref());
        let pool = runtime(&config);
        let writable = !config.read_only();
        let mut storage_engines: HashMap<String, Arc<dyn StorageEngine>> = HashMap::new();
        storage_engines.insert("memory".to_string(), Arc::new(InMemoryStorageEngine::new()));
        let instance = DatabaseInstance {
            functions: Mutex::new(functions),
            replacement_scans: Mutex::default(),
            storage_engines: RwLock::new(storage_engines),
            transactions: Manager::new(DatabaseState::new(), None),
            writer: Mutex::default(),
            load_error: Default::default(),
            workers: AtomicUsize::new(1),
            #[cfg(test)]
            loading: Mutex::default(),
            #[cfg(test)]
            load_fault: Mutex::default(),
            path: None,
            writable,
            settings,
            memory,
            pool,
            pages: crate::persisted_store().new_page_cache(None),
            facts: Mutex::default(),
            relationships: Mutex::default(),
            declined: Mutex::default(),
            settings_revision: AtomicU64::new(0),
            cask_aggregate_plan: Mutex::default(),
            refusals: Mutex::default(),
            switches: Mutex::default(),
            triggered: AtomicBool::new(false),
        };
        Self { shared: Shared::first(instance) }
    }
}

impl Database {
    /// What this database is running with now.
    ///
    /// By value rather than by reference, because `SET` changes it while the database is open and a
    /// reference into the settings would be a lock held for as long as the caller kept it. A
    /// `Config` is three numbers, so a copy costs nothing worth avoiding.
    #[must_use]
    pub fn config(&self) -> Config {
        self.shared.instance.settings.config()
    }
}

impl Database {
    /// What this database was opened with, which is what `RESET` puts a setting back to.
    #[must_use]
    pub fn opened_with(&self) -> Config {
        self.shared.instance.settings.defaults()
    }
}

impl Database {
    /// The memory budget every query against this database is held to.
    ///
    /// One budget for the database rather than one per query, which is what
    /// [`Config::memory_limit`] means: two queries running at once share the limit rather than
    /// getting one each. Public because [`brew_common::Memory::used`] is the only way to see what
    /// is being held, and a program that sets a limit wants to know how close it is.
    #[must_use]
    pub fn memory(&self) -> &Memory {
        &self.shared.instance.memory
    }
}

impl Database {
    /// Opens a database by name.
    ///
    /// `:memory:` and the empty string are an in memory database, which are DuckDB's two spellings
    /// of it. Anything else names a file in brew's own Cask format, holding every table of the
    /// database. A name that does not exist yet is a database with nothing in it, and the file is
    /// written by `CHECKPOINT` and again when the last handle on the database goes away.
    ///
    /// # Errors
    ///
    /// When the file exists and is not a Cask database this build can read.
    pub fn open(path: &str) -> Result<Self> {
        Self::open_with(path, Config::default())
    }
}

impl Database {
    /// Opens a database by name, with these settings.
    ///
    /// # Errors
    ///
    /// When the file exists and is not a Cask database this build can read.
    pub fn open_with(path: &str, config: Config) -> Result<Self> {
        Self::open_with_functions(path, config, crate::functions::builtins()?)
    }

    /// Open an instance with a private set of registered functions.
    ///
    /// # Errors
    /// Returns an error if the database cannot be opened or recovered.
    pub fn open_with_functions(
        path: &str,
        config: Config,
        functions: brew_functions::common::FunctionRegistry,
    ) -> Result<Self> {
        Self::open_configured(path, Settings::new(config), functions)
    }

    pub(crate) fn open_configured(
        path: &str,
        settings: Settings,
        functions: brew_functions::common::FunctionRegistry,
    ) -> Result<Self> {
        crate::ensure_runtime_registered();
        let config = settings.config();
        if path.is_empty() || path == MEMORY {
            return Ok(Self::in_memory(settings, functions));
        }
        let path = PathBuf::from(path);
        let mut state = DatabaseState::new();
        let pages =
            crate::persisted_store().new_page_cache(Some(page_budget(config.memory_limit())));
        let writable = !config.read_only();
        let anchor = restore_catalog(&mut state, &path, &pages)?;
        let journal = recover_database(&mut state, &path, anchor.as_ref(), writable, &settings)?;
        let memory = MemoryControl::new(config.memory_limit(), settings.runtime.memory.as_ref());
        let pool = runtime(&config);
        let mut storage_engines: HashMap<String, Arc<dyn StorageEngine>> = HashMap::new();
        storage_engines.insert("memory".to_string(), Arc::new(InMemoryStorageEngine::new()));
        let instance = DatabaseInstance {
            functions: Mutex::new(functions),
            replacement_scans: Mutex::default(),
            storage_engines: RwLock::new(storage_engines),
            transactions: Manager::new(state, journal),
            writer: Mutex::default(),
            load_error: Default::default(),
            workers: AtomicUsize::new(1),
            #[cfg(test)]
            loading: Mutex::default(),
            #[cfg(test)]
            load_fault: Mutex::default(),
            path: Some(path),
            writable,
            settings,
            memory,
            pool,
            pages,
            facts: Mutex::default(),
            relationships: Mutex::default(),
            declined: Mutex::default(),
            settings_revision: AtomicU64::new(0),
            cask_aggregate_plan: Mutex::default(),
            refusals: Mutex::default(),
            switches: Mutex::default(),
            triggered: AtomicBool::new(false),
        };
        Ok(Self { shared: Shared::first(instance) })
    }
}

impl Database {
    /// Says that the statement about to run is the last one this database will be asked, so a
    /// read keeps what it decodes only when the same statement reads it again.
    ///
    /// What a read keeps is there for the next statement, and a program that runs one statement
    /// and exits, which is how a script or a benchmark uses the shell, never has one. The answers
    /// do not change, and a statement after this one is still answered, only without what the
    /// last one would have kept for it.
    pub fn last_statement(&self) {
        self.shared.instance.pages.last_statement();
    }
}

impl Database {
    /// Exposes a snapshot of all attached databases through the pure [`CatalogManager`] contract.
    ///
    /// # Errors
    /// Returns an error if an attached catalog snapshot cannot be registered.
    pub fn catalog_snapshot_manager(&self) -> Result<CatalogManager> {
        let catalog = self.try_with_catalog(Clone::clone)?;
        let db_names: Vec<(String, bool)> = catalog
            .databases()
            .iter()
            .map(|db| {
                let internal = db.name().eq_ignore_ascii_case(brew_catalog::SYSTEM_CATALOG)
                    || db.name().eq_ignore_ascii_case(brew_catalog::TEMP_CATALOG);
                (db.name().to_owned(), internal)
            })
            .collect();
        let shared = Arc::new(RwLock::new(catalog));
        let manager = CatalogManager::new();
        for (name, internal) in db_names {
            let adapter = CatalogHandle::open(
                Arc::clone(&shared),
                &name,
                internal,
                self.config().read_only(),
            )?;
            manager.attach(Arc::new(adapter));
        }
        Ok(manager)
    }
}

impl Database {
    /// A connection to this database.
    #[must_use]
    pub fn connect(&self) -> Connection {
        Connection::new(self.shared.another())
    }
}

impl Database {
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
        let Some(path) =
            self.shared.instance.path.as_ref().filter(|_| self.shared.instance.writable)
        else {
            return Ok(());
        };
        let path = path.clone();
        let _writing = self.shared.writing();
        self.shared.check_catalog_available()?;
        let mut state = self.shared.committed();
        let mut journal = self.shared.committed_journal();
        let upkeep = Upkeep::of(&self.shared.config_snapshot());
        persist_main(&path, &mut state, &self.shared.instance.pages, &mut journal, true, &upkeep)?;
        drop(journal);
        for (name, path) in attached_files(&state.catalog) {
            persist(&path, &mut state, &self.shared.instance.pages, &name)?;
        }
        Ok(())
    }
}

impl Shared {
    pub(crate) fn check_catalog_available(&self) -> Result<()> {
        self.instance.load_error.get().map_or(Ok(()), |error| Err(error.clone()))
    }

    /// Publication may invalidate the catalog while a reader waits for the
    /// state guard. Check after acquiring it, before returning any metadata.
    pub(crate) fn checked_read(&self) -> Result<ReadGuard<'_, DatabaseState>> {
        let state = self.read();
        self.check_catalog_available()?;
        Ok(state)
    }

    /// The database state, for reading.
    ///
    /// The lock is a [`ReadMostly`], so a read writes only the reader's own slot, and nothing is
    /// poisoned. A panic while the state was held leaves it as it was, and the state is a `Vec`
    /// of chunks rather than an invariant somebody was halfway through breaking, so refusing every
    /// later query would turn one panicked query into a dead database.
    ///
    /// Inside a transaction that is the transaction's own state, taken here the first time it is
    /// asked for.
    pub(crate) fn read(&self) -> ReadGuard<'_, DatabaseState> {
        self.state().read()
    }
}

impl Shared {
    /// The database state, for writing. The transaction's own inside one, as [`Shared::read`] says.
    pub(crate) fn write(&self) -> WriteGuard<'_, DatabaseState> {
        self.state().write()
    }
}

impl Shared {
    /// The committed state, whatever transaction is open, for what writes the file.
    pub(crate) fn committed(&self) -> WriteGuard<'_, DatabaseState> {
        self.instance.transactions.committed()
    }
}

impl Shared {
    /// The log of the committed state, whatever transaction is open.
    pub(crate) fn committed_journal(&self) -> MutexGuard<'_, Option<Journal>> {
        self.instance.transactions.journal()
    }
}

impl Shared {
    /// The state this connection's statements run against, taking the transaction's snapshot
    /// when one is open and has not taken it yet.
    pub(crate) fn state(&self) -> &ReadMostly<DatabaseState> {
        self.conn.txn.state()
    }
}

impl Shared {
    /// The right to write the file and change the state, taken before the state lock. See
    /// `DatabaseInstance::writer`. Poisoning is ignored for the reason [`Shared::read`] gives.
    pub(crate) fn writing(&self) -> MutexGuard<'_, ()> {
        self.instance.writer.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::sync::mpsc;
    use std::time::Duration;

    use brew_common::Value;

    use brew_io::{Crash, Filesystem, Op, OpenMode, SimFilesystem};

    use super::Database;
    use crate::persistence::publish;

    #[test]
    fn rejected_table_function_drops_outside_registry_lock() {
        use brew_functions::table::{TableFunction, TableFunctionArgs, TableFunctionBindData};
        use brew_storage::table_scanner::{ScanRequest, TableScanner};
        use std::sync::Arc;

        #[derive(Debug)]
        struct Conflict(Database);

        impl TableFunction for Conflict {
            fn name(&self) -> &str {
                "range"
            }
            fn bind(
                &self,
                _: &TableFunctionArgs,
            ) -> brew_common::Result<Arc<dyn TableFunctionBindData>> {
                unreachable!()
            }
            fn create_scanner(
                &self,
                _: &Arc<dyn TableFunctionBindData>,
                _: &ScanRequest,
            ) -> brew_common::Result<Arc<dyn TableScanner>> {
                unreachable!()
            }
        }

        impl Drop for Conflict {
            fn drop(&mut self) {
                // A blocking call to functions() here would hang on regression.
                assert!(self.0.shared.instance.functions.try_lock().is_ok());
            }
        }

        let db = Database::new();
        let error = db.register_table_function(Arc::new(Conflict(db.clone()))).unwrap_err();
        assert!(error.message().contains("conflict for range"));
    }

    #[test]
    fn connection_handles_share_one_instance_without_sharing_new_session_state() {
        let database = Database::new();
        let cloned = database.clone();
        let another = database.shared.another();
        assert!(std::sync::Arc::ptr_eq(&database.shared.instance, &another.instance));
        assert!(std::sync::Arc::ptr_eq(&database.shared.conn, &cloned.shared.conn));
        assert!(!std::sync::Arc::ptr_eq(&database.shared.conn, &another.conn));
        assert!(std::sync::Weak::ptr_eq(&database.shared.conn.database, &another.conn.database));
        let held = database.shared.instance.memory.reserve(17).unwrap();
        assert_eq!(another.instance.memory.used(), 17);
        assert!(std::ptr::eq(&database.shared.instance.pool, &another.instance.pool));
        assert!(std::sync::Arc::ptr_eq(&database.shared.instance.pages, &another.instance.pages));
        drop(held);
        assert_eq!(another.instance.memory.used(), 0);
    }

    #[test]
    fn detached_session_cleanup_does_not_keep_the_database_alive() {
        let database = Database::new();
        let instance = std::sync::Arc::downgrade(&database.shared.instance);
        let session = std::sync::Arc::clone(&database.shared.conn);
        drop(database);
        assert!(instance.upgrade().is_none());
        assert!(session.database.upgrade().is_none());
        // Conn can still release its registry and temporary-object state after DatabaseInstance has gone.
        drop(session);
    }

    #[test]
    fn result_clones_keep_one_reservation_after_the_instance_closes() {
        let database = Database::new();
        let instance = std::sync::Arc::downgrade(&database.shared.instance);
        let memory = database.memory().clone();
        let result = database.query("SELECT range FROM range(1000)").unwrap();
        let charged = memory.used();
        assert!(charged > 0);
        let cloned = result.clone();
        assert_eq!(memory.used(), charged);
        database.close().unwrap();
        assert!(instance.upgrade().is_none());
        assert_eq!(cloned.value_at(999, 0), Value::BigInt(999));
        drop(result);
        assert_eq!(memory.used(), charged);
        drop(cloned);
        assert_eq!(memory.used(), 0);
    }

    /// A statement inside a transaction works on the transaction's own catalog, so it runs while
    /// another connection holds the writer lock, and only the commit waits for it.
    #[test]
    fn a_write_inside_a_transaction_runs_while_another_connection_holds_the_writer_lock() {
        let database = Database::new();
        database.execute("CREATE TABLE t (id INTEGER)").expect("creates");
        let connection = database.connect();
        connection.execute("BEGIN").expect("begins");
        let writing = database.shared.writing();
        let (done, finished) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            connection.execute("INSERT INTO t VALUES (1), (2)").expect("inserts");
            connection.execute("UPDATE t SET id = id + 10 WHERE id = 2").expect("updates");
            let seen = connection.query("SELECT sum(id) FROM t").expect("reads").value_at(0, 0);
            done.send(seen).expect("sends");
            connection.execute("COMMIT").expect("commits");
        });
        let seen = finished.recv_timeout(Duration::from_secs(60));
        assert_eq!(seen, Ok(Value::HugeInt(13)), "the statements ran under the held lock");
        drop(writing);
        worker.join().expect("the worker");
        let sum = database.query("SELECT sum(id) FROM t").expect("reads").value_at(0, 0);
        assert_eq!(sum, Value::HugeInt(13));
    }

    /// An insert, update or delete outside a transaction runs as one of its own, so it finds its
    /// rows while another connection holds the writer lock and waits only to commit.
    #[test]
    fn an_autocommit_write_waits_for_the_writer_lock_only_to_commit() {
        let path = std::env::temp_dir().join(format!("brew-autocommit-{}.rdb", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let database = Database::open(path.to_str().expect("a path")).expect("opens");
        database.execute("CREATE TABLE t (id INTEGER)").expect("creates");
        database.execute("INSERT INTO t VALUES (1), (2)").expect("inserts");
        let connection = database.connect();
        let writing = database.shared.writing();
        let (done, finished) = mpsc::channel();
        let worker = std::thread::spawn(move || {
            connection.execute("UPDATE t SET id = id + 10 WHERE id = 2").expect("updates");
            done.send(()).expect("sends");
        });
        assert!(finished.recv_timeout(Duration::from_millis(200)).is_err(), "waits to commit");
        drop(writing);
        worker.join().expect("the worker");
        let sum = database.query("SELECT sum(id) FROM t").expect("reads").value_at(0, 0);
        assert_eq!(sum, Value::HugeInt(13));
        drop(database);
        let database = Database::open(path.to_str().expect("a path")).expect("opens again");
        let sum = database.query("SELECT sum(id) FROM t").expect("reads").value_at(0, 0);
        assert_eq!(sum, Value::HugeInt(13), "the update reached the log");
        drop(database);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn a_failure_after_a_holder_releases_does_not_retry_the_statement() {
        use std::cell::Cell;

        let db = Database::new();
        db.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)").unwrap();
        db.execute("INSERT INTO t VALUES (1)").unwrap();
        let holder = db.connect();
        holder.execute("BEGIN").unwrap();
        holder.execute("DELETE FROM t WHERE id = 1").unwrap();

        let txn = &db.shared.conn.txn;
        let attempts = Cell::new(0);
        let timeout = Duration::from_secs(5);
        let result = txn.run_statement(timeout, || {
            txn.wait_for_holder(
                || {
                    // The deadline is set on the first conflict, after releasing the state.
                    holder.execute("ROLLBACK").unwrap();
                    timeout
                },
                || {
                    attempts.set(attempts.get() + 1);
                    let state = db.shared.read();
                    let name = brew_catalog::QualifiedName::new("memory", "main", "t");
                    let (table, storage) = state.table_and_storage(&name)?;
                    txn.claim(table, storage, true, (&[0], 1), None, true)?;
                    Err::<(), _>(brew_common::Error::internal("failed after claim"))
                },
            )
        });
        assert!(result.unwrap_err().to_string().contains("failed after claim"));
        assert_eq!(attempts.get(), 2, "one conflict and one terminal failure");
    }

    /// Autocommit inserts from several connections into one table all land, each commit putting
    /// its rows after the ones committed while it ran.
    #[test]
    fn autocommit_inserts_from_several_connections_into_one_table_all_land() {
        let database = Database::new();
        database.execute("CREATE TABLE t (id BIGINT)").expect("creates");
        std::thread::scope(|scope| {
            for k in 0..4 {
                let connection = database.connect();
                scope.spawn(move || {
                    for i in 0..100 {
                        let sql = format!("INSERT INTO t VALUES ({})", k * 1000 + i);
                        connection.execute(&sql).expect("inserts");
                    }
                });
            }
        });
        let result = database.query("SELECT count(*), sum(id) FROM t").expect("reads");
        assert_eq!(result.value_at(0, 0), Value::BigInt(400));
        assert_eq!(result.value_at(0, 1), Value::HugeInt(4 * 4950 + 100 * 6000));
    }

    #[test]
    fn publishing_syncs_the_directory_after_the_rename() {
        let fs = SimFilesystem::new();
        fs.create_dir_all(Path::new("/data")).unwrap();
        let file = fs.open(Path::new("/data/db.7.tmp"), OpenMode::CreateNew).unwrap();
        file.write_at(0, b"new").unwrap();
        file.sync().unwrap();
        fs.clear_log();

        publish(&fs, Path::new("/data/db.7.tmp"), Path::new("/data/db")).unwrap();

        let ops = fs.ops();
        assert_eq!(ops.len(), 2, "{ops:?}");
        assert!(matches!(ops[0], Op::Rename { .. }), "{ops:?}");
        assert_eq!(ops[1], Op::SyncDir { path: "/data".into() });
        assert_eq!(fs.contents(Path::new("/data/db")).unwrap(), b"new".to_vec());
        let after = fs.crash(&Crash::LosingUnsynced);
        assert_eq!(after.contents(Path::new("/data/db")).unwrap(), b"new".to_vec());
    }

    #[test]
    fn a_query_runs_while_a_load_into_a_new_table_does() {
        let path = std::env::temp_dir().join(format!(
            "brew-load-lock-{}-{}.rdb",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("the clock advances")
                .as_nanos()
        ));
        let database = Database::open(path.to_str().expect("a UTF-8 temporary path")).unwrap();
        database.execute("CREATE TABLE small AS SELECT 7 AS a").unwrap();
        let (told, loading) = mpsc::channel();
        *database.shared.instance.loading.lock().unwrap() = Some(told);

        // An aggregate over a range that does not end in any time a test has, so the load is still
        // running when the query goes in, and it hands the sink nothing until it is stopped.
        let connection = database.connect();
        let stopper = connection.clone();
        let load = std::thread::spawn(move || {
            connection.execute("CREATE TABLE big AS SELECT count(*) AS n FROM range(100000000000)")
        });
        loading.recv_timeout(Duration::from_secs(60)).expect("the load let go of the catalog");

        let reader = database.clone();
        let (answered, answer) = mpsc::channel();
        std::thread::spawn(move || {
            let rows = reader.query("SELECT a FROM small").map(|result| result.rows().collect());
            let _ = answered.send(rows);
        });
        let got = answer.recv_timeout(Duration::from_secs(20));
        stopper.interrupt();
        let loaded = load.join().expect("the load thread ran");

        let rows: Vec<Vec<Value>> =
            got.expect("the query finished while the load ran").expect("the query succeeded");
        assert_eq!(rows, vec![vec![Value::Integer(7)]]);
        assert!(loaded.is_err(), "the load was interrupted");
        assert!(
            database.query("SELECT * FROM big").is_err(),
            "an interrupted load leaves no table"
        );
        drop(database);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn a_bare_file_name_lives_in_the_current_directory() {
        assert_eq!(brew_storage::persisted::parent_dir(Path::new("db")), Path::new("."));
        assert_eq!(brew_storage::persisted::parent_dir(Path::new("/data/db")), Path::new("/data"));
        assert_eq!(brew_storage::persisted::parent_dir(Path::new("a/db")), Path::new("a"));
    }

    #[test]
    fn two_statements_over_one_catalog_plan_from_the_same_counts() {
        // The counts used to be rebuilt for every statement, which on a catalog of two hundred
        // tables of twenty columns was about forty five microseconds a statement spent walking tables
        // the query never named. What stops that is the catalog's generation: the second statement
        // finds the version it read at still current and plans from the set the first one built.
        let database = Database::new();
        database.execute("CREATE TABLE t (a INTEGER)").expect("a table");
        database.execute("INSERT INTO t VALUES (1), (2), (3)").expect("three rows");
        let shared = &database.shared;

        let first = shared.facts(&shared.read());
        let again = shared.facts(&shared.read());
        assert!(std::sync::Arc::ptr_eq(&first, &again), "nothing changed, so nothing was rebuilt");

        // And a write moves the generation on, so the next statement does not plan against the
        // size the table used to be. Serving one number for two different catalogs is the failure
        // this has to avoid, and it is the reason the count moves for anything that took the
        // catalog by mutable reference rather than for the ones that really wrote something.
        database.execute("INSERT INTO t VALUES (4)").expect("a fourth row");
        let after = shared.facts(&shared.read());
        assert!(!std::sync::Arc::ptr_eq(&first, &after), "the catalog changed under it");
        assert!(after.generation() > first.generation(), "and it says which version it is");

        let rows = |facts: &brew_logical_planner::optimizer::estimate::Facts| {
            facts.get(&brew_logical_planner::optimizer::estimate::Key::Rows {
                catalog: "memory",
                schema: "main",
                table: "t",
            })
        };
        assert_eq!(rows(&first), brew_common::Stat::exact(3, brew_common::Provenance::RowCount));
        assert_eq!(rows(&after), brew_common::Stat::exact(4, brew_common::Provenance::RowCount));
    }

    /// Every column of a result set is flat, whatever form the operators that made it produced.
    ///
    /// The promise a caller outside the engine reads a value at a time relies on. It is kept in the
    /// root sink now rather than in the loop that drains it, and the reason it is worth a test of
    /// its own is that the place it is kept moved: a string column of a stored table comes out of
    /// the scan as views over a shared arena, and a caller that was handed one would be reading a
    /// form nothing outside this workspace knows about.
    #[test]
    fn every_column_of_a_result_reaches_the_caller_flat() {
        use brew_vector::Form;

        let database = Database::new();
        database.execute("CREATE TABLE t (a INTEGER, s VARCHAR)").expect("a table");
        database
            .execute("INSERT INTO t VALUES (1, 'a long string that will not fit inline'), (2, 'b')")
            .expect("two rows");
        let result = database.query("SELECT a, s, s || 'x' AS j FROM t WHERE a > 0").expect("runs");
        assert_eq!(result.len(), 2);
        for chunk in result.chunk_iter() {
            for (at, column) in chunk.columns().iter().enumerate() {
                assert_eq!(column.form(), Form::Flat, "column {at} came out encoded");
            }
        }
    }

    /// The two certificates of `docs/specs/stats/07-graph-statistics.md` section 7.3, as the optimizer
    /// receives them.
    ///
    /// `brew_links()` already shows both in its own words, and this asks the same file the same
    /// question through the path a rewrite reads. The reason it is worth a second test is that the
    /// two paths get their answer from different places: the table reads the degree section, and
    /// this reads the link, so a file written before that section existed answers here and not
    /// there. Reading them off different things is the point, not an oversight, because the thing a
    /// rewrite relies on is the structure it is about to use rather than a summary beside it.
    #[test]
    fn a_relationship_carries_both_certificates_only_when_every_child_row_found_a_parent() {
        use super::Shared;

        let path = std::env::temp_dir().join(format!(
            "brew-certificates-{}-{}.rdb",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("the clock advances")
                .as_nanos()
        ));
        let database =
            Database::open(path.to_str().expect("a UTF-8 temporary path")).expect("a file");
        database.execute("CREATE TABLE customer (c_custkey INTEGER)").unwrap();
        database.execute("CREATE TABLE orders (o_custkey INTEGER)").unwrap();
        database.execute("CREATE TABLE returns (r_custkey INTEGER)").unwrap();
        database.execute("CREATE TABLE zones (z_key INTEGER)").unwrap();
        database.execute("CREATE TABLE visits (v_zone INTEGER)").unwrap();
        database.execute("INSERT INTO customer SELECT i FROM range(1, 4001) AS r(i)").unwrap();
        // Three orders per customer, every one of them a customer that exists.
        database
            .execute("INSERT INTO orders SELECT 1 + (i - 1) / 3 FROM range(1, 10001) AS r(i)")
            .unwrap();
        // The same, plus one row whose key is past the last customer, which is all it takes.
        database
            .execute("INSERT INTO returns SELECT 1 + (i - 1) / 3 FROM range(1, 10001) AS r(i)")
            .unwrap();
        database.execute("INSERT INTO returns VALUES (9999)").unwrap();
        // A parent key that repeats, which is not a key, so the build writes no link at all and
        // the declaration arrives with neither certificate.
        database
            .execute("INSERT INTO zones SELECT 1 + i % 500 FROM range(0, 1000) AS r(i)")
            .unwrap();
        database
            .execute("INSERT INTO visits SELECT 1 + i % 500 FROM range(0, 2000) AS r(i)")
            .unwrap();
        let declared = "orders(o_custkey) -> customer(c_custkey), \
                        returns(r_custkey) -> customer(c_custkey), \
                        visits(v_zone) -> zones(z_key)";
        database.execute(&format!("SET graph_links = '{declared}'")).unwrap();
        database.execute("CHECKPOINT").unwrap();

        let shared = &database.shared;
        let found = Shared::related(&shared.read(), declared);
        let certificates: Vec<(&str, bool, bool)> =
            found.iter().map(|link| (link.child.as_str(), link.built, link.total)).collect();
        assert_eq!(
            certificates,
            vec![("orders", true, true), ("returns", true, false), ("visits", false, false)],
            "one unmatched child row costs the relationship its totality and not its link"
        );

        drop(database);
        std::fs::remove_file(&path).ok();
    }

    #[test]
    fn catalog_snapshot_manager_exposes_memory_and_cask_table_storage() {
        use brew_catalog::{CatalogSnapshot, EntryKind, QualifiedName};
        use brew_common::Value;
        use brew_storage::engine::{ExactAggregateOp, TxnContext, TxnId};
        use brew_storage::table_scanner::{ScanHints, ScanRequest, ScanStatus};
        use brew_vector::Chunk;

        let path = std::env::temp_dir().join(format!(
            "brew-catalog-api-test-{}-{}.brew",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        let database = Database::open(path.to_str().expect("UTF-8 path")).expect("open database");
        database.execute("CREATE TABLE t (id BIGINT, label VARCHAR)").unwrap();
        database.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')").unwrap();

        let snap = CatalogSnapshot::read_only(0);
        let txn = TxnContext::read_only(TxnId(1), 0);
        // An in-memory database exposes pure catalog metadata via CatalogManager and memory storage
        // via Database::with_table_storage.
        let mem_db = Database::open(":memory:").expect("open memory db");
        mem_db.execute("CREATE TABLE m (id BIGINT)").unwrap();
        mem_db.execute("INSERT INTO m VALUES (10), (20)").unwrap();
        let mgr_mem = mem_db.catalog_snapshot_manager().expect("snapshot manager");
        let cat = mgr_mem.get("memory").expect("memory catalog");
        let schema = cat.get_schema(snap, "main").unwrap().expect("main schema");
        let entry = schema.lookup(snap, EntryKind::Table, "m").unwrap().expect("table m");
        let tbl = entry.as_table().expect("table entry");
        assert_eq!(tbl.schema().len(), 1);
        assert_eq!(tbl.schema()[0].name, "id");
        let m_name = QualifiedName::new("memory", "main", "m");
        assert_eq!(mem_db.with_table_storage(&m_name, |s| s.backend_name()).unwrap(), "memory");

        // File-backed database exposes pure catalog metadata via CatalogManager and Cask storage
        // with exact aggregates and scan via Database::with_table_storage.
        database.execute("CHECKPOINT").unwrap();
        let default_name = database.shared.read().catalog.base_catalog().to_owned();
        let mgr_cask = database.catalog_snapshot_manager().expect("snapshot manager");
        let cat = mgr_cask.get(&default_name).expect("default catalog");
        let schema = cat.get_schema(snap, "main").unwrap().expect("main schema");
        let entry = schema.lookup(snap, EntryKind::Table, "t").unwrap().expect("table t");
        let tbl = entry.as_table().expect("table entry");
        assert_eq!(tbl.schema().len(), 2);
        assert_eq!(tbl.schema()[0].name, "id");
        assert_eq!(tbl.schema()[1].name, "label");

        let t_name = QualifiedName::new(&default_name, "main", "t");
        let (backend, count_star, scan) = database
            .with_table_storage(&t_name, |storage| {
                let backend = storage.backend_name();
                let count_star =
                    storage.exact_aggregate().and_then(|a| a.evaluate(ExactAggregateOp::CountStar));
                let scan = storage
                    .create_scanner(
                        &txn,
                        &ScanRequest { columns: vec![0], ..ScanRequest::default() },
                    )
                    .unwrap();
                (backend, count_star, scan)
            })
            .unwrap();
        assert_eq!(backend, "cask");
        assert_eq!(count_star, Some(Value::BigInt(3)));

        scan.prepare(&ScanHints::default()).unwrap();
        let mut cursor = scan.init_local().unwrap();
        let mut out = Chunk::empty(&[]);
        let mut sum = 0i64;
        while cursor.next_chunk(&mut out).unwrap() == ScanStatus::HaveMore {
            for r in 0..out.len() {
                if let Value::BigInt(v) = out.value_at(r, 0) {
                    sum += v;
                }
            }
        }
        assert_eq!(sum, 6);

        drop(database);
        std::fs::remove_file(&path).ok();
    }

    #[test]
    fn custom_table_storage_supports_insert_select_and_checkpoint() {
        use std::sync::Arc;

        use brew_catalog::QualifiedName;
        use brew_common::{Field, LogicalType, Value};
        use brew_storage::memory_engine::{InMemoryStorageEngine, MemoryTableStorage};

        let database = Database::new();
        database.register_storage_engine(Arc::new(InMemoryStorageEngine::new()));
        let name = QualifiedName::new("memory", "main", "ext");
        let storage = Arc::new(MemoryTableStorage::new(vec![
            Field::new("id", LogicalType::BigInt),
            Field::new("name", LogicalType::Varchar),
        ]));
        database.register_table_storage(name.clone(), storage).expect("registers table storage");

        assert_eq!(
            database.with_table_storage(&name, |storage| storage.backend_name()).unwrap(),
            "memory"
        );
        assert!(database.with_catalog(|catalog| catalog.table(&name).is_ok()));

        database.execute("INSERT INTO ext VALUES (2, 'beta'), (1, 'alpha')").expect("inserts");
        assert_eq!(database.table_len("ext").unwrap(), 2);

        let result = database.query("SELECT id, name FROM ext ORDER BY id").expect("queries");
        assert_eq!(result.len(), 2);
        assert_eq!(result.value_at(0, 0), Value::BigInt(1));
        assert_eq!(result.value_at(0, 1), Value::Varchar("alpha".into()));
        assert_eq!(result.value_at(1, 0), Value::BigInt(2));
        assert_eq!(result.value_at(1, 1), Value::Varchar("beta".into()));

        database.execute("CHECKPOINT").expect("checkpoints cleanly with external storage");
    }
}
