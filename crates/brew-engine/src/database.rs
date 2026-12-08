//! Instance assembly, resources and database lifetime.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use brew_catalog::Catalog;
use brew_common::{Memory, Result};
use brew_pipeline::{Pool, keep_pages};
use brew_storage::{ReadGuard, ReadMostly, WriteGuard};

use crate::config::Config;
use crate::connection::Connection;
use crate::journal::Journal;
use crate::settings::Settings;
use crate::txn::Board;

use crate::adapters::*;
use crate::session::*;

/// The name that means no file, which is DuckDB's spelling and SQLite's before it.
pub(crate) const MEMORY: &str = ":memory:";

/// An in process database.
///
/// One catalog, held in memory, with no file behind it. `ATTACH` and the storage format are E2, and
/// the shape of this type does not change when they arrive: a database with a file behind it is a
/// catalog whose tables read from a block manager rather than from a `Vec` of chunks, which is a
/// change under [`brew_catalog::Table`] and not a change here.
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
    pub(crate) inner: Arc<Inner>,
    /// The connection this handle speaks for. A [`Database`] is a connection of its own, and each
    /// [`Database::connect`] makes another.
    pub(crate) conn: Arc<Conn>,
}

impl Shared {
    pub(crate) fn function_view(&self) -> brew_expr::function::FunctionView {
        self.inner.functions.lock().unwrap_or_else(PoisonError::into_inner).view()
    }
    pub(crate) fn table_function_view(&self) -> brew_storage::table_function::TableFunctionView {
        self.inner.table_functions.snapshot()
    }
    pub(crate) fn replacement_scans(
        &self,
    ) -> Vec<Arc<dyn brew_storage::table_function::ReplacementScan>> {
        self.inner.replacement_scans.lock().unwrap_or_else(PoisonError::into_inner).clone()
    }
    pub(crate) fn bind_sql_statement(
        &self,
        stmt: &dyn brew_parser::statement::SqlStatement,
        catalog: &Catalog,
        parameters: &brew_logical_planner::bind::Parameters,
        session: &brew_common::Session,
    ) -> Result<brew_logical_planner::bind::Bound> {
        let host = brew_logical_planner::bind::DefaultBinderHost::new(catalog, session)
            .with_functions(self.function_view())
            .with_table_functions(self.table_function_view())
            .with_replacement_scans(self.replacement_scans());
        brew_logical_planner::bind::StatementBinder::new(&host).bind_statement(stmt, parameters)
    }
    pub(crate) fn bind_sql_statement_outlined(
        &self,
        stmt: &dyn brew_parser::statement::SqlStatement,
        catalog: &Catalog,
        parameters: &brew_logical_planner::bind::Parameters,
        session: &brew_common::Session,
    ) -> Result<brew_logical_planner::bind::Bound> {
        let host = brew_logical_planner::bind::DefaultBinderHost::new(catalog, session)
            .with_functions(self.function_view())
            .with_table_functions(self.table_function_view())
            .with_replacement_scans(self.replacement_scans())
            .with_outlined(true);
        brew_logical_planner::bind::StatementBinder::new(&host).bind_statement(stmt, parameters)
    }

    /// A handle on a new database, speaking for its first connection.
    pub(crate) fn first(inner: Inner) -> Self {
        let inner = Arc::new(inner);
        let conn = Arc::new(Conn::new(&inner, 0));
        Self { inner, conn }
    }
}

impl Shared {
    /// A handle on the same database for a new connection.
    pub(crate) fn another(&self) -> Self {
        let worker = self.inner.workers.fetch_add(1, Ordering::Relaxed);
        let conn = Arc::new(Conn::new(&self.inner, worker));
        Self { inner: Arc::clone(&self.inner), conn }
    }
}

#[derive(Debug)]
pub(crate) struct Inner {
    pub(crate) functions: Mutex<brew_expr::function::FunctionRegistry>,
    pub(crate) table_functions: brew_storage::table_function::TableFunctionRegistry,
    pub(crate) replacement_scans: Mutex<Vec<Arc<dyn brew_storage::table_function::ReplacementScan>>>,
    #[allow(dead_code)]
    pub(crate) copy_formats: brew_formats::CopyFormatRegistry,
    /// What every statement reads, under a lock whose readers write no line another thread does,
    /// see [`ReadMostly`].
    pub(crate) catalog: ReadMostly<Catalog>,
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
    /// Which rows the open transactions have written. See [`crate::txn`].
    pub(crate) registry: Arc<Board>,
    /// How many connections were made after the first, which numbers the next one.
    pub(crate) workers: AtomicUsize,
    /// The log of the file, for a database that has one it may write. Taken after the catalog lock
    /// by whatever holds both.
    pub(crate) journal: Mutex<Option<Journal>>,
    /// Told when a load has let go of the catalog, so a test can run a query in the middle of one.
    #[cfg(test)]
    pub(crate) loading: Mutex<Option<std::sync::mpsc::Sender<()>>>,
    pub(crate) path: Option<PathBuf>,
    /// Whether this database may write its file, which is [`Config::read_only`] turned around.
    ///
    /// Read in the two places the file is written, which is `CHECKPOINT` and the write on the way
    /// out below. Kept here rather than read back off the settings because the write on the way out
    /// happens while the database is being dropped, and a setting is a `SET` away from being
    /// something else by then.
    pub(crate) writable: bool,
    pub(crate) settings: Settings,
    pub(crate) memory: Memory,
    pub(crate) pool: Pool,
    /// The pages every table of the file keeps between queries. One per database, and handed to
    /// the catalog each checkpoint opens, so a checkpoint does not start a second budget.
    pub(crate) pages: brew_storage_native::PagePool,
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
    pub(crate) relationships: Mutex<(u64, String, Arc<Vec<brew_logical_planner::optimizer::link::Linked>>)>,
    /// The Parquet files this database tried to mirror and could not, with the options they were
    /// read under, so that a file whose load fails pays for the failure once and not on every
    /// query. See [`crate::mirror`].
    pub(crate) declined: Mutex<BTreeSet<(String, bool)>>,
    /// A successful setting statement invalidates the one cached native aggregate plan.
    pub(crate) settings_revision: AtomicU64,
    /// How many transactions have begun, a statement outside a block being one of its own.
    pub(crate) transactions: AtomicU64,
    pub(crate) native_aggregate_plan: Mutex<Option<CachedNativeAggregate>>,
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
impl Drop for Inner {
    fn drop(&mut self) {
        // What the transactions still open changed is in their own catalogs, so this one is only
        // what was committed.
        let catalog = self.catalog.get_mut();
        if let Some(path) = self.path.as_ref().filter(|_| self.writable) {
            let journal = self.journal.get_mut().unwrap_or_else(PoisonError::into_inner);
            let upkeep = Upkeep::of(&self.settings);
            let _ = persist_main(path, catalog, &self.pages, journal, true, &upkeep);
        }
        // Every attached file gets the same write, which is what the pin does for one that was
        // never detached.
        for (name, path) in attached_files(catalog) {
            let _ = persist(&path, catalog, &self.pages, &name);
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
        let catalog = self.shared.read();
        if brew_logical_planner::bind::registration_name_conflict(&descriptor.name, &catalog)
            || descriptor.aliases.iter().any(|a| brew_logical_planner::bind::registration_name_conflict(a, &catalog))
        {
            return Err(brew_common::Error::binder(
                "user registration conflicts with a builtin function name",
            ));
        }
        let mut registry =
            self.shared.inner.functions.lock().unwrap_or_else(PoisonError::into_inner);
        let selected = registry.register_scalar(descriptor, function)?;
        self.shared.inner.settings_revision.fetch_add(1, Ordering::Relaxed);
        Ok(selected.id())
    }
    /// Capture a read-only function registry view.
    #[must_use]
    pub fn functions(&self) -> brew_expr::function::FunctionView {
        self.shared.function_view()
    }

    /// Register a table function (including any declared aliases) on this database instance.
    pub fn register_table_function(
        &self,
        function: Arc<dyn brew_storage::table_function::TableFunction>,
    ) {
        self.shared.inner.table_functions.register(function);
        self.shared.inner.settings_revision.fetch_add(1, Ordering::Relaxed);
    }

    /// Register a replacement-scan hook invoked for unresolved single-part table names.
    pub fn register_replacement_scan(
        &self,
        hook: Arc<dyn brew_storage::table_function::ReplacementScan>,
    ) {
        self.shared
            .inner
            .replacement_scans
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(hook);
        self.shared.inner.settings_revision.fetch_add(1, Ordering::Relaxed);
    }

    /// Capture an immutable, lock-free snapshot of all registered table functions.
    #[must_use]
    pub fn table_functions(&self) -> brew_storage::table_function::TableFunctionView {
        self.shared.table_function_view()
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
        crate::ensure_runtime_registered();
        let memory = Memory::new(config.memory_limit());
        let pool = runtime(&config);
        let writable = !config.read_only();
        let settings = Settings::new(config);
        let functions =
            crate::functions::builtins().expect("default function set has no conflicts");
        let (table_functions, copy_formats) =
            crate::functions::builtin_table_and_format_registries();
        let inner = Inner {
            functions: Mutex::new(functions),
            table_functions,
            replacement_scans: Mutex::default(),
            copy_formats,
            catalog: ReadMostly::new(Catalog::new()),
            writer: Mutex::default(),
            registry: Arc::default(),
            workers: AtomicUsize::new(1),
            journal: Mutex::default(),
            #[cfg(test)]
            loading: Mutex::default(),
            path: None,
            writable,
            settings,
            memory,
            pool,
            pages: brew_storage_native::PagePool::default(),
            facts: Mutex::default(),
            relationships: Mutex::default(),
            declined: Mutex::default(),
            settings_revision: AtomicU64::new(0),
            transactions: AtomicU64::new(0),
            native_aggregate_plan: Mutex::default(),
            refusals: Mutex::default(),
            switches: Mutex::default(),
            triggered: AtomicBool::new(false),
        };
        Self { shared: Shared::first(inner) }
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
        self.shared.inner.settings.config()
    }
}

impl Database {
    /// What this database was opened with, which is what `RESET` puts a setting back to.
    #[must_use]
    pub fn opened_with(&self) -> Config {
        self.shared.inner.settings.defaults()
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
        &self.shared.inner.memory
    }
}

impl Database {
    /// Opens a database by name.
    ///
    /// `:memory:` and the empty string are an in memory database, which are DuckDB's two spellings
    /// of it. Anything else names a file in brew's own native format, holding every table of the
    /// database. A name that does not exist yet is a database with nothing in it, and the file is
    /// written by `CHECKPOINT` and again when the last handle on the database goes away.
    ///
    /// # Errors
    ///
    /// When the file exists and is not a native database this build can read.
    pub fn open(path: &str) -> Result<Self> {
        Self::open_with(path, Config::default())
    }
}

impl Database {
    /// Opens a database by name, with these settings.
    ///
    /// # Errors
    ///
    /// When the file exists and is not a native database this build can read.
    pub fn open_with(path: &str, config: Config) -> Result<Self> {
        crate::ensure_runtime_registered();
        if path.is_empty() || path == MEMORY {
            return Ok(Self::with_config(config));
        }
        let path = PathBuf::from(path);
        let mut catalog = Catalog::new();
        let pages = brew_storage_native::PagePool::new(page_budget(config.memory_limit()));
        let writable = !config.read_only();
        let anchor = restore_catalog(&mut catalog, &path, &pages)?;
        let journal = recover_database(&mut catalog, &path, anchor.as_ref(), writable)?;
        let memory = Memory::new(config.memory_limit());
        let pool = runtime(&config);
        let settings = Settings::new(config);
        let functions = crate::functions::builtins()?;
        let (table_functions, copy_formats) =
            crate::functions::builtin_table_and_format_registries();
        let inner = Inner {
            functions: Mutex::new(functions),
            table_functions,
            replacement_scans: Mutex::default(),
            copy_formats,
            catalog: ReadMostly::new(catalog),
            writer: Mutex::default(),
            registry: Arc::default(),
            workers: AtomicUsize::new(1),
            journal: Mutex::new(journal),
            #[cfg(test)]
            loading: Mutex::default(),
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
            transactions: AtomicU64::new(0),
            native_aggregate_plan: Mutex::default(),
            refusals: Mutex::default(),
            switches: Mutex::default(),
            triggered: AtomicBool::new(false),
        };
        Ok(Self { shared: Shared::first(inner) })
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
        self.shared.inner.pages.last_statement();
    }
}

impl Database {
    /// Exposes a snapshot of all attached databases through the trait-based
    /// [`brew_catalog::manager::CatalogManager`] and [`brew_storage::engine::TableStorage`] contracts.
    ///
    /// # Errors
    /// Returns an error if an attached catalog snapshot cannot be registered.
    pub fn catalog_snapshot_manager(&self) -> Result<brew_catalog::manager::CatalogManager> {
        let snapshot = self.shared.read().clone();
        let db_names: Vec<(String, bool)> = snapshot
            .databases()
            .iter()
            .map(|db| {
                let internal = db.name().eq_ignore_ascii_case(brew_catalog::SYSTEM_CATALOG)
                    || db.name().eq_ignore_ascii_case(brew_catalog::TEMP_CATALOG);
                (db.name().to_owned(), internal)
            })
            .collect();
        let shared = Arc::new(std::sync::RwLock::new(snapshot));
        let manager = brew_catalog::manager::CatalogManager::new();
        for (name, internal) in db_names {
            let adapter = brew_catalog::CatalogHandle::open(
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
        let Some(path) = self.shared.inner.path.as_ref().filter(|_| self.shared.inner.writable)
        else {
            return Ok(());
        };
        let path = path.clone();
        let _writing = self.shared.writing();
        let mut catalog = self.shared.committed();
        let mut journal = self.shared.committed_journal();
        let upkeep = Upkeep::of(&self.shared.inner.settings);
        persist_main(&path, &mut catalog, &self.shared.inner.pages, &mut journal, true, &upkeep)?;
        drop(journal);
        for (name, path) in attached_files(&catalog) {
            persist(&path, &mut catalog, &self.shared.inner.pages, &name)?;
        }
        Ok(())
    }
}

impl Shared {
    /// The catalog, for reading.
    ///
    /// The lock is a [`ReadMostly`], so a read writes only the reader's own slot, and nothing is
    /// poisoned. A panic while the catalog was held leaves it as it was, and the catalog is a `Vec`
    /// of chunks rather than an invariant somebody was halfway through breaking, so refusing every
    /// later query would turn one panicked query into a dead database.
    ///
    /// Inside a transaction that is the transaction's own catalog, taken here the first time it is
    /// asked for.
    pub(crate) fn read(&self) -> ReadGuard<'_, Catalog> {
        self.catalog().read()
    }
}

impl Shared {
    /// The catalog, for writing. The transaction's own inside one, as [`Shared::read`] says.
    pub(crate) fn write(&self) -> WriteGuard<'_, Catalog> {
        self.catalog().write()
    }
}

impl Shared {
    /// The committed catalog, whatever transaction is open, for what writes the file.
    pub(crate) fn committed(&self) -> WriteGuard<'_, Catalog> {
        self.inner.catalog.write()
    }
}

impl Shared {
    /// The log of the committed catalog, whatever transaction is open.
    pub(crate) fn committed_journal(&self) -> MutexGuard<'_, Option<Journal>> {
        self.inner.journal.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Shared {
    /// The catalog this connection's statements run against, taking the transaction's snapshot
    /// when one is open and has not taken it yet.
    pub(crate) fn catalog(&self) -> &ReadMostly<Catalog> {
        if !self.conn.private.load(Ordering::Acquire) {
            self.snapshot();
        }
        if self.conn.private.load(Ordering::Acquire) {
            &self.conn.catalog
        } else {
            &self.inner.catalog
        }
    }
}

impl Shared {
    /// The right to write the file and change the catalog, taken before the catalog lock. See
    /// `Inner::writer`. Poisoning is ignored for the reason [`Shared::read`] gives for the catalog.
    pub(crate) fn writing(&self) -> MutexGuard<'_, ()> {
        self.inner.writer.lock().unwrap_or_else(PoisonError::into_inner)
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
    use crate::adapters::native_query::{
        NativeExtremaValues, native_extrema_shape, native_nonzero_shape,
        native_simple_average_statement, native_simple_distinct_statement,
        native_simple_extrema_statement, native_simple_nonzero_statement,
        native_simple_three_statement, native_single_average_shape, native_single_distinct_shape,
        native_three_aggregate_shape,
    };
    use crate::adapters::persistence::publish;

    #[test]
    fn connection_handles_share_one_instance_without_sharing_new_session_state() {
        let database = Database::new();
        let cloned = database.clone();
        let another = database.shared.another();
        assert!(std::sync::Arc::ptr_eq(&database.shared.inner, &another.inner));
        assert!(std::sync::Arc::ptr_eq(&database.shared.conn, &cloned.shared.conn));
        assert!(!std::sync::Arc::ptr_eq(&database.shared.conn, &another.conn));
        assert!(std::sync::Weak::ptr_eq(&database.shared.conn.database, &another.conn.database));
        let held = database.shared.inner.memory.reserve(17).unwrap();
        assert_eq!(another.inner.memory.used(), 17);
        assert!(std::ptr::eq(&database.shared.inner.pool, &another.inner.pool));
        assert!(std::ptr::eq(&database.shared.inner.pages, &another.inner.pages));
        drop(held);
        assert_eq!(another.inner.memory.used(), 0);
    }

    #[test]
    fn detached_session_cleanup_does_not_keep_the_database_alive() {
        let database = Database::new();
        let instance = std::sync::Arc::downgrade(&database.shared.inner);
        let session = std::sync::Arc::clone(&database.shared.conn);
        drop(database);
        assert!(instance.upgrade().is_none());
        assert!(session.database.upgrade().is_none());
        // Conn can still release its registry and temporary-object state after Inner has gone.
        drop(session);
    }

    #[test]
    fn result_clones_keep_one_reservation_after_the_instance_closes() {
        let database = Database::new();
        let instance = std::sync::Arc::downgrade(&database.shared.inner);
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
    fn grouped_counts_read_rows_instead_of_returning_a_saved_frequency_list() {
        let path =
            std::env::temp_dir().join(format!("brew-grouped-rows-{}.rdb", std::process::id()));
        let name = path.to_str().unwrap();
        let database = Database::open(name).unwrap();
        database.execute("CREATE TABLE events (source_id SMALLINT)").unwrap();
        database.execute("INSERT INTO events VALUES (2), (2), (3), (0), (NULL)").unwrap();
        database.execute("CREATE TABLE wide_events (source_id BIGINT)").unwrap();
        database
            .execute("INSERT INTO wide_events VALUES (-10000), (-10000), (10000), (0), (NULL)")
            .unwrap();
        drop(database);

        let sql = "SELECT source_id, COUNT(*) FROM events WHERE source_id <> 0 GROUP BY source_id ORDER BY COUNT(*) DESC";
        assert!(Database::query_native_once(name, sql).unwrap().is_none());
        assert_eq!(
            Database::query_native_group_count_once(name, sql).unwrap(),
            Some(vec![(2, 2), (3, 1)])
        );
        assert_eq!(
            Database::query_native_group_count_once(
                name,
                "SELECT source_id, COUNT(*) FROM wide_events WHERE source_id <> 0 GROUP BY source_id ORDER BY COUNT(*) DESC"
            )
            .unwrap(),
            Some(vec![(-10000, 2), (10000, 1)])
        );
        assert!(
            Database::query_native_group_count_once(name, "SELECT COUNT(*) FROM events")
                .unwrap()
                .is_none()
        );
        for changed_sql in [
            "SELECT source_id, COUNT(*) FROM events WHERE source_id <> 1 GROUP BY source_id ORDER BY COUNT(*) DESC",
            "SELECT source_id, COUNT(*) FROM events WHERE source_id <> 0 GROUP BY source_id ORDER BY source_id DESC",
            "SELECT source_id, COUNT(*) FROM events WHERE source_id <> 0 GROUP BY source_id ORDER BY COUNT(*) DESC LIMIT 1",
        ] {
            assert!(Database::query_native_group_count_once(name, changed_sql).unwrap().is_none());
        }
        let database = Database::open(name).unwrap();
        let rows = database.query(sql).unwrap().rows().collect::<Vec<_>>();
        assert_eq!(
            rows,
            vec![
                vec![Value::SmallInt(2), Value::BigInt(2)],
                vec![Value::SmallInt(3), Value::BigInt(1)]
            ]
        );
        drop(database);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn covering_projection_runs_grouped_distinct_from_bound_columns() {
        let path = std::env::temp_dir()
            .join(format!("brew-covering-distinct-plan-{}.rdb", std::process::id()));
        let name = path.to_str().unwrap();
        let database = Database::open(name).unwrap();
        database
            .execute("CREATE TABLE events (person BIGINT NOT NULL, zone INTEGER NOT NULL)")
            .unwrap();
        database
            .execute(
                "INSERT INTO events VALUES (9, 7), (2, 1), (9, 7), (2, 2), \
                 (2, 2), (5, 1), (9, 1), (7, 2)",
            )
            .unwrap();
        drop(database);
        brew_storage_native::build_run_projection(name, "events", "person", "zone").unwrap();

        let database = Database::open(name).unwrap();
        let plain = "SELECT zone, COUNT(DISTINCT person) FROM events GROUP BY zone ORDER BY zone";
        let result = database.query(plain).unwrap();
        assert_eq!(
            result.rows().collect::<Vec<_>>(),
            vec![
                vec![Value::Integer(1), Value::BigInt(3)],
                vec![Value::Integer(2), Value::BigInt(2)],
                vec![Value::Integer(7), Value::BigInt(1)],
            ]
        );
        assert!(
            result.metrics().unwrap().operators.iter().any(|operator| {
                operator.detail.as_deref() == Some("covering grouped distinct")
            })
        );
        let ranked = database
            .query("SELECT zone AS z, COUNT(DISTINCT person) AS n FROM events GROUP BY zone ORDER BY n DESC LIMIT 2")
            .unwrap();
        assert_eq!(
            ranked.rows().collect::<Vec<_>>(),
            vec![
                vec![Value::Integer(1), Value::BigInt(3)],
                vec![Value::Integer(2), Value::BigInt(2)],
            ]
        );
        assert!(
            ranked.metrics().unwrap().operators.iter().any(|operator| {
                operator.detail.as_deref() == Some("covering grouped distinct")
            })
        );
        // The projection keeps every row in another order, so it is an index rather than a kept
        // answer and turning the stored answers off leaves it in use.
        database.execute("SET stored_answers = false").unwrap();
        let read = database.query(plain).unwrap();
        assert_eq!(read.rows().collect::<Vec<_>>(), result.rows().collect::<Vec<_>>());
        assert!(
            read.metrics().unwrap().operators.iter().any(|operator| {
                operator.detail.as_deref() == Some("covering grouped distinct")
            })
        );
        database.execute("RESET stored_answers").unwrap();
        let filtered = database
            .query("SELECT zone, COUNT(DISTINCT person) FROM events WHERE zone > 0 GROUP BY zone ORDER BY zone")
            .unwrap();
        assert_eq!(filtered.rows().collect::<Vec<_>>(), result.rows().collect::<Vec<_>>());
        assert!(
            !filtered.metrics().unwrap().operators.iter().any(|operator| {
                operator.detail.as_deref() == Some("covering grouped distinct")
            })
        );
        database.execute("INSERT INTO events VALUES (3, 1)").unwrap();
        let stale = database.query(plain).unwrap();
        assert_eq!(stale.rows().next().unwrap(), vec![Value::Integer(1), Value::BigInt(4)]);
        assert!(
            !stale.metrics().unwrap().operators.iter().any(|operator| {
                operator.detail.as_deref() == Some("covering grouped distinct")
            })
        );
        drop(database);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn cold_extrema_shape_accepts_only_direct_bounds() {
        let parsed =
            brew_parser_duckdb::parse_ast("SELECT MIN(EventDate), MAX(EventDate) FROM hits").unwrap();
        assert_eq!(
            native_extrema_shape(&parsed),
            Some(("hits", "EventDate", ["min(EventDate)".into(), "max(EventDate)".into()]))
        );
        for sql in [
            "SELECT MIN(EventDate), MAX(EventDate) FROM hits WHERE EventDate > 0",
            "SELECT MIN(EventDate), MAX(EventDate) FROM hits LIMIT 1",
            "SELECT MIN(EventDate + 1), MAX(EventDate) FROM hits",
            "SELECT MIN(EventDate), MAX(OtherDate) FROM hits",
            "SELECT MIN(DISTINCT EventDate), MAX(EventDate) FROM hits",
        ] {
            let parsed = brew_parser_duckdb::parse_ast(sql).unwrap();
            assert_eq!(native_extrema_shape(&parsed), None, "{sql}");
        }
    }

    #[test]
    fn simple_extrema_statement_rejects_other_sql() {
        assert_eq!(
            native_simple_extrema_statement(" SELECT MIN(EventDate), MAX(EventDate) FROM hits; "),
            Some(("hits", "EventDate"))
        );
        for sql in [
            "SELECT MIN(EventDate), MAX(EventDate) FROM hits WHERE EventDate > 0",
            "SELECT MIN(EventDate), MAX(OtherDate) FROM hits",
            "SELECT MIN(EventDate + 1), MAX(EventDate) FROM hits",
            "SELECT MIN(EventDate), MAX(EventDate) FROM hits; SELECT 1",
            "SELECT MIN(EventDate), MAX(EventDate) FROM hits GROUP BY RegionID",
        ] {
            assert_eq!(native_simple_extrema_statement(sql), None, "{sql}");
        }
    }

    #[test]
    fn cold_extrema_matches_regular_execution_for_dates_and_nulls() {
        let path = std::env::temp_dir().join(format!("brew-q7-{}.rdb", std::process::id()));
        let name = path.to_str().unwrap();
        let database = Database::open(name).unwrap();
        database.execute("CREATE TABLE hits (EventDate DATE)").unwrap();
        database
            .execute("INSERT INTO hits VALUES (DATE '2013-07-31'), (NULL), (DATE '2013-07-02')")
            .unwrap();
        database.execute("CREATE TABLE small_hits (EventDate USMALLINT)").unwrap();
        database.execute("INSERT INTO small_hits VALUES (15917), (15888), (NULL)").unwrap();
        database.execute("CREATE TABLE empty_hits (EventDate DATE)").unwrap();
        database.execute("CREATE TABLE null_hits (EventDate DATE)").unwrap();
        database.execute("INSERT INTO null_hits VALUES (NULL)").unwrap();
        let cases = [
            "SELECT MIN(EventDate), MAX(EventDate) FROM hits",
            "SELECT MIN(EventDate), MAX(EventDate) FROM small_hits",
            "SELECT MIN(EventDate), MAX(EventDate) FROM empty_hits",
            "SELECT MIN(EventDate), MAX(EventDate) FROM null_hits",
        ];
        let expected = cases.map(|sql| database.query(sql).unwrap().rows().collect::<Vec<_>>());
        drop(database);
        for (sql, expected) in cases.into_iter().zip(expected) {
            let actual = Database::query_native_once(name, sql).unwrap().unwrap();
            assert_eq!(actual.rows().collect::<Vec<_>>(), expected, "{sql}");
        }
        assert_eq!(
            Database::query_native_extrema_values_once(
                name,
                "SELECT MIN(EventDate), MAX(EventDate) FROM hits"
            )
            .unwrap(),
            Some(NativeExtremaValues::Date { low: 15888, high: 15917 })
        );
        assert_eq!(
            Database::query_native_extrema_values_once(
                name,
                "SELECT MIN(EventDate), MAX(EventDate) FROM small_hits"
            )
            .unwrap(),
            Some(NativeExtremaValues::Integer { low: 15888, high: 15917 })
        );
        for table in ["empty_hits", "null_hits"] {
            let sql = format!("SELECT MIN(EventDate), MAX(EventDate) FROM {table}");
            assert_eq!(Database::query_native_extrema_values_once(name, &sql).unwrap(), None);
        }
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn cold_distinct_shape_accepts_only_a_direct_count() {
        let parsed = brew_parser_duckdb::parse_ast("SELECT COUNT(DISTINCT UserID) FROM hits").unwrap();
        assert_eq!(
            native_single_distinct_shape(&parsed),
            Some(("hits", "UserID", "count(DISTINCT UserID)".into()))
        );
        for sql in [
            "SELECT COUNT(DISTINCT UserID) FROM hits WHERE UserID > 0",
            "SELECT COUNT(DISTINCT UserID + 1) FROM hits",
            "SELECT COUNT(UserID) FROM hits",
            "SELECT COUNT(DISTINCT UserID) FROM hits LIMIT 1",
            "SELECT COUNT(DISTINCT UserID) FROM hits GROUP BY RegionID",
        ] {
            let parsed = brew_parser_duckdb::parse_ast(sql).unwrap();
            assert_eq!(native_single_distinct_shape(&parsed), None, "{sql}");
        }
    }

    #[test]
    fn simple_distinct_statement_rejects_other_sql() {
        assert_eq!(
            native_simple_distinct_statement(" SELECT COUNT(DISTINCT UserID) FROM hits; "),
            Some(("hits", "UserID"))
        );
        for sql in [
            "SELECT COUNT(DISTINCT UserID) FROM hits WHERE UserID > 0",
            "SELECT COUNT(DISTINCT UserID + 1) FROM hits",
            "SELECT COUNT(UserID) FROM hits",
            "SELECT COUNT(DISTINCT UserID) FROM hits; SELECT 1",
            "SELECT COUNT(DISTINCT UserID) FROM hits GROUP BY RegionID",
            "SELECT COUNT(DISTINCT UserID) FROM hits; ;",
        ] {
            assert_eq!(native_simple_distinct_statement(sql), None, "{sql}");
        }
    }

    #[test]
    fn cold_distinct_matches_regular_execution_with_nulls() {
        let path = std::env::temp_dir().join(format!("brew-q5-{}.rdb", std::process::id()));
        let name = path.to_str().unwrap();
        let database = Database::open(name).unwrap();
        database.execute("CREATE TABLE hits (UserID BIGINT)").unwrap();
        database.execute("INSERT INTO hits VALUES (1), (2), (1), (NULL)").unwrap();
        database.execute("CREATE TABLE empty_hits (UserID BIGINT)").unwrap();
        database.execute("CREATE TABLE null_hits (UserID BIGINT)").unwrap();
        database.execute("INSERT INTO null_hits VALUES (NULL)").unwrap();
        let cases = [
            "SELECT COUNT(DISTINCT UserID) FROM hits",
            "SELECT COUNT(DISTINCT UserID) FROM empty_hits",
            "SELECT COUNT(DISTINCT UserID) FROM null_hits",
        ];
        let expected = cases.map(|sql| database.query(sql).unwrap().rows().collect::<Vec<_>>());
        drop(database);
        for (sql, expected) in cases.into_iter().zip(expected) {
            let actual = Database::query_native_once(name, sql).unwrap().unwrap();
            assert_eq!(actual.rows().collect::<Vec<_>>(), expected, "{sql}");
        }
        assert_eq!(
            Database::query_native_distinct_value_once(
                name,
                "SELECT COUNT(DISTINCT UserID) FROM hits"
            )
            .unwrap(),
            Some(2)
        );
        for sql in [
            "SELECT COUNT(DISTINCT UserID) FROM empty_hits",
            "SELECT COUNT(DISTINCT UserID) FROM null_hits",
        ] {
            assert_eq!(Database::query_native_distinct_value_once(name, sql).unwrap(), Some(0));
        }
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn cold_average_shape_accepts_only_a_direct_aggregate() {
        let parsed = brew_parser_duckdb::parse_ast("SELECT AVG(UserID) FROM hits").unwrap();
        assert_eq!(
            native_single_average_shape(&parsed),
            Some(("hits", "UserID", "avg(UserID)".into()))
        );
        let aliased = brew_parser_duckdb::parse_ast("SELECT AVG(UserID) AS mean_user FROM hits").unwrap();
        assert_eq!(
            native_single_average_shape(&aliased),
            Some(("hits", "UserID", "mean_user".into()))
        );
        for sql in [
            "SELECT AVG(UserID) FROM hits WHERE UserID > 0",
            "SELECT AVG(DISTINCT UserID) FROM hits",
            "SELECT AVG(UserID + 1) FROM hits",
            "SELECT AVG(UserID) FROM hits LIMIT 1",
            "SELECT AVG(UserID) FROM hits GROUP BY RegionID",
        ] {
            let parsed = brew_parser_duckdb::parse_ast(sql).unwrap();
            assert_eq!(native_single_average_shape(&parsed), None, "{sql}");
        }
    }

    #[test]
    fn simple_average_statement_rejects_other_sql() {
        assert_eq!(
            native_simple_average_statement(" SELECT AVG(UserID) FROM hits; "),
            Some(("hits", "UserID"))
        );
        for sql in [
            "SELECT AVG(UserID) FROM hits WHERE UserID > 0",
            "SELECT AVG(DISTINCT UserID) FROM hits",
            "SELECT AVG(UserID + 1) FROM hits",
            "SELECT AVG(UserID) FROM hits; SELECT 1",
            "SELECT AVG(UserID) FROM hits GROUP BY RegionID",
            "SELECT AVG(UserID) FROM hits -- comment",
            "SELECT AVG(UserID) FROM hits; ;",
        ] {
            assert_eq!(native_simple_average_statement(sql), None, "{sql}");
        }
    }

    #[test]
    fn cold_average_matches_regular_execution_for_bigints_and_nulls() {
        let path = std::env::temp_dir().join(format!("brew-q4-{}.rdb", std::process::id()));
        let name = path.to_str().unwrap();
        let database = Database::open(name).unwrap();
        database.execute("CREATE TABLE hits (UserID BIGINT)").unwrap();
        database
            .execute("INSERT INTO hits VALUES (2414420660257356000), (2534231104689841000), (NULL)")
            .unwrap();
        database.execute("CREATE TABLE empty_hits (UserID BIGINT)").unwrap();
        database.execute("CREATE TABLE null_hits (UserID BIGINT)").unwrap();
        database.execute("INSERT INTO null_hits VALUES (NULL)").unwrap();
        let cases = [
            "SELECT AVG(UserID) FROM hits",
            "SELECT AVG(UserID) FROM empty_hits",
            "SELECT AVG(UserID) FROM null_hits",
        ];
        let expected = cases.map(|sql| database.query(sql).unwrap().rows().collect::<Vec<_>>());
        drop(database);
        for (sql, expected) in cases.into_iter().zip(expected) {
            let actual = Database::query_native_once(name, sql).unwrap().unwrap();
            assert_eq!(actual.rows().collect::<Vec<_>>(), expected, "{sql}");
        }
        assert_eq!(
            Database::query_native_average_value_once(name, "SELECT AVG(UserID) FROM hits")
                .unwrap(),
            Some((2414420660257356000_i128 + 2534231104689841000_i128) as f64 / 2.0)
        );
        for sql in ["SELECT AVG(UserID) FROM empty_hits", "SELECT AVG(UserID) FROM null_hits"] {
            assert_eq!(Database::query_native_average_value_once(name, sql).unwrap(), None);
        }
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn cold_three_aggregate_shape_accepts_only_the_certified_query() {
        let parsed = brew_parser_duckdb::parse_ast(
            "SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM hits",
        )
        .unwrap();
        assert_eq!(
            native_three_aggregate_shape(&parsed),
            Some((
                "hits",
                "AdvEngineID",
                "ResolutionWidth",
                ["sum(AdvEngineID)".into(), "count_star()".into(), "avg(ResolutionWidth)".into()]
            ))
        );
        for sql in [
            "SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM hits WHERE AdvEngineID > 0",
            "SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM hits LIMIT 1",
            "SELECT SUM(DISTINCT AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM hits",
            "SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM hits GROUP BY RegionID",
        ] {
            let parsed = brew_parser_duckdb::parse_ast(sql).unwrap();
            assert_eq!(native_three_aggregate_shape(&parsed), None, "{sql}");
        }
    }

    #[test]
    fn simple_three_statement_uses_requested_columns_and_rejects_other_clauses() {
        assert_eq!(
            native_simple_three_statement(
                " SELECT SUM(Points), COUNT(*), AVG(Width) FROM measurements; "
            ),
            Some(("measurements", "Points", "Width"))
        );
        for sql in [
            "SELECT SUM(Points), COUNT(*), AVG(Width) FROM measurements WHERE Points > 0",
            "SELECT SUM(DISTINCT Points), COUNT(*), AVG(Width) FROM measurements",
            "SELECT SUM(Points), COUNT(*), AVG(Width) FROM measurements GROUP BY Width",
            "SELECT SUM(Points), COUNT(*), AVG(Width) FROM measurements LIMIT 1",
            "SELECT SUM(Points), COUNT(*), AVG(Width) FROM measurements; SELECT 1",
            "SELECT SUM(Points), COUNT(*), AVG(Width + 1) FROM measurements",
            "SELECT SUM(select), COUNT(*), AVG(Width) FROM measurements",
            "SELECT SUM(Points), COUNT(*), AVG(Width) FROM from",
        ] {
            assert_eq!(native_simple_three_statement(sql), None, "{sql}");
        }
    }

    #[test]
    fn cold_three_aggregate_answers_from_native_catalog() {
        let path = std::env::temp_dir().join(format!("brew-q3-{}.rdb", std::process::id()));
        let name = path.to_str().unwrap();
        let database = Database::open(name).unwrap();
        database
            .execute("CREATE TABLE hits (AdvEngineID SMALLINT, ResolutionWidth SMALLINT)")
            .unwrap();
        database.execute("INSERT INTO hits VALUES (1, 100), (NULL, 200), (3, NULL)").unwrap();
        database
            .execute("CREATE TABLE empty_hits (AdvEngineID SMALLINT, ResolutionWidth SMALLINT)")
            .unwrap();
        database
            .execute("CREATE TABLE null_hits (AdvEngineID SMALLINT, ResolutionWidth SMALLINT)")
            .unwrap();
        database.execute("INSERT INTO null_hits VALUES (NULL, NULL)").unwrap();
        database.execute("CREATE TABLE measurements (Points SMALLINT, Width SMALLINT)").unwrap();
        database.execute("INSERT INTO measurements VALUES (2, 10), (5, 20)").unwrap();
        drop(database);
        let result = Database::query_native_once(
            name,
            "SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM hits",
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            result.rows().collect::<Vec<_>>(),
            vec![vec![Value::HugeInt(4), Value::BigInt(3), Value::Double(150.0)]]
        );
        assert_eq!(
            Database::query_native_three_values_once(
                name,
                "SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM hits",
            )
            .unwrap(),
            Some((4, 3, 150.0))
        );
        assert_eq!(
            Database::query_native_three_values_once(
                name,
                "SELECT SUM(Points), COUNT(*), AVG(Width) FROM measurements",
            )
            .unwrap(),
            Some((7, 2, 15.0))
        );
        assert_eq!(
            Database::query_native_three_values_once(
                name,
                "SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM hits; SELECT 1",
            )
            .unwrap(),
            None
        );
        for (table, count) in [("empty_hits", 0), ("null_hits", 1)] {
            let sql =
                format!("SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM {table}");
            let result = Database::query_native_once(name, &sql).unwrap().unwrap();
            assert_eq!(
                result.rows().collect::<Vec<_>>(),
                vec![vec![Value::Null, Value::BigInt(count), Value::Null]]
            );
        }
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn cold_count_shape_accepts_only_the_certified_query() {
        let parsed = brew_parser_duckdb::parse_ast("SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0")
            .expect("query parses");
        assert_eq!(native_nonzero_shape(&parsed), Some(("hits", "AdvEngineID", "count_star()")));
        for sql in [
            "SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 1",
            "SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0 LIMIT 1",
            "SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0 AND RegionID = 1",
            "SELECT COUNT(DISTINCT AdvEngineID) FROM hits WHERE AdvEngineID <> 0",
        ] {
            let parsed = brew_parser_duckdb::parse_ast(sql).expect("query parses");
            assert_eq!(native_nonzero_shape(&parsed), None, "{sql}");
        }
    }

    #[test]
    fn cold_nonzero_csv_count_uses_column_statistics() {
        let path = std::env::temp_dir().join(format!("brew-q2-csv-{}.rdb", std::process::id()));
        let name = path.to_str().unwrap();
        let database = Database::open(name).unwrap();
        database.execute("CREATE TABLE hits (AdvEngineID SMALLINT)").unwrap();
        database.execute("INSERT INTO hits VALUES (0), (0), (NULL), (2), (-3)").unwrap();
        database.execute("CREATE TABLE events (engine INTEGER)").unwrap();
        database.execute("INSERT INTO events VALUES (0), (8), (NULL)").unwrap();
        drop(database);
        let sql = "SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0";
        assert_eq!(Database::query_native_nonzero_value_once(name, sql).unwrap(), Some(2));
        assert_eq!(
            Database::query_native_nonzero_value_once(
                name,
                "select count(*) from events where engine <> 0;"
            )
            .unwrap(),
            Some(1)
        );
        assert_eq!(
            Database::query_native_nonzero_value_once(
                name,
                "SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 1"
            )
            .unwrap(),
            None
        );
        for sql in [
            "SELECT COUNT(*) FROM select WHERE AdvEngineID <> 0",
            "SELECT COUNT(*) FROM hits WHERE select <> 0",
        ] {
            assert_eq!(native_simple_nonzero_statement(sql), None);
            assert_eq!(Database::query_native_nonzero_value_once(name, sql).unwrap(), None);
        }
        std::fs::remove_file(path).unwrap();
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
        *database.shared.inner.loading.lock().unwrap() = Some(told);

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
        assert_eq!(super::directory_of(Path::new("db")), Path::new("."));
        assert_eq!(super::directory_of(Path::new("/data/db")), Path::new("/data"));
        assert_eq!(super::directory_of(Path::new("a/db")), Path::new("a"));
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
    fn catalog_snapshot_manager_exposes_memory_and_native_table_storage() {
        use brew_catalog::entry::EntryKind;
        use brew_common::Value;
        use brew_storage::datasource::{ScanHints, ScanRequest, SourceStatus};
        use brew_storage::engine::{ExactAggregateOp, TxnContext, TxnId};
        use brew_vector::Chunk;

        let path = std::env::temp_dir().join(format!(
            "brew-catalog-api-test-{}-{}.brew",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        let database =
            Database::open(path.to_str().expect("UTF-8 path")).expect("open database");
        database.execute("CREATE TABLE t (id BIGINT, label VARCHAR)").unwrap();
        database.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b'), (3, 'c')").unwrap();

        let txn = TxnContext::read_only(TxnId(1), 0);
        // An in-memory database exposes MemoryTableStorage.
        let mem_db = Database::open(":memory:").expect("open memory db");
        mem_db.execute("CREATE TABLE m (id BIGINT)").unwrap();
        mem_db.execute("INSERT INTO m VALUES (10), (20)").unwrap();
        let mgr_mem = mem_db.catalog_snapshot_manager().expect("snapshot manager");
        let cat = mgr_mem.get("memory").expect("memory catalog");
        let schema = cat.get_schema(&txn, "main").unwrap().expect("main schema");
        let entry = schema.lookup(&txn, EntryKind::Table, "m").unwrap().expect("table m");
        let tbl = entry.as_table().expect("table entry");
        assert_eq!(tbl.storage().backend_name(), "memory");

        // File-backed database exposes NativeTableStorage with exact aggregates and scan.
        database.execute("CHECKPOINT").unwrap();
        let default_name = database.shared.read().default_catalog().to_owned();
        let mgr_native = database.catalog_snapshot_manager().expect("snapshot manager");
        let cat = mgr_native.get(&default_name).expect("default catalog");
        let schema = cat.get_schema(&txn, "main").unwrap().expect("main schema");
        let entry = schema.lookup(&txn, EntryKind::Table, "t").unwrap().expect("table t");
        let tbl = entry.as_table().expect("table entry");
        assert_eq!(tbl.storage().backend_name(), "native");
        assert_eq!(
            tbl.storage().exact_aggregate().and_then(|a| a.evaluate(ExactAggregateOp::CountStar)),
            Some(Value::BigInt(3))
        );

        let scan = tbl
            .storage()
            .create_scan(&txn, &ScanRequest { columns: vec![0], ..ScanRequest::default() })
            .unwrap();
        scan.prepare(&ScanHints::default()).unwrap();
        let mut cursor = scan.init_local().unwrap();
        let mut out = Chunk::empty(&[]);
        let mut sum = 0i64;
        while cursor.next_chunk(&mut out).unwrap() == SourceStatus::HaveMore {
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
}
