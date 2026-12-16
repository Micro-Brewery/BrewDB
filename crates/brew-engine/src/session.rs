//! Connection state, session projection and cleanup.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::Duration;

use brew_catalog::{Catalog, Entry, QualifiedName, TEMP_CATALOG, same_name};
use brew_common::session::Postgres;
use brew_common::{
    Cancel, DeclaredType, Error, LogicalType, PreparedStatement, Result, Session, Value,
};
use brew_logical_planner::Plan;
use brew_logical_planner::bind::{Bound, Described, Parameters, Placeholders};
use brew_parser::ast;
use brew_parser::statement::{
    DeallocateStatement, ExecuteStatement, PrepareStatement, SelectStatement, SqlStatement,
    StatementKind,
};
use brew_storage::ReadMostly;
use brew_storage::txn::log::CommitSync;

use crate::journal::Journal;
use crate::result::QueryResult;
use crate::settings::{Local, Snapshot};
use crate::state::DatabaseState;
use crate::txn::serial::Reads;
use crate::txn::{Board, Open};

use crate::database::*;
use crate::query::{parse_statements, single_statement, statement_parameters, supply_parameters};

/// What one connection holds apart from the others. See [`crate::txn`].
#[derive(Debug)]
pub(crate) struct Conn {
    random: Arc<brew_common::random::Generator>,
    /// The transaction a `BEGIN` opened, until a `COMMIT` or a `ROLLBACK` closes it.
    pub(crate) open: Mutex<Option<Open>>,
    /// The transaction's own database state once it has touched the database, and an empty one otherwise.
    pub(crate) state: ReadMostly<DatabaseState>,
    /// Whether the statements read and write [`Conn::state`] rather than the committed state.
    pub(crate) private: AtomicBool,
    /// The log records the transaction staged for its commit, when the database has a log.
    pub(crate) staged: Mutex<Option<Journal>>,
    /// The database's, so a connection dropped in the middle of a transaction can close it.
    pub(crate) registry: Arc<Board>,
    /// The transaction the last statement met a row of and may wait for, zero for none. Set by
    /// [`Shared::claim`] as it fails the statement, and taken by [`Shared::execute_ast`], which
    /// waits once the statement has let go of everything and runs it again.
    pub(crate) blocked: AtomicU64,
    /// The number of the transaction the statement runs in, which `txid_current()` answers with.
    /// See [`Shared::in_transaction`].
    pub(crate) transaction: AtomicU64,
    /// Whether the last statement failed because it met a row another transaction holds or
    /// committed since the snapshot, set by [`Shared::clashed`] whether or not it may wait. See
    /// [`Shared::in_transaction`], which runs the first statement of a transaction again then.
    pub(crate) met: AtomicBool,
    /// Its number among the database's connections, which picks the log lane its commits go to.
    pub(crate) worker: usize,
    /// The statements `PREPARE` named, by the name in lower case, since the pin finds `"S"` under
    /// `s`.
    pub(crate) prepared: Mutex<BTreeMap<String, Arc<Named>>>,
    /// What `duckdb_prepared_statements()` lists for [`Conn::prepared`], in the same order, made
    /// again whenever a statement is prepared or deallocated.
    pub(crate) listed: Mutex<Arc<[PreparedStatement]>>,
    /// The PostgreSQL session that speaks through this connection, from
    /// [`crate::Connection::set_postgres`].
    pub(crate) postgres: Mutex<Option<Arc<Postgres>>>,
    /// When the transaction a `BEGIN` opened began, in microseconds since the epoch, zero for none.
    /// Kept apart from [`Conn::open`] so that reading the session does not take that lock.
    pub(crate) begun: AtomicI64,
    /// When the client sent the statement that runs now, zero when no server records it. See
    /// [`crate::Connection::set_statement_start`].
    pub(crate) received: AtomicI64,
    /// The plans of the last queries this connection ran as text, oldest first. See
    /// [`Shared::cached_simple`].
    pub(crate) simple: Mutex<Vec<Arc<Simple>>>,
    /// The tables the `TRUNCATE` that runs now empties, see [`Shared::truncate`]. Every table
    /// whose foreign key points into one of them is in the list too, so a delete from one of them
    /// leaves nobody's parent behind and does not look.
    pub(crate) truncating: Mutex<Vec<QualifiedName>>,
    /// The temporary table, view or sequence the statement that runs now makes, set before the
    /// statement changes the catalog and taken by [`Shared::keep_temporary`] once it is done.
    pub(crate) making: Mutex<Option<QualifiedName>>,
    /// The temporary tables, views and sequences this connection made, with the oid each had, in
    /// the order they were made. They belong to the session that made them, so the connection
    /// removes the ones still there when it closes.
    pub(crate) temporary: Mutex<Vec<(QualifiedName, i64)>>,
    /// The database, so a connection that closes can remove its temporary objects. Weak, so that
    /// the connection alone does not keep the database open.
    pub(crate) database: Weak<DatabaseInstance>,
    /// The settings this connection set for itself, which it reads in front of the database's.
    /// See [`crate::settings::Local`].
    pub(crate) local: Mutex<Option<Box<Local>>>,
    /// What the open transaction read, when it is a serializable one.
    pub(crate) reads: Reads,
}

/// How many plans a connection keeps by the text of their query.
pub(crate) const SIMPLE_PLANS: usize = 32;

/// The value of `off` among the options of `synchronous_commit`, from `guc_tables.c`.
pub(crate) const SYNC_OFF: u8 = 4;

/// The optimized plan of a query, kept by its exact text, with what it was bound against.
///
/// A plan is good again while the catalog, the database settings and the session are the same as
/// when it was bound, `08-the-dialect.md` section 8.14. Only a query that reads nothing that
/// changes between two statements is kept, see [`simple_cacheable`].
#[derive(Debug)]
pub(crate) struct Simple {
    pub(crate) sql: String,
    pub(crate) catalog_generation: u64,
    pub(crate) settings_revision: u64,
    pub(crate) session: Session,
    pub(crate) plan: Arc<Plan>,
}

/// A statement `PREPARE` gave a name to, parsed, with its parameters in the order they were
/// written and the plans `EXECUTE` keeps for it.
#[derive(Debug)]
pub(crate) struct Named {
    pub(crate) sql: String,
    pub(crate) statements: Vec<Box<dyn SqlStatement>>,
    pub(crate) names: Vec<String>,
    pub(crate) listed: PreparedStatement,
    pub(crate) kept: brew_logical_planner::bind::Kept,
}

impl Conn {
    pub(crate) fn new(instance: &Arc<DatabaseInstance>, worker: usize) -> Self {
        let registry = Arc::clone(&instance.registry);
        Self {
            random: Arc::default(),
            open: Mutex::default(),
            // Only the thread of the connection reads it, so one reader slot is enough.
            state: ReadMostly::narrow(DatabaseState::bare()),
            private: AtomicBool::new(false),
            staged: Mutex::default(),
            registry,
            blocked: AtomicU64::new(0),
            transaction: AtomicU64::new(0),
            met: AtomicBool::new(false),
            worker,
            prepared: Mutex::default(),
            listed: Mutex::default(),
            simple: Mutex::default(),
            truncating: Mutex::default(),
            local: Mutex::default(),
            postgres: Mutex::default(),
            begun: AtomicI64::new(0),
            received: AtomicI64::new(0),
            making: Mutex::default(),
            temporary: Mutex::default(),
            database: Arc::downgrade(instance),
            reads: Reads::default(),
        }
    }

    /// Removes the temporary objects this connection made that are still the ones it made, last
    /// first, so a view goes before the table it reads. One that another session dropped and made
    /// again under the same name has another oid and stays.
    pub(crate) fn drop_temporary(&mut self) {
        let made = std::mem::take(self.temporary.get_mut().unwrap_or_else(PoisonError::into_inner));
        if made.is_empty() {
            return;
        }
        let Some(instance) = self.database.upgrade() else { return };
        let _writing = instance.writer.lock().unwrap_or_else(PoisonError::into_inner);
        let mut state = instance.state.write();
        for (name, oid) in made.iter().rev() {
            // A failure leaves the object where it is, which is what the session had before.
            let _ = match temporary_oid(&state.catalog, name) {
                Some((Some(Entry::Table), found)) if found == *oid => state
                    .catalog
                    .trigger_dependents(name, true)
                    .and_then(|()| state.drop_table(name)),
                Some((Some(Entry::View), found)) if found == *oid => state
                    .catalog
                    .trigger_dependents(name, true)
                    .and_then(|()| state.catalog.drop_view(name)),
                Some((None, found)) if found == *oid => state.drop_sequence(name, true),
                _ => Ok(()),
            };
        }
    }
}

/// What a name in the temporary database is now and its oid: a table, a view, or a sequence for
/// `None`.
pub(crate) fn temporary_oid(
    catalog: &Catalog,
    name: &QualifiedName,
) -> Option<(Option<Entry>, i64)> {
    match catalog.entry(name) {
        Ok(Entry::Table) => catalog.table(name).ok().map(|table| (Some(Entry::Table), table.oid())),
        Ok(Entry::View) => catalog.view(name).ok().map(|view| (Some(Entry::View), view.oid())),
        Err(_) => catalog.sequence(name).ok().map(|sequence| (None, sequence.oid())),
    }
}

/// The temporary table, view or sequence a statement makes, if it makes one.
pub(crate) fn temporary_made(bound: &Bound) -> Option<QualifiedName> {
    let name = match bound {
        Bound::CreateTable(create) => &create.name,
        Bound::CreateView(create) => &create.name,
        Bound::Sequence(change) if !change.drop && change.owner.is_none() => {
            change.name.as_ref()?
        }
        _ => return None,
    };
    same_name(&name.catalog, TEMP_CATALOG).then(|| name.clone())
}

/// A transaction still open when its connection goes away never committed, so what it changed
/// goes with it, and the rows it claimed are free for the others.
///
/// The temporary objects it made go too, as they do when a PostgreSQL session or a DuckDB
/// connection ends.
impl Drop for Conn {
    fn drop(&mut self) {
        let open = self.open.get_mut().unwrap_or_else(PoisonError::into_inner).take();
        if let Some(snapshot) = open.and_then(|open| open.snapshot) {
            self.registry.end(snapshot.id, false);
        }
        if let Some(postgres) =
            self.postgres.get_mut().unwrap_or_else(PoisonError::into_inner).as_ref()
        {
            postgres.advisory.end_session(postgres.backend);
        }
        self.drop_temporary();
    }
}

impl Shared {
    /// Attach transaction and protocol state to the shared SQL projection.
    pub(crate) fn session(&self) -> Session {
        let mut session = self.config_snapshot().session.clone();
        session.set_random(self.conn.random.clone());
        let postgres = self.conn.postgres.lock().unwrap_or_else(PoisonError::into_inner).clone();
        if postgres.is_some() {
            session.set_postgres(postgres);
        }
        let begun = self.conn.begun.load(Ordering::Acquire);
        if begun != 0 {
            session.set_begun(Some(begun));
        }
        let received = self.conn.received.load(Ordering::Acquire);
        if received != 0 {
            session.set_statement_start(Some(received));
        }
        session.set_transaction(self.conn.transaction.load(Ordering::Relaxed));
        session
            .set_prepared(self.conn.listed.lock().unwrap_or_else(PoisonError::into_inner).clone());
        session
    }
}

/// Captured once at the statement boundary, including the revision used for plan caching.
#[derive(Debug)]
pub(crate) struct BoundConfig {
    pub(crate) snapshot: Arc<Snapshot>,
    pub(crate) revision: u64,
    pub(crate) query_override: bool,
    pub(crate) pool: brew_pipeline::Pool,
    pub(crate) memory: Option<brew_common::Memory>,
}

impl Shared {
    pub(crate) fn config_snapshot(&self) -> Arc<Snapshot> {
        if let Some(bound) = &self.bound {
            return Arc::clone(&bound.snapshot);
        }
        let local = self.conn.local.lock().unwrap_or_else(PoisonError::into_inner);
        self.instance.settings.snapshot(local.as_deref())
    }

    /// Check for schema drops and detachments by other connections before binding.
    pub(crate) fn entry_snapshot(&self) -> Arc<Snapshot> {
        let snapshot = self.config_snapshot();
        if self.bound.is_none() && !snapshot.search().entries().is_empty() {
            let state = self.state().read();
            if self.reconcile_search(&state.catalog, &snapshot).expect("registered search settings")
            {
                return self.config_snapshot();
            }
        }
        snapshot
    }

    pub(crate) fn refresh_search(&self, catalog: &Catalog) -> Result<()> {
        self.reconcile_search(catalog, &self.config_snapshot()).map(|_| ())
    }

    fn reconcile_search(&self, catalog: &Catalog, snapshot: &Snapshot) -> Result<bool> {
        let Some(path) = snapshot.search().reconciled(catalog) else { return Ok(false) };
        let mut local = self.conn.local.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(current) = local.as_deref() else { return Ok(false) };
        // A concurrent SET on this connection takes precedence over an older statement.
        let active = self.instance.settings.snapshot(Some(current));
        if !std::ptr::eq(active.search(), snapshot.search()) {
            return Ok(false);
        }
        let mut layer = (*current.layer).clone();
        if path.is_empty() {
            layer.reset("schema")?;
            layer.reset("search_path")?;
        } else {
            crate::settings::store_search(&path, &mut layer)?;
        }
        Local::replace_layer(&mut local, layer);
        self.instance.settings_revision.fetch_add(1, Ordering::Release);
        Ok(true)
    }

    pub(crate) fn revision(&self) -> u64 {
        self.bound
            .as_ref()
            .map_or_else(|| self.instance.settings_revision.load(Ordering::Acquire), |b| b.revision)
    }

    pub(crate) fn has_query_override(&self) -> bool {
        self.bound.as_ref().is_some_and(|b| b.query_override)
    }

    pub(crate) fn has_local(&self) -> bool {
        self.config_snapshot().local
    }

    pub(crate) fn fresh_statement(&self) -> Self {
        Self { bound: None, ..self.clone() }.statement()
    }

    pub(crate) fn statement(&self) -> Self {
        if self.bound.is_some() {
            return self.clone();
        }
        let revision = self.revision();
        self.bind_config(self.entry_snapshot(), revision, false)
    }

    fn bind_config(&self, snapshot: Arc<Snapshot>, revision: u64, query_override: bool) -> Self {
        let pool = self.instance.pool.for_statement(snapshot.open.threads());
        let memory = snapshot
            .private_memory
            .then(|| self.instance.memory.for_statement(snapshot.open.memory_limit()));
        let bound = Arc::new(BoundConfig { snapshot, revision, pool, memory, query_override });
        Self { bound: Some(bound), ..self.clone() }
    }

    pub(crate) fn with_query_config(&self, config: &crate::QueryConfig) -> Result<Self> {
        let revision = self.revision();
        let base = self.entry_snapshot();
        let layer = crate::runtime::options(
            &base.config,
            brew_common::config::Scope::Query,
            config.iter(),
            Some(self),
        )?;
        Ok(self.bind_config(base.overlay(Arc::new(layer))?, revision, true))
    }

    pub(crate) fn with_session_config(
        &self,
        config: &crate::SessionConfig,
    ) -> Result<crate::Connection> {
        let shared = self.another();
        let base = shared.instance.settings.current();
        let layer = crate::runtime::options(
            &base.config,
            brew_common::config::Scope::Session,
            config.iter(),
            Some(&shared),
        )?;
        if !layer.is_empty() {
            *shared.conn.local.lock().unwrap_or_else(PoisonError::into_inner) =
                Some(Box::new(Local::new(layer)));
        }
        Ok(crate::Connection::new(shared))
    }
}

impl Shared {
    /// Records the PostgreSQL session that speaks through this connection.
    pub(crate) fn set_statement_start(&self, micros: i64) {
        self.conn.received.store(micros, Ordering::Release);
    }
}

impl Shared {
    /// What this commit waits for. In a PostgreSQL session `synchronous_commit = off` does not
    /// wait, and its other values wait as `commit_sync` of the database says.
    pub(crate) fn commit_sync(&self) -> CommitSync {
        let postgres = self.conn.postgres.lock().unwrap_or_else(PoisonError::into_inner);
        let off = postgres.as_ref().is_some_and(|postgres| {
            brew_common::guc::find("synchronous_commit").is_some_and(|parameter| {
                postgres.settings.setting(parameter) == brew_common::guc::Setting::Enum(SYNC_OFF)
            })
        });
        drop(postgres);
        if off { CommitSync::None } else { self.config_snapshot().commit_sync() }
    }
}

impl Shared {
    pub(crate) fn set_postgres(&self, postgres: Arc<Postgres>) {
        let mut current = self.conn.postgres.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(previous) = current.as_ref()
            && (previous.backend != postgres.backend
                || !Arc::ptr_eq(&previous.advisory, &postgres.advisory))
        {
            previous.advisory.end_session(previous.backend);
        }
        *current = Some(postgres);
    }
}

impl Shared {
    /// Whether a PostgreSQL session speaks through this connection.
    pub(crate) fn is_postgres(&self) -> bool {
        self.conn.postgres.lock().unwrap_or_else(PoisonError::into_inner).is_some()
    }
}

impl Shared {
    /// A fresh token for one statement, sharing `cancel`'s flag and carrying the time limit.
    ///
    /// In a PostgreSQL session the limit is `statement_timeout` when it is above zero. The token is
    /// also the one that the waits of the session look at, such as `pg_sleep` and the wait for an
    /// advisory lock, so that the limit stops them too. Otherwise the limit is
    /// `max_execution_time` when a statement has set it above zero, and the query timeout the
    /// database was opened with otherwise. Each source has its own sentence for a stopped query.
    pub(crate) fn restart(&self, cancel: &Cancel) -> Cancel {
        let postgres = self.conn.postgres.lock().unwrap_or_else(PoisonError::into_inner).clone();
        if let Some(postgres) = postgres {
            let millis = match brew_common::guc::find("statement_timeout")
                .map(|parameter| postgres.settings.setting(parameter))
            {
                Some(brew_common::guc::Setting::Int(millis)) => millis,
                _ => 0,
            };
            let token = match millis > 0 {
                true => cancel
                    .restart(Some(Duration::from_millis(millis.unsigned_abs().into())))
                    .from_statement_timeout(),
                false => self.restart_engine(cancel),
            };
            postgres.advisory.register(postgres.backend, token.clone());
            return token;
        }
        self.restart_engine(cancel)
    }
}

impl Shared {
    /// [`Shared::restart`] with the limits of the engine only.
    pub(crate) fn restart_engine(&self, cancel: &Cancel) -> Cancel {
        let snapshot = self.config_snapshot();
        let millis = snapshot.timeout;
        if millis > 0 {
            let limit = Duration::from_millis(millis.unsigned_abs());
            return cancel.restart(Some(limit)).from_setting();
        }
        cancel.restart(snapshot.open.query_timeout())
    }
}

impl Shared {
    /// The token a statement of this database's runs under, when nobody holds one of their own.
    ///
    /// It carries the time limit and nothing can interrupt it, because there is nobody holding the
    /// other half. [`Connection`] is where the other half lives.
    pub(crate) fn token<'a>(&'a self, sql: &'a str) -> crate::query::Query<'a> {
        self.scope(sql, self.restart(&Cancel::new()))
    }
}

impl Shared {
    /// The statements this connection holds by name.
    pub(crate) fn prepared(&self) -> MutexGuard<'_, BTreeMap<String, Arc<Named>>> {
        self.conn.prepared.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Shared {
    /// Runs `PREPARE`, `EXECUTE` or `DEALLOCATE`, which work on the statements the connection
    /// holds rather than on the database, or answers `None` for any other statement.
    pub(crate) fn prepared_statement(
        &self,
        stmts: &[Box<dyn SqlStatement>],
        sql: &str,
        cancel: &crate::query::Query<'_>,
    ) -> Option<Result<QueryResult>> {
        let first = stmts.first()?;
        let answer = if let Some(prep) = first.downcast_ref::<PrepareStatement>() {
            self.prepare_named(&prep.name, &prep.text)
        } else if let Some(exec) = first.downcast_ref::<ExecuteStatement>() {
            self.execute_named(exec, sql, cancel)
        } else {
            let dealloc = first.downcast_ref::<DeallocateStatement>()?;
            // The pin says nothing about a name it does not hold.
            let mut prepared = self.prepared();
            if prepared.remove(&dealloc.name.to_lowercase()).is_some() {
                self.relist(&prepared);
            }
            Ok(QueryResult::empty())
        };
        Some(answer)
    }
}

impl Shared {
    /// Parses `text` and holds it under `name`, in place of whatever was held there.
    ///
    /// The pin binds the statement as it prepares it, so a table or a column that is not there is
    /// refused now rather than at the first `EXECUTE`. There are no values yet, so the statement
    /// is bound with each parameter `NULL` and only the errors about names are kept, since a value
    /// for a parameter could not have changed those.
    pub(crate) fn prepare_named(&self, name: &str, text: &str) -> Result<QueryResult> {
        let session = self.session();
        let statements = parse_statements(&session, text)?;
        let names = statement_parameters(&statements);
        let mut trial = Parameters::new();
        for parameter in &names {
            trial.set(parameter.clone(), Value::Null);
        }
        let bound = single_statement(&statements)
            .and_then(|stmt| self.bind_sql_statement(stmt, &self.read(), &trial, &session));
        if let Err(error) = bound
            && (error.code() == brew_common::ErrorCode::Catalog
                || error.message().starts_with("Referenced column"))
        {
            return Err(error);
        }
        let deparsed = statements
            .first()
            .and_then(|s| s.ast())
            .map_or_else(|| text.to_string(), |ast| brew_parser::deparse::prepared(ast, text));
        let listed = PreparedStatement {
            name: name.to_string(),
            statement: deparsed,
            parameters: names.len(),
            results: self.result_types(&statements, &names, &session),
        };
        let kept = brew_logical_planner::bind::Kept::default();
        let named = Arc::new(Named { sql: text.to_string(), statements, names, listed, kept });
        let mut prepared = self.prepared();
        prepared.insert(name.to_lowercase(), named);
        self.relist(&prepared);
        Ok(QueryResult::empty())
    }
}

impl Shared {
    /// Makes the list `duckdb_prepared_statements()` reads again from the statements held now.
    pub(crate) fn relist(&self, prepared: &BTreeMap<String, Arc<Named>>) {
        let listed = prepared.values().map(|named| named.listed.clone()).collect();
        *self.conn.listed.lock().unwrap_or_else(PoisonError::into_inner) = listed;
    }
}

impl Shared {
    pub(crate) fn describe(
        &self,
        stmts: &[Box<dyn SqlStatement>],
        names: &[String],
        declared: &[Option<LogicalType>],
        types: &[Option<DeclaredType>],
    ) -> Result<Described> {
        let declared = names
            .iter()
            .enumerate()
            .map(|(at, name)| (name.clone(), declared.get(at).cloned().flatten()))
            .collect();
        let placeholders = Placeholders::new(declared);
        if let [stmt] = stmts
            && matches!(
                stmt.kind(),
                StatementKind::Select
                    | StatementKind::Insert
                    | StatementKind::Update
                    | StatementKind::Delete
            )
        {
            let mut parameters = Parameters::describing(placeholders.clone());
            for (name, ty) in names.iter().zip(types) {
                if let Some(ty) = ty {
                    parameters.declare(name.clone(), *ty);
                }
            }
            self.bind_sql_statement(stmt.as_ref(), &self.read(), &parameters, &self.session())?;
        }
        Ok(placeholders.described())
    }
}

impl Shared {
    /// Runs the statement held under `name` with the values the query `values` answers, by the
    /// names that query gives its columns or by position when it gives them none.
    pub(crate) fn execute_named(
        &self,
        exec: &ExecuteStatement,
        sql: &str,
        cancel: &crate::query::Query<'_>,
    ) -> Result<QueryResult> {
        let name = exec.name.as_str();
        let values = exec.values;
        let ast = &exec.ast;
        let named = self.prepared().get(&name.to_lowercase()).cloned();
        let named = named.ok_or_else(|| {
            Error::binder(format!("Prepared statement \"{name}\" does not exist"))
        })?;
        let mut parameters = Parameters::new();
        if values != brew_parser::NONE {
            let asked: Box<dyn SqlStatement> =
                Box::new(SelectStatement { ast: Arc::clone(ast), query: values });
            let row = self.execute_statements(
                std::slice::from_ref(&asked),
                sql,
                &Parameters::new(),
                &cancel.internal(),
                0,
            )?;
            let ast::QueryBody::Select(select) = ast.query(values).body else {
                return Err(Error::internal("the values of an EXECUTE are not a select list"));
            };
            for (at, target) in ast.target_list(ast.select(select).targets).iter().enumerate() {
                let name = if target.alias == brew_parser::NONE {
                    (at + 1).to_string()
                } else {
                    ast.string(target.alias).to_string()
                };
                let value = row.value_at(0, at);
                if value.is_null()
                    && let Some(ty) = row.types().get(at)
                    && *ty != LogicalType::Null
                {
                    parameters.type_null(name.clone(), ty.clone());
                }
                parameters.set(name, value);
            }
        }
        // Excess first, which is the order the pin checks in from SQL.
        let excess: Vec<&str> = parameters
            .names()
            .filter(|name| !named.names.iter().any(|held| held.eq_ignore_ascii_case(name)))
            .collect();
        if !excess.is_empty() {
            return Err(Error::invalid_input(format!(
                "Parameter argument/count mismatch, identifiers of the excess parameters: {}",
                excess.join(", ")
            )));
        }
        supply_parameters(&cancel.session(self.session()), &named.names, &mut parameters)?;
        // A private configuration must neither read nor replace the connection's bound plan.
        if !self.has_query_override() {
            parameters.keep_in(named.kept.clone());
        }
        self.execute_statements(&named.statements, &named.sql, &parameters, cancel, 0)
    }
}

impl Shared {
    /// Records the temporary object the statement made, when it made one, with its oid, so the
    /// connection can tell it from another made later under the same name.
    pub(crate) fn keep_temporary(&self, done: bool) {
        let made = self.conn.making.lock().unwrap_or_else(PoisonError::into_inner).take();
        let Some(name) = made.filter(|_| done) else { return };
        let found = temporary_oid(&self.read().catalog, &name);
        if let Some((_, oid)) = found {
            self.conn.temporary.lock().unwrap_or_else(PoisonError::into_inner).push((name, oid));
        }
    }
}
