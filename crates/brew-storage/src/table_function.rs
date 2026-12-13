//! Extensible table function contracts (aligned with DuckDB's `TableFunction`).
//!
//! External file readers (`read_parquet`, `read_csv`), table generators (`generate_series`),
//! and system metadata views (`duckdb_tables`, `pg_catalog.*`) implement [`TableFunction`] so
//! planning and execution treat them uniformly.

use std::any::Any;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::sync::{Arc, RwLock};

use brew_common::function_id::FunctionId;
use brew_common::{Error, Field, Result, Value};

use crate::datasource::{ScanCapabilities, ScanRequest, TableScanner, TableStatistics};
use crate::engine::{TableStorage, TxnContext};

/// Evaluated positional and named arguments supplied to [`TableFunction::bind`].
#[derive(Debug, Clone, Default)]
pub struct TableFunctionArgs {
    /// Positional argument values.
    pub positional: Vec<Value>,
    /// Named keyword argument values (`name => value`).
    pub named: BTreeMap<String, Value>,
}

/// Argument types presented to an extension before evaluation.
#[derive(Debug, Clone, Default)]
pub struct TableFunctionTypes {
    pub positional: Vec<brew_common::LogicalType>,
    pub named: BTreeMap<String, brew_common::LogicalType>,
}

/// A fixed output schema and the argument types selected by overload resolution.
/// The binder inserts casts to these types before execution.
#[derive(Debug, Clone)]
pub struct TableFunctionSignature {
    pub arguments: TableFunctionTypes,
    pub fields: Vec<Field>,
}

/// Bind-time context supplied to [`TableFunction::bind_with_context`].
///
/// Carries session settings and an optional caller-supplied opaque host context (for example a
/// catalog snapshot for metadata table functions) without coupling `brew-expr` to higher crates.
#[derive(Debug, Clone, Copy)]
pub struct TableFunctionBindContext<'a> {
    /// Active session state (timezone, search path, settings).
    pub session: &'a brew_common::Session,
    /// Optional opaque host context provided by the caller.
    pub host: Option<&'a (dyn Any + Send + Sync)>,
}

impl<'a> TableFunctionBindContext<'a> {
    /// Creates a bind context carrying only the active session.
    #[must_use]
    pub fn new(session: &'a brew_common::Session) -> Self {
        Self { session, host: None }
    }

    /// Attaches an opaque host reference for metadata-aware table functions.
    #[must_use]
    pub fn with_host(mut self, host: &'a (dyn Any + Send + Sync)) -> Self {
        self.host = Some(host);
        self
    }

    /// Downcasts the attached host context to `T`, if present and matching.
    #[must_use]
    pub fn host<T: Any + Send + Sync + 'static>(&self) -> Option<&'a T> {
        self.host.and_then(|h| h.downcast_ref::<T>())
    }
}

/// Immutable bound state returned by [`TableFunction::bind`] and passed into scan creation.
pub trait TableFunctionBindData: Any + Debug + Send + Sync {
    /// Output columns produced by this table function invocation.
    fn schema(&self) -> &[Field];

    /// A reader that already bound a relation can return it directly. Other extensions
    /// use the default read-only adapter around their bind data and create_scan hook.
    fn storage(&self) -> Option<Arc<dyn TableStorage>> {
        None
    }

    /// Optional statistics discovered at bind time (for example from Parquet footers).
    fn statistics(&self) -> Option<&dyn TableStatistics> {
        None
    }
}

impl dyn TableFunctionBindData {
    /// Downcasts to a concrete bind data type inside the owning [`TableFunction`].
    #[must_use]
    pub fn downcast_ref<T: TableFunctionBindData>(&self) -> Option<&T> {
        (self as &dyn Any).downcast_ref::<T>()
    }
}

/// Contract for any table-valued function or external format reader.
pub trait TableFunction: Debug + Send + Sync {
    /// Canonical lowercase function name.
    fn name(&self) -> &str;

    /// Additional lowercase SQL aliases registered alongside [`Self::name`].
    fn aliases(&self) -> &[&str] {
        &[]
    }

    /// Optional human-readable description exposed to metadata table functions.
    fn description(&self) -> &str {
        ""
    }

    /// Whether scans created by this table function honor column projection pushdown.
    fn supports_projection_pushdown(&self) -> bool {
        false
    }

    /// Whether scans created by this table function honor filter pushdown.
    fn supports_filter_pushdown(&self) -> bool {
        false
    }

    /// Classify a comparison without opening a scanner. Legacy pruning is always advisory.
    fn filter_pushdown(
        &self,
        _test: &brew_common::bounds::Test,
    ) -> crate::datasource::FilterPushdown {
        if self.supports_filter_pushdown() {
            crate::datasource::FilterPushdown::Inexact
        } else {
            crate::datasource::FilterPushdown::Unsupported
        }
    }

    /// Whether a scanner can stop after a specified number of matching rows.
    fn supports_limit_pushdown(&self) -> bool {
        false
    }

    /// Opt into execution-time arguments when types alone determine the schema.
    /// Returning None keeps value-dependent binding, e.g. for file discovery.
    ///
    /// # Errors
    /// Rejects unsupported argument types, names or arity.
    fn signature(&self, _given: &TableFunctionTypes) -> Result<Option<TableFunctionSignature>> {
        Ok(None)
    }

    /// Resolves schema, file lists, and bind-time metadata from arguments.
    ///
    /// # Errors
    /// Returns an error if arguments are invalid or external metadata cannot be read.
    fn bind(&self, args: &TableFunctionArgs) -> Result<Arc<dyn TableFunctionBindData>>;

    /// Context-aware bind hook for table functions that inspect session or catalog state.
    ///
    /// Defaults to forwarding to [`Self::bind`].
    ///
    /// # Errors
    /// Returns an error if arguments are invalid or external metadata cannot be read.
    fn bind_with_context(
        &self,
        args: &TableFunctionArgs,
        _context: TableFunctionBindContext<'_>,
    ) -> Result<Arc<dyn TableFunctionBindData>> {
        self.bind(args)
    }

    /// Builds a [`TableScanner`] for executing the bound table function with optional pushdowns.
    ///
    /// # Errors
    /// Returns an error if scan initialization fails.
    fn create_scan(
        &self,
        bind_data: &Arc<dyn TableFunctionBindData>,
        request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>>;
}

/// A bound invocation is a read-only relation. It holds no per-execution cursor or work queue.
#[derive(Debug)]
pub struct TableFunctionStorage {
    function: Arc<dyn TableFunction>,
    binding: Invocation,
}

#[derive(Debug)]
enum Invocation {
    Constant(Arc<dyn TableFunctionBindData>),
    Deferred(Vec<Field>),
}

impl TableFunctionStorage {
    /// Retain the chosen implementation and the schema it bound for this call.
    #[must_use]
    pub fn new(function: Arc<dyn TableFunction>, data: Arc<dyn TableFunctionBindData>) -> Self {
        Self { function, binding: Invocation::Constant(data) }
    }

    #[must_use]
    pub fn deferred(function: Arc<dyn TableFunction>, fields: Vec<Field>) -> Self {
        Self { function, binding: Invocation::Deferred(fields) }
    }

    #[must_use]
    pub fn needs_arguments(&self) -> bool {
        matches!(self.binding, Invocation::Deferred(_))
    }

    /// Materialize this execution's invocation. The declared schema and the
    /// function's pushdown guarantees must hold for every argument value.
    ///
    /// # Errors
    /// Returns the extension's bind error or a schema mismatch.
    pub fn instantiate(
        &self,
        args: &TableFunctionArgs,
        context: TableFunctionBindContext<'_>,
    ) -> Result<Self> {
        let data = self.function.bind_with_context(args, context)?;
        if self.schema() != data.schema() {
            return Err(Error::binder(format!(
                "{} returned a different schema at execution",
                self.function.name()
            )));
        }
        Ok(Self::new(Arc::clone(&self.function), data))
    }
}

#[derive(Debug)]
struct UnknownStatistics;
impl TableStatistics for UnknownStatistics {}

impl TableStorage for TableFunctionStorage {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }

    fn backend_name(&self) -> &'static str {
        "table_function"
    }

    fn table_name(&self) -> &str {
        self.function.name()
    }

    fn schema(&self) -> &[Field] {
        match &self.binding {
            Invocation::Constant(data) => data.schema(),
            Invocation::Deferred(fields) => fields,
        }
    }

    fn revision(&self) -> u64 {
        // This immutable invocation has no catalog revision. It cannot validate a cached table.
        0
    }

    fn statistics(&self) -> &dyn TableStatistics {
        match &self.binding {
            Invocation::Constant(data) => data.statistics().unwrap_or(&UnknownStatistics),
            Invocation::Deferred(_) => &UnknownStatistics,
        }
    }

    fn capabilities(&self) -> ScanCapabilities {
        ScanCapabilities {
            projection_pushdown: self.function.supports_projection_pushdown(),
            filter_pushdown: self.function.supports_filter_pushdown(),
            limit_pushdown: self.function.supports_limit_pushdown(),
            ..ScanCapabilities::default()
        }
    }

    fn filter_pushdown(
        &self,
        test: &brew_common::bounds::Test,
    ) -> crate::datasource::FilterPushdown {
        self.function.filter_pushdown(test)
    }

    fn create_scanner(
        &self,
        _txn: &TxnContext,
        request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        let Invocation::Constant(data) = &self.binding else {
            return Err(Error::internal("deferred table function needs execution arguments"));
        };
        self.function.create_scan(data, request)
    }
}

/// Extensible replacement-scan hook mapping an unresolved table name (such as a file path,
/// URI, or custom namespace) into a registered [`TableFunction`] call.
pub trait ReplacementScan: Debug + Send + Sync {
    /// Canonical diagnostic name of this replacement-scan hook.
    fn name(&self) -> &str;

    /// Attempts to rewrite an unresolved single-part `table_name` into
    /// `(table_function_name, positional_arguments)`.
    fn resolve(&self, table_name: &str) -> Option<(String, Vec<Value>)>;
}

/// Lock-free immutable snapshot of a [`TableFunctionRegistry`], safe to share across binding and
/// planning without holding registry locks.
#[derive(Debug, Clone, Default)]
pub struct TableFunctionView {
    version: u64,
    entries: Arc<BTreeMap<String, Arc<dyn TableFunction>>>,
    ids: Arc<BTreeMap<String, (FunctionId, Option<usize>)>>,
    canonical: Arc<BTreeMap<FunctionId, String>>,
}

/// A SQL declaration can require binder or session services even when there is
/// no standalone implementation. The slot belongs to the declaring library.
#[derive(Debug, Clone)]
pub enum TableDispatch {
    Builtin(usize),
    Registered(FunctionId, Arc<dyn TableFunction>),
}

impl crate::system_table::TableFunctionMetadata for TableFunctionView {
    fn visit_extensions(&self, visit: &mut dyn FnMut(&str, &str)) {
        for (name, canonical) in self.extensions() {
            visit(name, canonical);
        }
    }
}

impl TableFunctionView {
    /// Resolve once against the statement snapshot. The common lowercase case
    /// borrows the spelling directly.
    #[must_use]
    pub fn resolve(&self, name: &str) -> Option<TableDispatch> {
        let lower;
        let key = if name.bytes().any(|c| c.is_ascii_uppercase()) {
            lower = name.to_ascii_lowercase();
            lower.as_str()
        } else {
            name
        };
        let &(id, builtin) = self.ids.get(key)?;
        Some(match builtin {
            Some(slot) => TableDispatch::Builtin(slot),
            None => TableDispatch::Registered(id, Arc::clone(self.entries.get(key)?)),
        })
    }

    /// Only extensions need extra rows alongside the builtin overload catalog.
    pub fn extensions(&self) -> impl Iterator<Item = (&str, &str)> {
        self.ids
            .iter()
            .filter(|(_, (_, slot))| slot.is_none())
            .map(|(name, (id, _))| (name.as_str(), self.canonical[id].as_str()))
    }

    /// Canonical names and aliases of one implementation share an identity.
    #[must_use]
    pub fn id(&self, name: &str) -> Option<FunctionId> {
        self.ids.get(&name.to_ascii_lowercase()).map(|&(id, _)| id)
    }

    /// Registered spellings paired with their canonical name, without invoking extension code.
    pub fn declarations(&self) -> impl Iterator<Item = (&str, &str)> {
        self.ids.iter().map(|(name, (id, _))| (name.as_str(), self.canonical[id].as_str()))
    }

    /// Monotonic registry version captured when this snapshot was taken.
    #[must_use]
    pub fn version(&self) -> u64 {
        self.version
    }

    /// Looks up a table function case-insensitively by canonical name or alias.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<Arc<dyn TableFunction>> {
        self.entries.get(&name.to_ascii_lowercase()).cloned()
    }

    /// Returns whether a table function or alias with `name` exists in this snapshot.
    #[must_use]
    pub fn contains(&self, name: &str) -> bool {
        self.ids.contains_key(&name.to_ascii_lowercase())
    }

    /// Returns all registered names (including aliases) in sorted order.
    #[must_use]
    pub fn names(&self) -> Vec<String> {
        self.ids.keys().cloned().collect()
    }

    /// Standalone implementations only. SQL-only declarations are listed by `names`.
    #[must_use]
    pub fn entries(&self) -> &BTreeMap<String, Arc<dyn TableFunction>> {
        &self.entries
    }

    /// Number of registered names (including aliases).
    #[must_use]
    pub fn len(&self) -> usize {
        self.ids.len()
    }

    /// Returns whether no table functions are registered in this snapshot.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.ids.is_empty()
    }
}

/// Capture extension-supplied names before acquiring any database locks.
#[derive(Debug)]
pub struct TableRegistration {
    canonical: String,
    names: BTreeSet<String>,
    function: Arc<dyn TableFunction>,
}

impl TableRegistration {
    /// # Errors
    /// Rejects empty, duplicate and reserved names including aliases.
    pub fn new(function: Arc<dyn TableFunction>) -> Result<Self> {
        let canonical = function.name().to_ascii_lowercase();
        let aliases = function.aliases();
        let names: BTreeSet<_> = std::iter::once(canonical.as_str())
            .chain(aliases.iter().copied())
            .map(str::to_ascii_lowercase)
            .collect();
        if names.len() != aliases.len() + 1
            || names.iter().any(|n| n.is_empty() || n.starts_with("__brew_registered_"))
        {
            return Err(Error::binder("empty, repeated or reserved table function name"));
        }
        Ok(Self { canonical, names, function })
    }

    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.names.iter().map(String::as_str)
    }
}

/// Thread-safe registry publishing all aliases in one immutable snapshot.
#[derive(Debug, Default)]
pub struct TableFunctionRegistry {
    state: RwLock<TableFunctionView>,
}

impl TableFunctionRegistry {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// # Errors
    /// Returns an error for invalid or conflicting names or exhausted identities.
    pub fn register(&self, function: Arc<dyn TableFunction>) -> Result<FunctionId> {
        self.install(TableRegistration::new(function)?)
    }

    /// # Errors
    /// Rejects the entire registration if any spelling conflicts.
    pub fn install(&self, registration: TableRegistration) -> Result<FunctionId> {
        let mut state = self.state.write().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(name) = registration.names().find(|name| state.ids.contains_key(*name)) {
            return Err(Error::binder(format!("table function registration conflict for {name}")));
        }
        let version = state
            .version
            .checked_add(1)
            .ok_or_else(|| Error::internal("table function registry version exhausted"))?;
        let id = FunctionId::allocate()?;
        Arc::make_mut(&mut state.canonical).insert(id, registration.canonical);
        for name in registration.names {
            Arc::make_mut(&mut state.ids).insert(name.clone(), (id, None));
            Arc::make_mut(&mut state.entries).insert(name, Arc::clone(&registration.function));
        }
        state.version = version;
        Ok(id)
    }

    /// Finish a private registry before publishing it. A standalone scanner
    /// registered earlier must agree with the SQL declaration on all spellings.
    ///
    /// # Errors
    /// Rejects duplicate declarations, mismatched aliases and exhausted IDs.
    pub fn declare_builtin(&mut self, slot: usize, name: &str, aliases: &[&str]) -> Result<()> {
        let state = self.state.get_mut().unwrap_or_else(std::sync::PoisonError::into_inner);
        let existing = state.ids.get(name).copied();
        let names = std::iter::once(name).chain(aliases.iter().copied());
        if existing.is_some_and(|(id, builtin)| {
            builtin.is_some()
                || state.canonical[&id] != name
                || state.ids.values().filter(|(other, _)| *other == id).count() != aliases.len() + 1
        }) || names.clone().any(|key| state.ids.get(key).copied() != existing)
        {
            return Err(Error::binder(format!("conflicting builtin table declaration for {name}")));
        }
        let id = match existing {
            Some((id, _)) => id,
            None => FunctionId::allocate()?,
        };
        let version = state
            .version
            .checked_add(1)
            .ok_or_else(|| Error::internal("table function registry version exhausted"))?;
        Arc::make_mut(&mut state.canonical).insert(id, name.to_owned());
        for key in names {
            Arc::make_mut(&mut state.ids).insert(key.to_owned(), (id, Some(slot)));
        }
        state.version = version;
        Ok(())
    }

    /// Looks up a table function case-insensitively by canonical name or alias.
    ///
    /// # Panics
    /// Panics if the registry lock is poisoned.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<Arc<dyn TableFunction>> {
        let guard = self.state.read().expect("table function registry lock poisoned");
        guard.entries.get(&name.to_ascii_lowercase()).cloned()
    }

    /// Returns whether a table function or alias with `name` is registered.
    ///
    /// # Panics
    /// Panics if the registry lock is poisoned.
    #[must_use]
    pub fn contains(&self, name: &str) -> bool {
        let guard = self.state.read().expect("table function registry lock poisoned");
        guard.contains(name)
    }

    /// Monotonic version incremented on each registration.
    ///
    /// # Panics
    /// Panics if the registry lock is poisoned.
    #[must_use]
    pub fn version(&self) -> u64 {
        self.state.read().expect("table function registry lock poisoned").version
    }

    /// Takes a cheap, lock-free immutable snapshot of all currently registered table functions.
    ///
    /// # Panics
    /// Panics if the registry lock is poisoned.
    #[must_use]
    pub fn snapshot(&self) -> TableFunctionView {
        let guard = self.state.read().expect("table function registry lock poisoned");
        guard.clone()
    }

    /// Lists all registered table function names (including aliases) in sorted order.
    ///
    /// # Panics
    /// Panics if the registry lock is poisoned.
    #[must_use]
    pub fn names(&self) -> Vec<String> {
        let guard = self.state.read().expect("table function registry lock poisoned");
        guard.names()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use brew_common::{LogicalType, Session};

    #[derive(Debug)]
    struct TestBindData {
        schema: Vec<Field>,
        tag: String,
    }

    impl TableFunctionBindData for TestBindData {
        fn schema(&self) -> &[Field] {
            &self.schema
        }
    }

    #[derive(Debug)]
    struct DummyTableFunction;

    #[test]
    fn bound_relation_is_read_only_and_unknown_statistics_stay_unknown() -> Result<()> {
        let data = DummyTableFunction.bind(&TableFunctionArgs::default())?;
        let table = TableFunctionStorage::new(Arc::new(DummyTableFunction), data);
        assert_eq!(table.schema()[0].name, "id");
        assert!(table.statistics().row_count().is_none());
        assert!(table.capabilities().projection_pushdown);
        assert!(!table.capabilities().filter_pushdown);
        let txn = TxnContext::read_only(crate::engine::TxnId(0), 0);
        assert!(table.create_writer(&txn).is_err());
        Ok(())
    }

    impl TableFunction for DummyTableFunction {
        fn name(&self) -> &str {
            "dummy_scan"
        }

        fn aliases(&self) -> &[&str] {
            &["dummy_alias", "DUMMY_ALT"]
        }

        fn description(&self) -> &str {
            "Synthetic table function for registry tests"
        }

        fn supports_projection_pushdown(&self) -> bool {
            true
        }

        fn bind(&self, _args: &TableFunctionArgs) -> Result<Arc<dyn TableFunctionBindData>> {
            Ok(Arc::new(TestBindData {
                schema: vec![Field::new("id", LogicalType::BigInt)],
                tag: "plain".into(),
            }))
        }

        fn bind_with_context(
            &self,
            _args: &TableFunctionArgs,
            context: TableFunctionBindContext<'_>,
        ) -> Result<Arc<dyn TableFunctionBindData>> {
            let host = context.host::<String>().cloned().unwrap_or_default();
            Ok(Arc::new(TestBindData {
                schema: vec![Field::new("id", LogicalType::BigInt)],
                tag: format!("{}:{host}", context.session.time_zone()),
            }))
        }

        fn create_scan(
            &self,
            _bind_data: &Arc<dyn TableFunctionBindData>,
            _request: &ScanRequest,
        ) -> Result<Arc<dyn TableScanner>> {
            unreachable!("unit test never creates scan")
        }
    }

    #[test]
    fn registry_registers_aliases_and_produces_immutable_snapshots() -> Result<()> {
        let registry = TableFunctionRegistry::new();
        assert_eq!(registry.version(), 0);
        let empty = registry.snapshot();
        assert!(empty.is_empty());

        let id = registry.register(Arc::new(DummyTableFunction))?;
        assert_eq!(registry.snapshot().id("DUMMY_ALT"), Some(id));
        assert!(registry.register(Arc::new(DummyTableFunction)).is_err());
        assert_eq!(registry.version(), 1);
        assert!(registry.contains("dummy_scan"));
        assert!(registry.contains("DUMMY_ALIAS"));
        assert!(registry.contains("dummy_alt"));
        assert!(empty.is_empty());

        let snap = registry.snapshot();
        assert_eq!(snap.version(), 1);
        assert_eq!(snap.len(), 3);
        let tf = snap.get("dummy_alt").expect("alias registered");
        assert_eq!(tf.name(), "dummy_scan");
        assert!(tf.supports_projection_pushdown());
        assert!(!tf.supports_filter_pushdown());

        let session = Session::default();
        let host = String::from("catalog-meta");
        let ctx = TableFunctionBindContext::new(&session).with_host(&host);
        let bound = tf.bind_with_context(&TableFunctionArgs::default(), ctx)?;
        let concrete = bound.downcast_ref::<TestBindData>().expect("bind data");
        assert!(concrete.tag.ends_with(":catalog-meta"));
        Ok(())
    }
}
