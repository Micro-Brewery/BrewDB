//! Extensible table function contracts (aligned with DuckDB's `TableFunction`).
//!
//! External file readers (`read_parquet`, `read_csv`), table generators (`generate_series`),
//! and system metadata views (`duckdb_tables`, `pg_catalog.*`) implement [`TableFunction`] so
//! planning and execution treat them uniformly.

use std::any::Any;
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::sync::{Arc, RwLock};

use brew_common::{Field, Result, Value};

use crate::datasource::{DataSource, ScanRequest, TableStatistics};

/// Evaluated positional and named arguments supplied to [`TableFunction::bind`].
#[derive(Debug, Clone, Default)]
pub struct TableFunctionArgs {
    /// Positional argument values.
    pub positional: Vec<Value>,
    /// Named keyword argument values (`name => value`).
    pub named: BTreeMap<String, Value>,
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

    /// Builds a [`DataSource`] for executing the bound table function with optional pushdowns.
    ///
    /// # Errors
    /// Returns an error if scan initialization fails.
    fn create_scan(
        &self,
        bind_data: &Arc<dyn TableFunctionBindData>,
        request: &ScanRequest,
    ) -> Result<Arc<dyn DataSource>>;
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
}

impl TableFunctionView {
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
        self.entries.contains_key(&name.to_ascii_lowercase())
    }

    /// Returns all registered names (including aliases) in sorted order.
    #[must_use]
    pub fn names(&self) -> Vec<String> {
        self.entries.keys().cloned().collect()
    }

    /// Direct read-only map of lowercase names and aliases to table functions.
    #[must_use]
    pub fn entries(&self) -> &BTreeMap<String, Arc<dyn TableFunction>> {
        &self.entries
    }

    /// Number of registered names (including aliases).
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns whether no table functions are registered in this snapshot.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

#[derive(Debug, Default)]
struct RegistryState {
    version: u64,
    entries: Arc<BTreeMap<String, Arc<dyn TableFunction>>>,
}

/// Thread-safe registry mapping lowercase names and aliases to [`TableFunction`] implementations.
#[derive(Debug, Default)]
pub struct TableFunctionRegistry {
    state: RwLock<RegistryState>,
}

impl TableFunctionRegistry {
    /// Creates an empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a table function under its lowercase canonical name and all declared aliases.
    ///
    /// # Panics
    /// Panics if the registry lock is poisoned.
    pub fn register(&self, function: Arc<dyn TableFunction>) {
        let mut guard = self.state.write().expect("table function registry lock poisoned");
        let entries = Arc::make_mut(&mut guard.entries);
        entries.insert(function.name().to_ascii_lowercase(), Arc::clone(&function));
        for alias in function.aliases() {
            entries.insert(alias.to_ascii_lowercase(), Arc::clone(&function));
        }
        guard.version += 1;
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
        guard.entries.contains_key(&name.to_ascii_lowercase())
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
        TableFunctionView { version: guard.version, entries: Arc::clone(&guard.entries) }
    }

    /// Lists all registered table function names (including aliases) in sorted order.
    ///
    /// # Panics
    /// Panics if the registry lock is poisoned.
    #[must_use]
    pub fn names(&self) -> Vec<String> {
        let guard = self.state.read().expect("table function registry lock poisoned");
        guard.entries.keys().cloned().collect()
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
        ) -> Result<Arc<dyn DataSource>> {
            unreachable!("unit test never creates scan")
        }
    }

    #[test]
    fn registry_registers_aliases_and_produces_immutable_snapshots() -> Result<()> {
        let registry = TableFunctionRegistry::new();
        assert_eq!(registry.version(), 0);
        let empty = registry.snapshot();
        assert!(empty.is_empty());

        registry.register(Arc::new(DummyTableFunction));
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
