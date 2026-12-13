//! Table function declarations and immutable snapshots.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, RwLock};

use brew_common::{Error, Result};
use brew_expr::function::FunctionId;

use super::TableFunction;

fn normalized(key: &str) -> Cow<'_, str> {
    if key.bytes().any(|c| c.is_ascii_uppercase()) {
        Cow::Owned(key.to_ascii_lowercase())
    } else {
        Cow::Borrowed(key)
    }
}

/// Lock-free immutable snapshot of a [`TableFunctionRegistry`], safe to share across binding and
/// planning without holding registry locks.
#[derive(Debug, Clone, Default)]
pub struct TableFunctionView {
    version: u64,
    entries: Arc<BTreeMap<String, Arc<dyn TableFunction>>>,
    ids: Arc<BTreeMap<String, (FunctionId, Option<usize>)>>,
    canonical: Arc<BTreeMap<FunctionId, String>>,
    formats: Arc<BTreeMap<String, FunctionId>>,
}

/// A SQL declaration can require binder or session services even when there is
/// no standalone implementation. The slot belongs to the declaring library.
#[derive(Debug, Clone)]
pub enum TableDispatch {
    Builtin(usize),
    Registered(FunctionId, Arc<dyn TableFunction>),
}

impl brew_storage::system_table::TableFunctionMetadata for TableFunctionView {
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
        let key = normalized(name);
        let key = key.as_ref();
        let &(id, builtin) = self.ids.get(key)?;
        Some(match builtin {
            Some(slot) => TableDispatch::Builtin(slot),
            None => TableDispatch::Registered(id, Arc::clone(self.entries.get(key)?)),
        })
    }

    /// Resolve a registered implementation by SQL spelling, including a builtin
    /// that also has a declaration slot.
    #[must_use]
    pub fn by_name(&self, name: &str) -> Option<(FunctionId, Arc<dyn TableFunction>)> {
        let key = normalized(name);
        Some((self.ids.get(key.as_ref())?.0, Arc::clone(self.entries.get(key.as_ref())?)))
    }

    /// Resolve the default implementation for a format in this statement's snapshot.
    #[must_use]
    pub fn resolve_format(&self, format: &str) -> Option<(FunctionId, Arc<dyn TableFunction>)> {
        let id = *self.formats.get(normalized(format).as_ref())?;
        Some((id, Arc::clone(&self.entries[&self.canonical[&id]])))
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
        self.ids.get(normalized(name).as_ref()).map(|&(id, _)| id)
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
        self.entries.get(normalized(name).as_ref()).cloned()
    }

    /// Returns whether a table function or alias with `name` exists in this snapshot.
    #[must_use]
    pub fn contains(&self, name: &str) -> bool {
        self.ids.contains_key(normalized(name).as_ref())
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

/// Capture extension-supplied names and format keys before acquiring any database locks.
#[derive(Debug)]
pub struct TableRegistration {
    canonical: String,
    names: BTreeSet<String>,
    formats: BTreeSet<String>,
    function: Arc<dyn TableFunction>,
}

impl TableRegistration {
    /// # Errors
    /// Rejects invalid names, aliases and format keys.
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
        let keys = function.format_keys();
        let formats: BTreeSet<_> = keys.iter().copied().map(str::to_ascii_lowercase).collect();
        if formats.len() != keys.len() || formats.iter().any(|key| key.trim().is_empty()) {
            return Err(Error::binder("empty or repeated table function format"));
        }
        Ok(Self { canonical, names, formats, function })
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
    pub(crate) fn from_snapshot(snapshot: TableFunctionView) -> Self {
        Self { state: RwLock::new(snapshot) }
    }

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
        if let Some(key) = registration.formats.iter().find(|key| state.formats.contains_key(*key))
        {
            return Err(Error::binder(format!("table function format conflict for {key}")));
        }
        let version = state
            .version
            .checked_add(1)
            .ok_or_else(|| Error::internal("table function registry version exhausted"))?;
        let id = FunctionId::allocate()?;
        Arc::make_mut(&mut state.canonical).insert(id, registration.canonical);
        for key in registration.formats {
            Arc::make_mut(&mut state.formats).insert(key, id);
        }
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
        guard.entries.get(normalized(name).as_ref()).cloned()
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
    use brew_common::{Field, LogicalType, Session};
    use brew_storage::engine::{TableStorage, TxnContext};
    use brew_storage::table_scanner::{ScanRequest, TableScanner};

    use crate::table_function::{
        TableFunctionArgs, TableFunctionBindContext, TableFunctionBindData, TableFunctionStorage,
    };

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
        let txn = TxnContext::read_only(brew_storage::engine::TxnId(0), 0);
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

        fn create_scanner(
            &self,
            _bind_data: &Arc<dyn TableFunctionBindData>,
            _request: &ScanRequest,
        ) -> Result<Arc<dyn TableScanner>> {
            unreachable!("unit test never creates scan")
        }
    }

    #[test]
    fn system_table_metadata_preserves_the_binding_snapshot() -> Result<()> {
        use brew_storage::system_table::TableFunctionMetadata;

        fn spellings(view: &dyn TableFunctionMetadata) -> Vec<(String, String)> {
            let mut rows = Vec::new();
            view.visit_extensions(&mut |name, canonical| {
                rows.push((name.to_owned(), canonical.to_owned()));
            });
            rows
        }

        let mut registry = TableFunctionRegistry::new();
        registry.declare_builtin(0, "builtin", &["alias"])?;
        let bound = registry.snapshot();
        std::thread::scope(|scope| {
            scope.spawn(|| registry.register(Arc::new(DummyTableFunction))).join().unwrap()
        })?;
        assert!(spellings(&bound).is_empty());
        assert_eq!(
            spellings(&registry.snapshot()),
            ["dummy_alias", "dummy_alt", "dummy_scan"]
                .map(|name| (name.to_owned(), "dummy_scan".to_owned()))
        );
        Ok(())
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
