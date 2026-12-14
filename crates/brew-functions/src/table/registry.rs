//! Table definitions use the same immutable registry index as expression overloads.
use super::{TableDeclaration, TableFunction};
use crate::registry::{RegistryView, overload::spellings};
use brew_common::{Error, Result};
use brew_expr::function::{FunctionId, Registration};
use std::collections::BTreeSet;
use std::sync::Arc;

#[derive(Debug)]
pub struct TableDescriptor {
    canonical: String,
    is_macro: bool,
    declaration: Option<TableDeclaration>,
}
impl TableDescriptor {
    pub fn is_macro(&self) -> bool {
        self.is_macro
    }
    pub fn declaration(&self) -> Option<TableDeclaration> {
        self.declaration
    }
    pub fn name(&self) -> &str {
        &self.canonical
    }
}

pub type TableFunctionView = RegistryView<Arc<dyn TableFunction>, TableDescriptor>;
pub type RegisteredTable = Arc<Registration<Arc<dyn TableFunction>, TableDescriptor>>;

impl brew_storage::system_table::TableFunctionMetadata for TableFunctionView {
    fn visit_signatures(&self, visit: &mut dyn FnMut(&'static str, Vec<String>, Vec<String>)) {
        for (name, registration) in self.spellings() {
            let Some(sql) = registration.descriptor().declaration() else { continue };
            if !sql.pragma_only && name == sql.name {
                sql.visit_signatures(visit);
            }
        }
    }
    fn visit_extensions(&self, visit: &mut dyn FnMut(&str, &str)) {
        for (name, canonical) in self.extensions() {
            visit(name, canonical);
        }
    }
}
impl TableFunctionView {
    pub fn resolve(&self, name: &str) -> Option<RegisteredTable> {
        self.overloads(name).first().cloned()
    }
    pub fn by_name(&self, name: &str) -> Option<(FunctionId, Arc<dyn TableFunction>)> {
        let r = self.resolve(name)?;
        Some((r.id(), r.implementation().clone()))
    }
    pub fn format(&self, format: &str) -> Option<RegisteredTable> {
        self.key(format).cloned()
    }
    pub fn resolve_format(&self, format: &str) -> Option<(FunctionId, Arc<dyn TableFunction>)> {
        let r = self.key(format)?;
        Some((r.id(), r.implementation().clone()))
    }
    pub fn extensions(&self) -> impl Iterator<Item = (&str, &str)> {
        self.spellings()
            .filter(|(_, r)| r.descriptor().declaration.is_none() && !r.descriptor().is_macro)
            .map(|(name, r)| (name, r.descriptor().name()))
    }
    pub fn declarations(&self) -> impl Iterator<Item = (&str, &str)> {
        self.spellings().map(|(name, r)| (name, r.descriptor().name()))
    }
    pub fn id(&self, name: &str) -> Option<FunctionId> {
        Some(self.resolve(name)?.id())
    }
    pub fn get(&self, name: &str) -> Option<Arc<dyn TableFunction>> {
        Some(self.resolve(name)?.implementation().clone())
    }
    pub fn names(&self) -> Vec<String> {
        self.spellings().map(|(name, _)| name.to_owned()).collect()
    }
    pub fn len(&self) -> usize {
        self.spellings().count()
    }
    pub fn is_empty(&self) -> bool {
        self.spellings().next().is_none()
    }
    pub(crate) fn install(
        &mut self,
        registration: TableRegistration,
        version: u64,
    ) -> Result<FunctionId> {
        if let Some(name) = registration.names().find(|name| self.contains(name)) {
            return Err(Error::binder(format!("table function registration conflict for {name}")));
        }
        let entry =
            Arc::new(Registration::new(version, registration.descriptor, registration.function)?);
        let id = entry.id();
        self.publish(registration.names, registration.formats, entry)?;
        Ok(id)
    }
}
/// Capture extension-supplied names and format keys before acquiring any database locks.
#[derive(Debug)]
pub struct TableRegistration {
    descriptor: TableDescriptor,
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
        let names = spellings(&canonical, aliases.iter().copied())?;
        let declaration = function.declaration();
        if let Some(sql) = declaration
            && (canonical != sql.name || aliases != sql.aliases)
        {
            return Err(Error::binder(format!("inconsistent SQL declaration for {canonical}")));
        }
        let keys = function.format_keys();
        let formats: BTreeSet<_> = keys.iter().copied().map(str::to_ascii_lowercase).collect();
        if formats.len() != keys.len() || formats.iter().any(|key| key.trim().is_empty()) {
            return Err(Error::binder("empty or repeated table function format"));
        }
        Ok(Self {
            descriptor: TableDescriptor { canonical, declaration, is_macro: function.is_macro() },
            names,
            formats,
            function,
        })
    }

    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.names.iter().map(String::as_str)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::FunctionRegistry;
    use brew_common::{Field, LogicalType, Session};
    use brew_storage::engine::{TableStorage, TxnContext};
    use brew_storage::table_scanner::{ScanRequest, TableScanner};

    use crate::table::{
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

        let mut registry = FunctionRegistry::builtins(|_| Ok(()))?;
        let bound = registry.view().tables().clone();
        std::thread::scope(|scope| {
            scope
                .spawn(|| registry.register_table_definition(Arc::new(DummyTableFunction)))
                .join()
                .unwrap()
        })?;
        assert!(spellings(&bound).is_empty());
        assert_eq!(
            spellings(registry.view().tables()),
            ["dummy_alias", "dummy_alt", "dummy_scan"]
                .map(|name| (name.to_owned(), "dummy_scan".to_owned()))
        );
        Ok(())
    }

    #[test]
    fn registry_registers_aliases_and_produces_immutable_snapshots() -> Result<()> {
        let mut registry = FunctionRegistry::default();
        assert_eq!(registry.view().version(), 0);
        let empty = registry.view().tables().clone();
        assert!(empty.is_empty());

        let id = registry.register_table_definition(Arc::new(DummyTableFunction))?;
        assert_eq!(registry.view().tables().clone().id("DUMMY_ALT"), Some(id));
        assert!(registry.register_table_definition(Arc::new(DummyTableFunction)).is_err());
        assert_eq!(registry.view().version(), 1);
        assert!(registry.view().tables().contains("dummy_scan"));
        assert!(registry.view().tables().contains("DUMMY_ALIAS"));
        assert!(registry.view().tables().contains("dummy_alt"));
        assert!(empty.is_empty());

        let snap = registry.view().tables().clone();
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
