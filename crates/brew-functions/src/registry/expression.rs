//! Immutable views and overload selection for expression functions.
use super::{AggregateFunctionFactory, ScalarFunctionFactory, WindowFunctionFactory};
use crate::table::{TableFunction, TableFunctionView, TableRegistration};
use brew_common::{Error, LogicalType, Result};
use brew_expr::function::FunctionId;
use brew_expr::function::{
    AggregateFunction, BoundFunction, FunctionDescriptor, FunctionImplementation, FunctionKind,
    Nullability, Registration, ScalarFunction, Signature, WindowFunction,
};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

fn normalized_name(name: &str) -> Cow<'_, str> {
    if name.bytes().any(|b| b.is_ascii_uppercase()) {
        Cow::Owned(name.to_ascii_lowercase())
    } else {
        Cow::Borrowed(name)
    }
}

/// Reusable immutable registry state, also usable for higher-layer factory contracts.
#[derive(Debug)]
struct State<T> {
    version: u64,
    names: BTreeMap<String, Vec<Arc<Registration<T>>>>,
}
/// A read-only view captured at one registry version.
#[derive(Debug)]
pub struct RegistryView<T>(Arc<State<T>>);
impl<T> Clone for RegistryView<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}
impl<T> PartialEq for RegistryView<T> {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
impl<T> Default for RegistryView<T> {
    fn default() -> Self {
        Registry::<T>::default().view()
    }
}
impl<T> RegistryView<T> {
    #[must_use]
    pub fn version(&self) -> u64 {
        self.0.version
    }
    #[must_use]
    pub fn contains(&self, name: &str) -> bool {
        self.0.names.contains_key(normalized_name(name).as_ref())
    }
    /// Resolve exact overloads first, then the lowest implicit cast cost. Ties are errors.
    pub fn resolve(
        &self,
        name: &str,
        args: &[LogicalType],
    ) -> Result<Option<Arc<Registration<T>>>> {
        let Some(entries) = self.0.names.get(normalized_name(name).as_ref()) else {
            return Ok(None);
        };
        let mut best = None;
        let mut score = i64::MAX;
        let mut ambiguous = false;
        for entry in entries {
            let wanted = &entry.descriptor().signature.arguments;
            if wanted.len() != args.len() {
                continue;
            }
            let cost = args.iter().zip(wanted).try_fold(0, |sum, (a, b)| {
                if a == b {
                    Some(sum)
                } else {
                    brew_common::implicit::cost(a, b).map(|n| sum + n.max(1))
                }
            });
            if let Some(cost) = cost {
                if cost < score {
                    best = Some(entry.clone());
                    score = cost;
                    ambiguous = false;
                } else if cost == score {
                    ambiguous = true;
                }
            }
        }
        if ambiguous {
            return Err(Error::binder(format!("ambiguous registered overload for {name}")));
        }
        Ok(best)
    }
}
/// Copy-on-write registration. Mutations publish one new version after all conflicts are checked.
#[derive(Debug)]
pub struct Registry<T> {
    view: RegistryView<T>,
}
impl<T> Default for Registry<T> {
    fn default() -> Self {
        Self { view: RegistryView(Arc::new(State { version: 0, names: BTreeMap::new() })) }
    }
}
impl<T> Registry<T> {
    #[must_use]
    pub fn view(&self) -> RegistryView<T> {
        self.view.clone()
    }
    /// Atomically register a canonical name, aliases and one overload. No replacement is implicit.
    pub fn register(
        &mut self,
        descriptor: FunctionDescriptor,
        implementation: T,
    ) -> Result<Arc<Registration<T>>> {
        let version = self
            .view
            .version()
            .checked_add(1)
            .ok_or_else(|| Error::internal("registry version exhausted"))?;
        self.register_version(descriptor, implementation, version)
    }
    fn register_version(
        &mut self,
        descriptor: FunctionDescriptor,
        implementation: T,
        version: u64,
    ) -> Result<Arc<Registration<T>>> {
        if !descriptor.parallel_safe || !descriptor.retry_safe || descriptor.side_effects {
            return Err(Error::binder(
                "this registry currently requires parallel-safe, retry-safe functions without side effects",
            ));
        }
        let names: BTreeSet<String> = std::iter::once(&descriptor.name)
            .chain(&descriptor.aliases)
            .map(|s| s.to_ascii_lowercase())
            .collect();
        if names.len() != descriptor.aliases.len() + 1
            || names.iter().any(|n| n.is_empty() || n.starts_with("__brew_registered_"))
        {
            return Err(Error::binder("empty, repeated or reserved function registration name"));
        }
        for name in &names {
            if self.view.0.names.get(name).is_some_and(|entries| {
                entries
                    .iter()
                    .any(|e| e.descriptor().signature.arguments == descriptor.signature.arguments)
            }) {
                return Err(Error::binder(format!("function registration conflict for {name}")));
            }
        }

        let entry = Arc::new(Registration::new(version, descriptor, implementation)?);
        let mut state = State { version, names: self.view.0.names.clone() };
        for name in names {
            state.names.entry(name).or_default().push(entry.clone());
        }
        self.view = RegistryView(Arc::new(state));
        Ok(entry)
    }
}
/// Engine-owned function registry and binder-visible read-only view.
#[derive(Debug, Default)]
pub struct FunctionRegistry {
    tables: TableFunctionView,
    exact: Registry<FunctionImplementation>,
    factories: Arc<BTreeMap<String, Arc<ScalarFactory>>>,
    aggregates: Arc<BTreeMap<String, Arc<AggregateFactory>>>,
    windows: Arc<BTreeMap<String, Arc<WindowFactory>>>,
    version: u64,
}
/// Every execution family shares versioning and typed specialization caching.
#[derive(Debug)]
struct Factory<F: ?Sized, K = ()> {
    version: u64,
    implementation: Arc<F>,
    bound: std::sync::Mutex<Vec<(K, BoundFunction)>>,
}
type ScalarFactory = Factory<dyn ScalarFunctionFactory>;
type AggregateFactory = Factory<dyn AggregateFunctionFactory, super::AggregateOptions>;
type WindowFactory = Factory<dyn WindowFunctionFactory>;
/// Snapshot of exact overloads and final-signature factories. Binding is never a row operation.
#[derive(Debug, Clone, Default)]
pub struct FunctionView {
    tables: TableFunctionView,
    exact: RegistryView<FunctionImplementation>,
    factories: Arc<BTreeMap<String, Arc<ScalarFactory>>>,
    aggregates: Arc<BTreeMap<String, Arc<AggregateFactory>>>,
    windows: Arc<BTreeMap<String, Arc<WindowFactory>>>,
    version: u64,
}
impl PartialEq for FunctionView {
    fn eq(&self, other: &Self) -> bool {
        self.version == other.version
            && self.tables == other.tables
            && self.exact == other.exact
            && Arc::ptr_eq(&self.factories, &other.factories)
            && Arc::ptr_eq(&self.aggregates, &other.aggregates)
            && Arc::ptr_eq(&self.windows, &other.windows)
    }
}
impl FunctionView {
    /// Table declarations and formats from this same statement snapshot.
    #[must_use]
    pub fn tables(&self) -> &TableFunctionView {
        &self.tables
    }

    /// Table builtins for standalone binding without any expression extensions.
    #[must_use]
    pub fn standalone() -> Self {
        Self { tables: crate::builtin_table_function_view(), ..Self::default() }
    }

    /// Fallible family assembly shared by standalone binder views. The cached view owns no session.
    pub fn builtin(
        slot: &std::sync::OnceLock<Self>,
        register: fn(&mut FunctionRegistry) -> Result<()>,
    ) -> Result<Self> {
        if let Some(view) = slot.get() {
            return Ok(view.clone());
        }
        let mut registry = FunctionRegistry::default();
        register(&mut registry)?;
        let view = registry.view();
        let _ = slot.set(view.clone());
        Ok(slot.get().cloned().unwrap_or(view))
    }

    #[must_use]
    pub fn version(&self) -> u64 {
        self.version
    }
    #[must_use]
    pub fn contains(&self, name: &str) -> bool {
        self.exact.contains(name)
            || self.factories.contains_key(normalized_name(name).as_ref())
            || self.aggregates.contains_key(normalized_name(name).as_ref())
            || self.windows.contains_key(normalized_name(name).as_ref())
    }
    /// A concrete registered overload name, before builtin SQL/context binding rules run.
    #[must_use]
    pub fn contains_exact(&self, name: &str) -> bool {
        self.exact.contains(name)
    }

    /// Resolve extension overloads or family-owned builtin shapes, retaining one typed lease.
    pub fn resolve(&self, name: &str, arguments: &[LogicalType]) -> Result<Option<BoundFunction>> {
        self.resolve_with(name, super::FunctionBindArgs::types(arguments))
    }
    /// Resolve using known values and expression nullability before choosing a final signature.
    pub fn resolve_with(
        &self,
        name: &str,
        arguments: super::FunctionBindArgs<'_>,
    ) -> Result<Option<BoundFunction>> {
        arguments.validate()?;
        if let Some(bound) = self.resolve_exact(name, arguments.types)? {
            return Ok(Some(bound));
        }
        let Some(factory) = self.factories.get(normalized_name(name).as_ref()) else {
            return Ok(None);
        };
        let Some(resolved) = factory.implementation.resolve_field(arguments)? else {
            return Ok(None);
        };
        let Some(bound) = self.bind_scalar(name, &resolved.signature)? else { return Ok(None) };
        if resolved.nullability == Nullability::Unknown
            || bound.descriptor().return_nullability == resolved.nullability
        {
            return Ok(Some(bound));
        }
        let mut cache =
            factory.bound.lock().map_err(|_| Error::internal("function factory cache poisoned"))?;
        if let Some((_, bound)) = cache.iter().find(|(_, bound)| {
            bound.descriptor().signature == resolved.signature
                && bound.descriptor().return_nullability == resolved.nullability
        }) {
            return Ok(Some(bound.clone()));
        }
        let mut descriptor = bound.descriptor().clone();
        descriptor.return_nullability = resolved.nullability;
        let bound = Arc::new(Registration::new(
            bound.version(),
            descriptor,
            bound.implementation().clone(),
        )?);
        cache.push(((), bound.clone()));
        Ok(Some(bound))
    }

    /// Exact extension overloads, before a builtin binder applies dialect/literal rules.
    pub fn resolve_exact(
        &self,
        name: &str,
        arguments: &[LogicalType],
    ) -> Result<Option<BoundFunction>> {
        self.exact.resolve(name, arguments)
    }
    /// Select a call-scoped implementation. Resource captures never enter the type-only cache.
    /// The caller and backends must honor the returned volatility, effects and admission contract.
    pub fn bind_scoped_scalar(
        &self,
        name: &str,
        signature: &Signature,
        context: super::ScalarBindContext<'_>,
    ) -> Result<Option<BoundFunction>> {
        let Some(factory) = self.factories.get(normalized_name(name).as_ref()) else {
            return Ok(None);
        };
        let Some(binding) = factory.implementation.bind_scoped(signature, context)? else {
            return self.bind_scalar(name, signature);
        };
        if binding.descriptor.signature != *signature
            || binding.descriptor.kind != FunctionKind::Scalar
        {
            return Err(Error::internal("scoped factory returned an incorrect signature or kind"));
        }
        if binding.descriptor.side_effects
            && (binding.implementation.supports_compiled_vcall()
                || binding.implementation.builtin_lowering().is_some())
        {
            return Err(Error::binder(
                "effectful scoped functions require admission before execution",
            ));
        }
        Ok(Some(Arc::new(Registration::new(
            factory.version,
            binding.descriptor,
            FunctionImplementation::Scalar(binding.implementation),
        )?)))
    }

    /// Bind final aggregate types once. Typed state options are part of the cache key.
    pub fn bind_aggregate(
        &self,
        name: &str,
        signature: &Signature,
        options: &super::AggregateOptions,
    ) -> Result<Option<BoundFunction>> {
        let Some(factory) = self.aggregates.get(normalized_name(name).as_ref()) else {
            return Ok(None);
        };
        options.validate(signature)?;
        let mut cache = factory
            .bound
            .lock()
            .map_err(|_| Error::internal("aggregate factory cache poisoned"))?;
        if let Some((_, bound)) =
            cache.iter().find(|(n, b)| n == options && b.descriptor().signature == *signature)
        {
            return Ok(Some(bound.clone()));
        }
        let Some(binding) = factory.implementation.bind(signature, options)? else {
            return Ok(None);
        };
        if binding.descriptor.kind != FunctionKind::Aggregate
            || binding.descriptor.signature != *signature
        {
            return Err(Error::internal(
                "aggregate factory returned an incorrect signature or kind",
            ));
        }
        if !binding.descriptor.parallel_safe
            || !binding.descriptor.retry_safe
            || binding.descriptor.side_effects
        {
            return Err(Error::binder(
                "aggregate execution requires parallel-safe, retry-safe functions without side effects",
            ));
        }
        let bound = Arc::new(Registration::new(
            factory.version,
            binding.descriptor,
            FunctionImplementation::Aggregate(binding.implementation),
        )?);
        cache.push((options.clone(), bound.clone()));
        Ok(Some(bound))
    }
    /// Specialize a dedicated window once, after all signature-dependent binder adjustments.
    pub fn bind_window(&self, name: &str, signature: &Signature) -> Result<Option<BoundFunction>> {
        let Some(factory) = self.windows.get(normalized_name(name).as_ref()) else {
            return Ok(None);
        };
        let mut cache =
            factory.bound.lock().map_err(|_| Error::internal("function factory cache poisoned"))?;
        if let Some((_, bound)) =
            cache.iter().find(|(_, bound)| &bound.descriptor().signature == signature)
        {
            return Ok(Some(bound.clone()));
        }
        let Some(binding) = factory.implementation.bind(signature)? else { return Ok(None) };
        if !binding.descriptor.parallel_safe
            || !binding.descriptor.retry_safe
            || binding.descriptor.side_effects
        {
            return Err(Error::binder(
                "this registry currently requires parallel-safe, retry-safe functions without side effects",
            ));
        }
        if binding.descriptor.signature != *signature
            || binding.descriptor.kind != FunctionKind::Window
        {
            return Err(Error::internal(
                "factory returned an incorrect signature or execution kind",
            ));
        }
        let bound = Arc::new(Registration::new(
            factory.version,
            binding.descriptor,
            FunctionImplementation::Window(binding.implementation),
        )?);
        cache.push(((), bound.clone()));
        Ok(Some(bound))
    }
    /// Specialize a registered factory once, after all signature-dependent binder adjustments.
    pub fn bind_scalar(&self, name: &str, signature: &Signature) -> Result<Option<BoundFunction>> {
        let Some(factory) = self.factories.get(normalized_name(name).as_ref()) else {
            return Ok(None);
        };
        let mut cache =
            factory.bound.lock().map_err(|_| Error::internal("function factory cache poisoned"))?;
        if let Some((_, bound)) =
            cache.iter().find(|(_, bound)| &bound.descriptor().signature == signature)
        {
            return Ok(Some(bound.clone()));
        }
        let Some(binding) = factory.implementation.bind(signature)? else { return Ok(None) };
        if !binding.descriptor.parallel_safe
            || !binding.descriptor.retry_safe
            || binding.descriptor.side_effects
        {
            return Err(Error::binder(
                "this registry currently requires parallel-safe, retry-safe functions without side effects",
            ));
        }
        if binding.descriptor.signature != *signature
            || binding.descriptor.kind != FunctionKind::Scalar
        {
            return Err(Error::internal(
                "factory returned an incorrect signature or execution kind",
            ));
        }
        let bound = Arc::new(Registration::new(
            factory.version,
            binding.descriptor,
            FunctionImplementation::Scalar(binding.implementation),
        )?);
        cache.push(((), bound.clone()));
        Ok(Some(bound))
    }
}
impl From<RegistryView<FunctionImplementation>> for FunctionView {
    fn from(exact: RegistryView<FunctionImplementation>) -> Self {
        let version = exact.version();
        Self {
            tables: TableFunctionView::default(),
            exact,
            factories: Arc::default(),
            aggregates: Arc::default(),
            windows: Arc::default(),
            version,
        }
    }
}
impl FunctionRegistry {
    /// Assemble all function families privately before publishing an instance.
    pub fn builtins(register_external: fn(&mut Self) -> Result<()>) -> Result<Self> {
        let mut functions = Self::default();
        super::register_expressions(&mut functions)?;
        crate::register_builtin_table_functions(&mut functions)?;
        register_external(&mut functions)?;
        functions.declare_tables()?;
        Ok(functions)
    }

    /// Keep the caller's registered readers for a private mirror loader.
    pub fn with_table_snapshot(tables: TableFunctionView) -> Result<Self> {
        let mut functions = Self { tables, ..Self::default() };
        super::register_expressions(&mut functions)?;
        Ok(functions)
    }

    pub(crate) fn declare_tables(&mut self) -> Result<()> {
        crate::table::declare_tables(&mut self.tables)
    }

    /// Capture any implementation-supplied names before publishing them.
    pub fn register_table_definition(
        &mut self,
        function: Arc<dyn TableFunction>,
    ) -> Result<FunctionId> {
        self.register_table(TableRegistration::new(function)?)
    }

    /// Publish aliases and format keys under the same plan-cache version as expression calls.
    pub fn register_table(&mut self, registration: TableRegistration) -> Result<FunctionId> {
        let version = self
            .version
            .checked_add(1)
            .ok_or_else(|| Error::internal("registry version exhausted"))?;
        let id = self.tables.install(registration)?;
        self.version = version;
        Ok(id)
    }

    fn advance(&mut self) -> Result<()> {
        self.version = self
            .version
            .checked_add(1)
            .ok_or_else(|| Error::internal("registry version exhausted"))?;
        Ok(())
    }
    fn factory_names(&self, names: &[&str]) -> Result<BTreeSet<String>> {
        let normalized: BTreeSet<_> = names.iter().map(|name| name.to_ascii_lowercase()).collect();
        if normalized.len() != names.len()
            || normalized.is_empty()
            || normalized.iter().any(|name| {
                name.is_empty()
                    || name.starts_with("__brew_registered_")
                    || self.view().contains(name)
            })
        {
            return Err(Error::binder(
                "empty, repeated, reserved or conflicting function factory name",
            ));
        }
        Ok(normalized)
    }
    fn check_factory_conflicts(&self, descriptor: &FunctionDescriptor) -> Result<()> {
        if std::iter::once(&descriptor.name).chain(&descriptor.aliases).any(|name| {
            self.factories.contains_key(normalized_name(name).as_ref())
                || self.aggregates.contains_key(normalized_name(name).as_ref())
                || self.windows.contains_key(normalized_name(name).as_ref())
        }) {
            return Err(Error::binder("function registration conflicts with a builtin family"));
        }
        Ok(())
    }
    pub fn register_scalar_definition(
        &mut self,
        name: &str,
        aliases: &[(&str, &str)],
        implementation: Arc<dyn ScalarFunctionFactory>,
    ) -> Result<()> {
        self.register_scalar_factory(
            &super::function_names(name, aliases).collect::<Vec<_>>(),
            implementation,
        )
    }
    pub fn register_aggregate_definition(
        &mut self,
        name: &str,
        aliases: &[(&str, &str)],
        implementation: Arc<dyn AggregateFunctionFactory>,
    ) -> Result<()> {
        self.register_aggregate_factory(
            &super::function_names(name, aliases).collect::<Vec<_>>(),
            implementation,
        )
    }
    pub fn register_window_definition(
        &mut self,
        name: &str,
        aliases: &[(&str, &str)],
        implementation: Arc<dyn WindowFunctionFactory>,
    ) -> Result<()> {
        self.register_window_factory(
            &super::function_names(name, aliases).collect::<Vec<_>>(),
            implementation,
        )
    }
    /// Atomically register canonical spelling and aliases for one dedicated window factory.
    pub fn register_window_factory(
        &mut self,
        names: &[&str],
        implementation: Arc<dyn WindowFunctionFactory>,
    ) -> Result<()> {
        let normalized = self.factory_names(names)?;
        self.advance()?;
        let factory = Arc::new(Factory {
            version: self.version,
            implementation,
            bound: std::sync::Mutex::new(Vec::new()),
        });
        for name in normalized {
            Arc::make_mut(&mut self.windows).insert(name, factory.clone());
        }
        Ok(())
    }

    /// Atomically register canonical spelling and aliases for one final-signature factory.
    pub fn register_scalar_factory(
        &mut self,
        names: &[&str],
        implementation: Arc<dyn ScalarFunctionFactory>,
    ) -> Result<()> {
        let normalized = self.factory_names(names)?;
        self.advance()?;
        let factory = Arc::new(Factory {
            version: self.version,
            implementation,
            bound: std::sync::Mutex::new(Vec::new()),
        });
        for name in normalized {
            Arc::make_mut(&mut self.factories).insert(name, factory.clone());
        }
        Ok(())
    }

    /// Register a family-owned final-signature aggregate factory and its SQL aliases atomically.
    pub fn register_aggregate_factory(
        &mut self,
        names: &[&str],
        implementation: Arc<dyn AggregateFunctionFactory>,
    ) -> Result<()> {
        let normalized = self.factory_names(names)?;
        self.advance()?;
        let factory = Arc::new(Factory {
            version: self.version,
            implementation,
            bound: std::sync::Mutex::new(Vec::new()),
        });
        for name in normalized {
            Arc::make_mut(&mut self.aggregates).insert(name, factory.clone());
        }
        Ok(())
    }
    #[must_use]
    pub fn view(&self) -> FunctionView {
        FunctionView {
            tables: self.tables.clone(),
            exact: self.exact.view(),
            factories: self.factories.clone(),
            aggregates: self.aggregates.clone(),
            windows: self.windows.clone(),
            version: self.version,
        }
    }
    /// Register an exact local aggregate contract. Extension executor admission is separate.
    pub fn register_aggregate(
        &mut self,
        descriptor: FunctionDescriptor,
        function: Arc<dyn AggregateFunction>,
    ) -> Result<BoundFunction> {
        if descriptor.kind != FunctionKind::Aggregate {
            return Err(Error::binder("aggregate registration has an incorrect descriptor kind"));
        }
        self.check_factory_conflicts(&descriptor)?;
        let version = self
            .version
            .checked_add(1)
            .ok_or_else(|| Error::internal("registry version exhausted"))?;
        let answer = self.exact.register_version(
            descriptor,
            FunctionImplementation::Aggregate(function),
            version,
        )?;
        self.version = version;
        Ok(answer)
    }
    /// Register an exact dedicated window contract. Extension executor admission is separate.
    pub fn register_window(
        &mut self,
        descriptor: FunctionDescriptor,
        function: Arc<dyn WindowFunction>,
    ) -> Result<BoundFunction> {
        if descriptor.kind != FunctionKind::Window {
            return Err(Error::binder("window registration has an incorrect descriptor kind"));
        }
        self.check_factory_conflicts(&descriptor)?;
        let version = self
            .version
            .checked_add(1)
            .ok_or_else(|| Error::internal("registry version exhausted"))?;
        let answer = self.exact.register_version(
            descriptor,
            FunctionImplementation::Window(function),
            version,
        )?;
        self.version = version;
        Ok(answer)
    }
    /// Register a scalar object together with its semantic contract.
    pub fn register_scalar(
        &mut self,
        descriptor: FunctionDescriptor,
        function: Arc<dyn ScalarFunction>,
    ) -> Result<BoundFunction> {
        if descriptor.kind != FunctionKind::Scalar {
            return Err(Error::binder("scalar registration has a non-scalar descriptor"));
        }
        self.check_factory_conflicts(&descriptor)?;
        let version = self
            .version
            .checked_add(1)
            .ok_or_else(|| Error::internal("registry version exhausted"))?;
        let answer = self.exact.register_version(
            descriptor,
            FunctionImplementation::Scalar(function),
            version,
        )?;
        self.version = version;
        Ok(answer)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn generic_registry_alias_conflicts_are_atomic_and_views_keep_implementations() {
        let mut registry = Registry::default();
        let mut descriptor =
            FunctionDescriptor::scalar("one", vec![LogicalType::Integer], LogicalType::Integer);
        descriptor.aliases = vec!["alias".into()];
        let original = registry.register(descriptor.clone(), 42_u32).unwrap();
        let before = registry.view();
        descriptor.name = "other".into();
        assert!(registry.register(descriptor, 7).is_err());
        assert!(!registry.view().contains("other"));
        assert_eq!(registry.view().version(), before.version());
        drop(registry);
        let selected = before.resolve("ALIAS", &[LogicalType::Integer]).unwrap().unwrap();
        assert_eq!(selected.id(), original.id());
        assert_eq!(*selected.implementation(), 42);
        let mut other = Registry::default();
        let another = other
            .register(
                FunctionDescriptor::scalar("one", vec![LogicalType::Integer], LogicalType::Integer),
                42,
            )
            .unwrap();
        assert_ne!(selected.id(), another.id());
    }
    #[test]
    fn equal_cost_overloads_and_duplicate_aliases_are_refused() {
        let mut registry = Registry::default();
        for ty in [LogicalType::TinyInt, LogicalType::SmallInt] {
            registry
                .register(FunctionDescriptor::scalar("ambiguous", vec![ty.clone()], ty), ())
                .unwrap();
        }
        assert!(registry.view().resolve("ambiguous", &[LogicalType::Null]).is_err());
        let mut descriptor = FunctionDescriptor::scalar("duplicate", vec![], LogicalType::Integer);
        descriptor.aliases = vec!["DUPLICATE".into()];
        assert!(registry.register(descriptor, ()).is_err());
    }
}
