//! Function identities, registration leases and immutable registry views.

use super::{
    AggregateFunction, AggregateFunctionFactory, FunctionDescriptor, FunctionKind, NullBehavior,
    ScalarFunction, ScalarFunctionFactory, Signature, WindowFunction, WindowFunctionFactory,
    Written,
};
use brew_common::{Error, LogicalType, Result, Value};
use brew_vector::Vector;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

fn normalized_name(name: &str) -> Cow<'_, str> {
    if name.bytes().any(|b| b.is_ascii_uppercase()) {
        Cow::Owned(name.to_ascii_lowercase())
    } else {
        Cow::Borrowed(name)
    }
}

/// Process-unique implementation identity, independent of SQL spelling and registry version.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FunctionId(u64);
/// Distinct execution contracts share registration semantics, not an execution entry point.
#[derive(Debug, Clone)]
pub enum FunctionImplementation {
    Scalar(Arc<dyn ScalarFunction>),
    Aggregate(Arc<dyn AggregateFunction>),
    Window(Arc<dyn WindowFunction>),
}
/// Selected identity and implementation lease. Independent of later registry changes.
#[derive(Debug)]
pub struct Registration<T> {
    id: FunctionId,
    version: u64,
    descriptor: FunctionDescriptor,
    implementation: T,
}
impl<T> Registration<T> {
    #[must_use]
    pub fn id(&self) -> FunctionId {
        self.id
    }
    #[must_use]
    pub fn version(&self) -> u64 {
        self.version
    }
    #[must_use]
    pub fn descriptor(&self) -> &FunctionDescriptor {
        &self.descriptor
    }
    #[must_use]
    pub fn implementation(&self) -> &T {
        &self.implementation
    }
}
impl<T> PartialEq for Registration<T> {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}
impl<T> Eq for Registration<T> {}
/// A registration retained by a plan and its prepared executors.
pub type BoundFunction = Arc<Registration<FunctionImplementation>>;
impl Registration<FunctionImplementation> {
    /// The selected scalar implementation, or an error if used in the wrong execution family.
    pub fn scalar(&self) -> Result<&dyn ScalarFunction> {
        match &self.implementation {
            FunctionImplementation::Scalar(f) => Ok(f.as_ref()),
            _ => Err(Error::internal("non-scalar registration used as a scalar")),
        }
    }
    /// The selected aggregate contract, retained independently of registry changes.
    pub fn aggregate(&self) -> Result<&dyn AggregateFunction> {
        match &self.implementation {
            FunctionImplementation::Aggregate(f) => Ok(f.as_ref()),
            _ => Err(Error::internal("non-aggregate registration used as an aggregate")),
        }
    }
    /// The selected dedicated window contract.
    pub fn window(&self) -> Result<&dyn WindowFunction> {
        match &self.implementation {
            FunctionImplementation::Window(f) => Ok(f.as_ref()),
            _ => Err(Error::internal("non-window registration used as a window")),
        }
    }
    pub fn return_field(&self) -> super::ReturnField<'_> {
        super::ReturnField {
            logical_type: &self.descriptor.signature.returns,
            nullability: self.descriptor.return_nullability,
        }
    }
    /// Reference frame entry point, retaining the selected result field and explicit row domain.
    pub fn evaluate_window_frame(
        &self,
        arguments: &[&Vector],
        context: &super::WindowContext<'_>,
    ) -> Result<Value> {
        self.window()?.evaluate_frame(super::WindowFunctionArgs {
            arguments,
            rows: context.position.length,
            return_field: self.return_field(),
            context,
        })
    }
    pub fn evaluate_window_partition(
        &self,
        arguments: &[&Vector],
        order: &Vector,
    ) -> Result<Option<Vector>> {
        self.window()?.evaluate_partition(super::WindowPartitionArgs {
            arguments,
            rows: order.len(),
            return_field: self.return_field(),
            order,
        })
    }
    /// Retain identity and semantic metadata while preparing query-local implementation state.
    pub fn prepared(self: &Arc<Self>, literals: &[Option<Value>]) -> Result<BoundFunction> {
        if literals.len() != self.descriptor.signature.arguments.len() {
            return Err(Error::internal("preparation literals do not match the bound signature"));
        }
        let Some(implementation) = self.scalar()?.prepare(super::ScalarPrepareArgs {
            signature: &self.descriptor.signature,
            literals,
            return_field: self.return_field(),
        }) else {
            return Ok(self.clone());
        };
        if implementation.supports_compiled_vcall() != self.scalar()?.supports_compiled_vcall()
            || implementation.builtin_lowering() != self.scalar()?.builtin_lowering()
        {
            return Err(Error::internal("preparation changed the execution admission contract"));
        }
        Ok(Arc::new(Self {
            id: self.id,
            version: self.version,
            descriptor: self.descriptor.clone(),
            implementation: FunctionImplementation::Scalar(implementation),
        }))
    }
    /// Execute and check the public batch result boundary before either backend consumes it.
    pub fn evaluate(&self, args: &[&Vector], rows: usize) -> Result<Vector> {
        self.evaluate_written(args, rows, None)
    }
    /// Preserve lazy expression diagnostics without adding planner types to the function API.
    pub fn evaluate_written(
        &self,
        args: &[&Vector],
        rows: usize,
        written: Written<'_>,
    ) -> Result<Vector> {
        if args.len() != self.descriptor.signature.arguments.len()
            || args
                .iter()
                .zip(&self.descriptor.signature.arguments)
                .any(|(a, t)| a.logical_type() != t || a.len() != rows)
        {
            return Err(Error::internal(
                "registered function argument shape does not match its signature",
            ));
        }
        if self.descriptor.null_behavior == NullBehavior::Strict
            && !self.scalar()?.handles_strict_nulls()
            && !args.iter().all(|a| a.never_null())
        {
            let live: Vec<u32> = (0..rows)
                .filter(|&row| args.iter().all(|a| !a.is_null_at(row)))
                .map(|row| {
                    u32::try_from(row).map_err(|_| Error::internal("function batch too large"))
                })
                .collect::<Result<_>>()?;
            if live.len() != rows {
                if live.is_empty() {
                    return Ok(Vector::constant(
                        self.descriptor.signature.returns.clone(),
                        Value::Null,
                        rows,
                    ));
                }
                let vectors = args.iter().map(|a| a.gather(&live)).collect::<Result<Vec<_>>>()?;
                let refs: Vec<_> = vectors.iter().collect();
                let answer = self.evaluate_written(&refs, live.len(), written)?;
                let mut restore = vec![brew_vector::NO_ROW; rows];
                for (at, row) in live.into_iter().enumerate() {
                    restore[row as usize] = u32::try_from(at)
                        .map_err(|_| Error::internal("function batch too large"))?;
                }
                return answer.gather(&restore);
            }
        }
        let answer = self.scalar()?.evaluate(super::ScalarFunctionArgs {
            arguments: args,
            rows,
            written,
            return_field: self.return_field(),
        })?;
        if answer.len() != rows || answer.logical_type() != &self.descriptor.signature.returns {
            return Err(Error::internal(
                "registered function returned an incorrect batch shape or type",
            ));
        }
        Ok(answer)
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
            let wanted = &entry.descriptor.signature.arguments;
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
                    .any(|e| e.descriptor.signature.arguments == descriptor.signature.arguments)
            }) {
                return Err(Error::binder(format!("function registration conflict for {name}")));
            }
        }

        let id = next_id()?;
        let entry = Arc::new(Registration { id, version, descriptor, implementation });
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
    exact: RegistryView<FunctionImplementation>,
    factories: Arc<BTreeMap<String, Arc<ScalarFactory>>>,
    aggregates: Arc<BTreeMap<String, Arc<AggregateFactory>>>,
    windows: Arc<BTreeMap<String, Arc<WindowFactory>>>,
    version: u64,
}
impl PartialEq for FunctionView {
    fn eq(&self, other: &Self) -> bool {
        self.version == other.version
            && self.exact == other.exact
            && Arc::ptr_eq(&self.factories, &other.factories)
            && Arc::ptr_eq(&self.aggregates, &other.aggregates)
            && Arc::ptr_eq(&self.windows, &other.windows)
    }
}
impl FunctionView {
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
        if resolved.nullability == super::Nullability::Unknown
            || bound.descriptor.return_nullability == resolved.nullability
        {
            return Ok(Some(bound));
        }
        let mut cache =
            factory.bound.lock().map_err(|_| Error::internal("function factory cache poisoned"))?;
        if let Some((_, bound)) = cache.iter().find(|(_, bound)| {
            bound.descriptor.signature == resolved.signature
                && bound.descriptor.return_nullability == resolved.nullability
        }) {
            return Ok(Some(bound.clone()));
        }
        let mut descriptor = bound.descriptor.clone();
        descriptor.return_nullability = resolved.nullability;
        let bound = Arc::new(Registration {
            id: next_id()?,
            version: bound.version,
            descriptor,
            implementation: bound.implementation.clone(),
        });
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
        Ok(Some(Arc::new(Registration {
            id: next_id()?,
            version: factory.version,
            descriptor: binding.descriptor,
            implementation: FunctionImplementation::Scalar(binding.implementation),
        })))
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
            cache.iter().find(|(n, b)| n == options && b.descriptor.signature == *signature)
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
        let bound = Arc::new(Registration {
            id: next_id()?,
            version: factory.version,
            descriptor: binding.descriptor,
            implementation: FunctionImplementation::Aggregate(binding.implementation),
        });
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
            cache.iter().find(|(_, bound)| &bound.descriptor.signature == signature)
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
        let bound = Arc::new(Registration {
            id: next_id()?,
            version: factory.version,
            descriptor: binding.descriptor,
            implementation: FunctionImplementation::Window(binding.implementation),
        });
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
            cache.iter().find(|(_, bound)| &bound.descriptor.signature == signature)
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
        let bound = Arc::new(Registration {
            id: next_id()?,
            version: factory.version,
            descriptor: binding.descriptor,
            implementation: FunctionImplementation::Scalar(binding.implementation),
        });
        cache.push(((), bound.clone()));
        Ok(Some(bound))
    }
}
impl From<RegistryView<FunctionImplementation>> for FunctionView {
    fn from(exact: RegistryView<FunctionImplementation>) -> Self {
        let version = exact.version();
        Self {
            exact,
            factories: Arc::default(),
            aggregates: Arc::default(),
            windows: Arc::default(),
            version,
        }
    }
}
fn next_id() -> Result<FunctionId> {
    static NEXT_ID: AtomicU64 = AtomicU64::new(1);
    NEXT_ID
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
        .map(FunctionId)
        .map_err(|_| Error::internal("function identities exhausted"))
}
impl FunctionRegistry {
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
impl FunctionId {
    /// Arena-local execution key. This is an identity token, never an SQL name lookup.
    #[must_use]
    pub fn execution_key(self) -> String {
        format!("__brew_registered_{}", self.0)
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
