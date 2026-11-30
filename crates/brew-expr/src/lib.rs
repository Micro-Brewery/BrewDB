//! Function semantics and instance-independent, versioned registration facilities.
#![forbid(unsafe_code)]
use brew_common::{Error, LogicalType, Result, Value};
use brew_vector::Vector;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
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
/// Whether equal arguments determine a function's result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Volatility {
    Immutable,
    Stable,
    Volatile,
}
/// How a function handles null operands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NullBehavior {
    Strict,
    CalledOnNull,
}
/// When a constant call may raise its error.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorBehavior {
    Foldable,
    ExecutionOnly,
}
/// One exact overload and its fixed return type. Casts are resolved once by the binder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Signature {
    pub arguments: Vec<LogicalType>,
    pub returns: LogicalType,
}
/// The execution family of a registered function.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FunctionKind {
    Scalar,
    Aggregate,
    Window,
}
/// A versioned semantic contract owned by its implementation package.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FunctionDescriptor {
    pub name: String,
    pub aliases: Vec<String>,
    pub signature: Signature,
    pub kind: FunctionKind,
    pub implementation_version: u64,
    pub volatility: Volatility,
    pub side_effects: bool,
    pub null_behavior: NullBehavior,
    pub errors: ErrorBehavior,
    pub parallel_safe: bool,
    pub retry_safe: bool,
}
impl FunctionDescriptor {
    /// An immutable scalar overload; callers explicitly opt in to other properties.
    #[must_use]
    pub fn scalar(
        name: impl Into<String>,
        arguments: Vec<LogicalType>,
        returns: LogicalType,
    ) -> Self {
        Self {
            name: name.into(),
            aliases: Vec::new(),
            signature: Signature { arguments, returns },
            kind: FunctionKind::Scalar,
            implementation_version: 1,
            volatility: Volatility::Immutable,
            side_effects: false,
            null_behavior: NullBehavior::CalledOnNull,
            errors: ErrorBehavior::Foldable,
            parallel_safe: true,
            retry_safe: true,
        }
    }
    /// Whether constant evaluation is permitted by the semantic contract.
    #[must_use]
    pub fn folds(&self) -> bool {
        self.volatility == Volatility::Immutable
            && !self.side_effects
            && self.errors == ErrorBehavior::Foldable
    }
}
/// A scalar implementation is called once per batch, including constant batches.
pub trait ScalarFunction: Debug + Send + Sync {
    fn evaluate(&self, arguments: &[&Vector], rows: usize) -> Result<Vector>;
    /// Implementations with native validity loops may enforce Strict themselves. The default
    /// filters null rows before calling the batch callback. Claiming this is a promise to skip
    /// masked inputs and produce nulls without evaluating their underlying values.
    fn handles_strict_nulls(&self) -> bool {
        false
    }
    /// Opt in to the compiler's existing single-row vcall ABI. Batch-only implementations are
    /// refused before execution and routed to the vector backend, never replayed after effects.
    fn supports_compiled_vcall(&self) -> bool {
        false
    }
    /// A compiler-owned builtin lowering tag; extensions use the batch/vcall contract instead.
    fn builtin_lowering(&self) -> Option<&'static str> {
        None
    }
}
/// Local aggregate state. Merge is explicit; an average cannot merge finalized averages.
pub trait AggregateState: Debug + Send {
    fn update(&mut self, arguments: &[&Vector], rows: usize) -> Result<()>;
    fn merge(&mut self, other: &dyn AggregateState) -> Result<()>;
    fn finalize(&self) -> Result<Value>;
    fn as_any(&self) -> &dyn std::any::Any;
}
/// Aggregate implementation and its state factory. No distributed executor is implied.
pub trait AggregateFunction: Debug + Send + Sync {
    fn create_state(&self) -> Box<dyn AggregateState>;
    fn state_type(&self) -> &'static str;
    fn mergeable(&self) -> bool;
}
/// Dedicated window implementation over a caller-selected local frame.
pub trait WindowFunction: Debug + Send + Sync {
    fn evaluate_frame(&self, arguments: &[&Vector], start: usize, end: usize) -> Result<Value>;
}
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
    /// Execute and check the public batch result boundary before either backend consumes it.
    pub fn evaluate(&self, args: &[&Vector], rows: usize) -> Result<Vector> {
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
                let answer = self.evaluate(&refs, live.len())?;
                let mut restore = vec![brew_vector::NO_ROW; rows];
                for (at, row) in live.into_iter().enumerate() {
                    restore[row as usize] = u32::try_from(at)
                        .map_err(|_| Error::internal("function batch too large"))?;
                }
                return answer.gather(&restore);
            }
        }
        let answer = self.scalar()?.evaluate(args, rows)?;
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
        static NEXT_ID: AtomicU64 = AtomicU64::new(1);
        let version = self
            .view
            .version()
            .checked_add(1)
            .ok_or_else(|| Error::internal("registry version exhausted"))?;
        let id = FunctionId(
            NEXT_ID
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
                .map_err(|_| Error::internal("function identities exhausted"))?,
        );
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
pub struct FunctionRegistry(Registry<FunctionImplementation>);
pub type FunctionView = RegistryView<FunctionImplementation>;
impl FunctionRegistry {
    #[must_use]
    pub fn view(&self) -> FunctionView {
        self.0.view()
    }
    /// Register a local aggregate contract. Executable aggregate migration is owned by R09.
    pub fn register_aggregate(
        &mut self,
        descriptor: FunctionDescriptor,
        function: Arc<dyn AggregateFunction>,
    ) -> Result<BoundFunction> {
        if descriptor.kind != FunctionKind::Aggregate {
            return Err(Error::binder("aggregate registration has an incorrect descriptor kind"));
        }
        self.0.register(descriptor, FunctionImplementation::Aggregate(function))
    }
    /// Register a dedicated window contract. Executable window migration is owned by R10.
    pub fn register_window(
        &mut self,
        descriptor: FunctionDescriptor,
        function: Arc<dyn WindowFunction>,
    ) -> Result<BoundFunction> {
        if descriptor.kind != FunctionKind::Window {
            return Err(Error::binder("window registration has an incorrect descriptor kind"));
        }
        self.0.register(descriptor, FunctionImplementation::Window(function))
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
        self.0.register(descriptor, FunctionImplementation::Scalar(function))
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
