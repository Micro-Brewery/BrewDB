//! Bind overloads to batch, aggregate and window implementations.
use brew_common::{Error, LogicalType, Result, StateKey, Value};
use brew_expr::function::{
    AggregateFunction, FunctionDescriptor, Nullability, ScalarFunction, Signature, WindowFunction,
};
use std::fmt::Debug;
use std::sync::Arc;

/// Types and optional facts available before overload selection. Empty fact slices mean unknown.
/// Known literals are values, including SQL NULL; None means no known literal.
#[derive(Debug, Clone, Copy)]
pub struct FunctionBindArgs<'a> {
    pub types: &'a [LogicalType],
    pub literals: &'a [Option<Value>],
    pub nullability: &'a [Nullability],
}
impl<'a> FunctionBindArgs<'a> {
    pub const fn types(types: &'a [LogicalType]) -> Self {
        Self { types, literals: &[], nullability: &[] }
    }
    pub fn validate(&self) -> Result<()> {
        if (!self.literals.is_empty() && self.literals.len() != self.types.len())
            || (!self.nullability.is_empty() && self.nullability.len() != self.types.len())
        {
            return Err(Error::internal("function argument facts do not match argument types"));
        }
        Ok(())
    }
    pub fn literal(&self, at: usize) -> Option<&Value> {
        self.literals.get(at).and_then(Option::as_ref)
    }
    pub fn nullable(&self, at: usize) -> Nullability {
        if let Some(value) = self.literal(at) {
            return if value.is_null() { Nullability::Nullable } else { Nullability::Never };
        }
        self.nullability.get(at).copied().unwrap_or_default()
    }
}
/// A chosen signature and the inferred result fact. Literal-aware factories may refine either.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedSignature {
    pub signature: Signature,
    pub nullability: Nullability,
}
/// Explicit services selected by the binder for a call. No catalog or plan is retained.
#[derive(Debug, Clone, Copy)]
pub struct ScalarBindContext<'a> {
    pub session: &'a brew_common::Session,
    pub sequence: Option<&'a Arc<brew_common::sequence::Counter>>,
}

/// A factory consumes the final signature after casts and literal-dependent return typing.
/// Resolving SQL overloads stays with the implementation package; this contract has no planner.
pub trait ScalarFunctionFactory: Debug + Send + Sync {
    /// Resolve family-owned overload rules. None leaves selection to an external catalog.
    fn resolve(&self, _arguments: &[LogicalType]) -> Result<Option<Signature>> {
        Ok(None)
    }
    /// Rich return-field inference. Family implementations can inspect literal and null facts.
    fn resolve_field(&self, arguments: FunctionBindArgs<'_>) -> Result<Option<ResolvedSignature>> {
        arguments.validate()?;
        self.resolve(arguments.types).map(|signature| {
            signature
                .map(|signature| ResolvedSignature { signature, nullability: Nullability::Unknown })
        })
    }
    /// Select the final signature, or return None for an overload owned by another family.
    fn bind(&self, signature: &Signature) -> Result<Option<ScalarFunctionBinding>>;
    /// Bind call/session resources without putting them in the signature cache or SQL arguments.
    fn bind_scoped(
        &self,
        _signature: &Signature,
        _context: ScalarBindContext<'_>,
    ) -> Result<Option<ScalarFunctionBinding>> {
        Ok(None)
    }
}

/// Semantic contract and batch implementation selected together by a factory.
#[derive(Debug)]
pub struct ScalarFunctionBinding {
    pub descriptor: FunctionDescriptor,
    pub implementation: Arc<dyn ScalarFunction>,
}

/// Aggregate state preparation options. DISTINCT and FILTER are applied by the operator before
/// update; ordering and state export determine the accumulator itself and are part of its lease.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AggregateOptions {
    /// Value arguments, excluding additional ordering columns.
    pub arguments: usize,
    pub order: Vec<StateKey>,
    pub export_state: bool,
}
impl AggregateOptions {
    pub const fn plain(arguments: usize) -> Self {
        Self { arguments, order: Vec::new(), export_state: false }
    }
    pub fn validate(&self, signature: &Signature) -> Result<()> {
        if self.arguments > signature.arguments.len()
            || (self.order.is_empty() && self.arguments != signature.arguments.len())
            || self.order.iter().any(|key| key.column >= signature.arguments.len())
        {
            return Err(Error::internal(
                "aggregate options reference a missing argument",
            ));
        }
        Ok(())
    }
}
/// Final SQL types plus options consumed once during state preparation, never parsed per batch.
pub trait AggregateFunctionFactory: Debug + Send + Sync {
    fn bind(
        &self,
        signature: &Signature,
        options: &AggregateOptions,
    ) -> Result<Option<AggregateFunctionBinding>>;
}

#[derive(Debug)]
pub struct AggregateFunctionBinding {
    pub descriptor: FunctionDescriptor,
    pub implementation: Arc<dyn AggregateFunction>,
}

pub trait WindowFunctionFactory: Debug + Send + Sync {
    fn bind(&self, signature: &Signature) -> Result<Option<WindowFunctionBinding>>;
}
#[derive(Debug)]
pub struct WindowFunctionBinding {
    pub descriptor: FunctionDescriptor,
    pub implementation: Arc<dyn WindowFunction>,
}
