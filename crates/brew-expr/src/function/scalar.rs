//! The batch execution contract for scalar implementations.

use super::{
    FunctionBindArgs, FunctionDescriptor, ResolvedSignature, ScalarFunctionArgs, ScalarPrepareArgs,
    Signature,
};
use brew_common::Result;
use brew_vector::Vector;
use std::fmt::Debug;
use std::sync::Arc;

/// Error context is rendered only when a numeric operation needs it.
pub type Written<'a> = Option<&'a dyn Fn() -> String>;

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
    fn resolve(&self, _arguments: &[brew_common::LogicalType]) -> Result<Option<Signature>> {
        Ok(None)
    }
    /// Rich return-field inference. Family implementations can inspect literal and null facts.
    fn resolve_field(&self, arguments: FunctionBindArgs<'_>) -> Result<Option<ResolvedSignature>> {
        arguments.validate()?;
        self.resolve(arguments.types).map(|signature| {
            signature.map(|signature| ResolvedSignature {
                signature,
                nullability: super::Nullability::Unknown,
            })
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

/// A scalar implementation is called once per batch, including constant batches.
pub trait ScalarFunction: Debug + Send + Sync {
    fn evaluate(&self, arguments: ScalarFunctionArgs<'_>) -> Result<Vector>;
    /// Prepare literal-dependent state without evaluating unreachable expressions.
    fn prepare(&self, _arguments: ScalarPrepareArgs<'_>) -> Option<Arc<dyn ScalarFunction>> {
        None
    }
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
    fn builtin_lowering(&self) -> Option<&str> {
        None
    }
}
