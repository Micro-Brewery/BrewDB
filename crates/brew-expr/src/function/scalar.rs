//! The batch execution contract for scalar implementations.

use super::{ScalarFunctionArgs, ScalarPrepareArgs};
use brew_common::{LogicalType, Result};
use brew_vector::Vector;
use std::fmt::Debug;
use std::sync::Arc;

/// Error context is rendered only when a numeric operation needs it.
pub type Written<'a> = Option<&'a dyn Fn() -> String>;

/// A scalar implementation is called once per batch, including constant batches.
pub trait ScalarFunction: Debug + Send + Sync {
    fn evaluate(&self, arguments: ScalarFunctionArgs<'_>) -> Result<Vector>;
    /// Whether this prepared implementation can run on later batches before
    /// earlier ones succeed. The call must be deterministic, free of side
    /// effects, safe to repeat on prefixes and safe to discard. Errors are
    /// still possible and must be ordered.
    fn supports_read_ahead(&self, _inputs: &[&LogicalType], _returns: &LogicalType) -> bool {
        false
    }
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
