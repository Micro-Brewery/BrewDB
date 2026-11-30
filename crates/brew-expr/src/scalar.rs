//! The batch execution contract for scalar implementations.

use brew_common::Result;
use brew_vector::Vector;
use std::fmt::Debug;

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
