//! Local aggregate state and implementation contracts.

use brew_common::{Result, Value};
use brew_vector::Vector;
use std::fmt::Debug;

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
    /// Trusted builtin state/lowering identity. Native backends keep their inline states and
    /// batch loops; a contract without this capability needs a separate extension executor.
    fn builtin_lowering(&self) -> Option<&str> {
        None
    }
}
