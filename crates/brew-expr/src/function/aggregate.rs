//! Local aggregate state and implementation contracts.

use super::{FunctionDescriptor, Signature};
use brew_common::{Result, Value};
use brew_vector::Vector;
use std::fmt::Debug;
use std::sync::Arc;

/// Final SQL types and the native call spelling (including ordering or state export).
/// The implementation package validates the spelling; no planner enters this contract.
pub trait AggregateFunctionFactory: Debug + Send + Sync {
    fn bind(
        &self,
        signature: &Signature,
        execution_name: &str,
    ) -> Result<Option<AggregateFunctionBinding>>;
}

#[derive(Debug)]
pub struct AggregateFunctionBinding {
    pub descriptor: FunctionDescriptor,
    pub implementation: Arc<dyn AggregateFunction>,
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
    /// Trusted builtin state/lowering identity. Native backends keep their inline states and
    /// batch loops; a contract without this capability needs a separate extension executor.
    fn builtin_lowering(&self) -> Option<&str> {
        None
    }
}
