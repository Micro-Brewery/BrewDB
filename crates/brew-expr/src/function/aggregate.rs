//! Local aggregate state and implementation contracts.

use super::{FunctionDescriptor, Signature};
use brew_common::{Result, StateKey, Value};
use brew_vector::Vector;
use std::fmt::Debug;
use std::sync::Arc;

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
            return Err(brew_common::Error::internal(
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
