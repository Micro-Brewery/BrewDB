//! Reusable physical operators and their per-execution preparation contract.

use crate::{
    ExecutionCapabilities, OperatorContext, OperatorStates, PrepareContext, Properties, Schema,
};
use brew_common::{Error, Result};
use brew_expr::ExprRef;
use brew_logical_planner::NodeRef;
use std::any::Any;
use std::fmt::Debug;
use std::sync::Arc;

/// Pipeline-topology classification of a physical plan node, independent of backend runtime.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PhysicalRole {
    /// Leaf scan or table/values generator that starts a pipeline.
    Source,
    /// Streaming unary operator (`Filter`, `Project`, `Limit`, `LimitTies`).
    Streaming,
    /// Unary pipeline breaker (`Sort`, `TopN`, `Distinct`, `LimitPercent`, `Aggregate`, `Window`).
    Breaker,
    /// Multi-input operator (`Join`, `CrossProduct`, `SetOp`, `MaterializedCte`).
    MultiInput,
}

/// Common contract for every physical operator, including locally defined extensions.
///
/// Inputs are indices into the containing plan, always preceding their consumer. Expressions
/// remain in the original owner's pools. Replacements must rebind their operator-scoped slots.
pub trait PhysicalOperator: Any + Debug + Send + Sync {
    /// Pipeline-topology classification of this operator.
    fn role(&self) -> PhysicalRole {
        match self.inputs().len() {
            0 => PhysicalRole::Source,
            1 => PhysicalRole::Streaming,
            _ => PhysicalRole::MultiInput,
        }
    }
    /// Optional detail string printed on this operator's `EXPLAIN` line.
    fn explain_detail(&self) -> Option<String> {
        None
    }
    /// Declare an executable role before the builder opens any source resources.
    ///
    /// # Errors
    /// An operator without an implementation is rejected before execution preparation.
    fn execution_capabilities(&self) -> Result<ExecutionCapabilities> {
        Err(Error::not_implemented(format!("physical operator {} is not executable", self.name())))
    }
    /// Create fresh state for one execution of this same operator.
    ///
    /// # Errors
    /// Returns preparation errors, or rejects an unsupported execution role.
    fn create_state<'a>(
        self: Arc<Self>,
        _context: &PrepareContext<'_>,
    ) -> Result<OperatorStates<'a>> {
        Err(Error::not_implemented(format!("physical operator {} is not executable", self.name())))
    }
    /// Logical predicate evaluated inside this operator, if any, for fused metrics.
    fn fused_predicate(&self) -> Option<NodeRef> {
        None
    }
    /// Optional source label used by diagnostics.
    fn source_name(&self) -> Option<&str> {
        None
    }
    /// Diagnostic name of this operator.
    fn name(&self) -> &str;
    /// Child node indices, in semantic input order.
    fn inputs(&self) -> &[usize];
    /// Actual output layout, including logical identities used by downstream binding.
    fn schema(&self) -> &Schema;
    /// Properties supported by the node's current proofs.
    fn properties(&self) -> Properties;
    /// Expression roots evaluated by this node; fused marker nodes do not own the evaluation.
    fn expressions(&self) -> &[ExprRef];
    /// Check this node against its source expressions and already validated predecessors.
    ///
    /// # Errors
    /// If input layouts, expressions, properties or selected placement disagree.
    fn validate(&self, context: &OperatorContext<'_>) -> Result<()>;
    /// Replace inputs and recompute dependent layouts, bindings and properties.
    ///
    /// # Errors
    /// If arity, input identity or expression scope cannot be satisfied.
    fn with_new_inputs(
        &self,
        inputs: &[usize],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>>;
    /// Replace owned expression roots and rebind them; invalidate proofs affected by the change.
    ///
    /// # Errors
    /// If arity, types or expression scope cannot be satisfied.
    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>>;
}

impl dyn PhysicalOperator {
    /// Inspect a concrete node at a typed backend preparation boundary.
    #[must_use]
    pub fn downcast_ref<T: PhysicalOperator>(&self) -> Option<&T> {
        (self as &dyn Any).downcast_ref::<T>()
    }
}

/// One node's source identity and shared physical description.
#[derive(Debug, Clone)]
pub struct Operator {
    /// Original logical identity, retained for diagnostics and execution metrics.
    pub logical: NodeRef,
    /// Open physical node implementation.
    pub node: Arc<dyn PhysicalOperator>,
}

impl Operator {
    /// The output layout provided by this node.
    #[must_use]
    pub fn output(&self) -> &Schema {
        self.node.schema()
    }
}
