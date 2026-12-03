//! Common physical node contract; runtime instances belong to the consuming backend.

use crate::{OperatorContext, Properties, Schema};
use brew_common::Result;
use brew_expr::ExprRef;
use brew_plan::NodeRef;
use std::any::Any;
use std::fmt::Debug;
use std::sync::Arc;

/// An immutable physical node shared between plan versions, never an execution-state owner.
pub type PhysicalNode = Arc<dyn PhysicalOperator>;

/// Common contract for every physical operator, including locally defined extensions.
///
/// Inputs are indices into the containing plan, always preceding their consumer. Expressions
/// remain in the original owner's pools. Replacements must rebind their operator-scoped slots.
pub trait PhysicalOperator: Any + Debug + Send + Sync {
    /// Diagnostic name; backend registration uses type identity rather than this string.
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
    ) -> Result<PhysicalNode>;
    /// Replace owned expression roots and rebind them; invalidate proofs affected by the change.
    ///
    /// # Errors
    /// If arity, types or expression scope cannot be satisfied.
    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        context: &OperatorContext<'_>,
    ) -> Result<PhysicalNode>;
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
    pub node: PhysicalNode,
}

impl Operator {
    /// The output layout provided by this node.
    #[must_use]
    pub fn output(&self) -> &Schema {
        self.node.schema()
    }
}
