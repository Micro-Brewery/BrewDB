//! One physical operator's validation and replacement scope.

use crate::{InputBindings, Operator};
use brew_common::{Error, LogicalType, Result};
use brew_expr::{BoundSchema, ExprRef};
use brew_logical_planner::NodeRef;

/// Object-safe expression binding over the original bound expression owner.
pub trait ExpressionBinder {
    /// The existing bound expression's type.
    fn expr_type(&self, expr: ExprRef) -> &LogicalType;
    /// Resolve expression roots against a particular input layout.
    ///
    /// # Errors
    /// If a reference has the wrong scope or type.
    fn bind(&self, roots: &[ExprRef], input: &BoundSchema) -> Result<InputBindings>;
    /// Resolve grouping keys and the scalar inputs of aggregate calls in one scope.
    ///
    /// # Errors
    /// If a call is not an aggregate, its filter is not Boolean or an input cannot bind.
    fn bind_aggregate(
        &self,
        groups: &[ExprRef],
        calls: &[ExprRef],
        input: &BoundSchema,
    ) -> Result<InputBindings> {
        if !calls.is_empty() {
            return Err(Error::not_implemented("this binder cannot inspect aggregate calls"));
        }
        self.bind(groups, input)
    }
    /// Check recorded input slots against their current layout.
    ///
    /// # Errors
    /// If expressions no longer resolve to the recorded slots.
    fn validate(
        &self,
        roots: &[ExprRef],
        input: &BoundSchema,
        bindings: &InputBindings,
    ) -> Result<()>;
}

/// A node's validation scope, limited to already constructed predecessors.
pub struct OperatorContext<'a> {
    /// Original logical identity for diagnostics.
    pub logical: NodeRef,
    /// Binding service backed by the original expression owner.
    pub expressions: &'a dyn ExpressionBinder,
    predecessors: &'a [Operator],
}

impl<'a> OperatorContext<'a> {
    /// Give a node access to the predecessors established by the plan's topology check.
    #[must_use]
    pub fn new(
        logical: NodeRef,
        expressions: &'a dyn ExpressionBinder,
        predecessors: &'a [Operator],
    ) -> Self {
        Self { logical, expressions, predecessors }
    }

    /// Resolve a preceding physical input.
    ///
    /// # Errors
    /// If the input is absent or points forwards.
    pub fn input(&self, id: usize) -> Result<&Operator> {
        self.predecessors
            .get(id)
            .ok_or_else(|| Error::internal("physical input is absent or points forwards"))
    }
}

impl std::fmt::Debug for OperatorContext<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OperatorContext")
            .field("logical", &self.logical)
            .field("predecessors", &self.predecessors)
            .finish_non_exhaustive()
    }
}
