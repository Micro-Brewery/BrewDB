//! One physical operator's validation and replacement scope.

use crate::{InputBindings, Operator, PhysicalOperator};
use brew_common::{Error, LogicalType, Result};
use brew_expr::{BoundSchema, ExprAccess, ExprRef};
use brew_logical_planner::NodeRef;

/// Object-safe expression binding over the original bound expression owner.
pub trait ExpressionBinder {
    /// Borrow call operands and original argument lists without copying the expression arena.
    ///
    /// # Errors
    /// If this binder only supports scalar input resolution.
    fn source(&self) -> Result<&dyn ExprAccess> {
        Err(Error::not_implemented("this binder cannot inspect expression lists"))
    }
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

#[derive(Debug)]
struct Rewrite<'a> {
    original: &'a dyn PhysicalOperator,
    inputs: &'a [usize],
    changed: bool,
}

/// A node's validation scope, limited to already constructed predecessors.
pub struct OperatorContext<'a> {
    /// Original logical identity for diagnostics.
    pub logical: NodeRef,
    /// Binding service backed by the original expression owner.
    pub expressions: &'a dyn ExpressionBinder,
    predecessors: &'a [Operator],
    rewrite: Option<Rewrite<'a>>,
}

impl<'a> OperatorContext<'a> {
    /// Give a node access to the predecessors established by the plan's topology check.
    #[must_use]
    pub fn new(
        logical: NodeRef,
        expressions: &'a dyn ExpressionBinder,
        predecessors: &'a [Operator],
    ) -> Self {
        Self { logical, expressions, predecessors, rewrite: None }
    }

    pub(crate) fn for_rewrite(
        mut self,
        original: &'a dyn PhysicalOperator,
        inputs: &'a [usize],
        changed: bool,
    ) -> Self {
        self.rewrite = Some(Rewrite { original, inputs, changed });
        self
    }

    /// Previous consumer, when checking a rewrite against an implicit input guarantee.
    pub(crate) fn original(&self) -> Option<&dyn PhysicalOperator> {
        self.rewrite.as_ref().map(|rewrite| rewrite.original)
    }

    /// Whether a rewrite replaced an input or changed roots or layout below it.
    /// Operators use this to discard proofs tied to the original input.
    #[must_use]
    pub fn inputs_changed(&self, inputs: &[usize]) -> bool {
        self.rewrite.as_ref().is_some_and(|rewrite| rewrite.changed || rewrite.inputs != inputs)
    }

    /// Outside a rebuild even a position change must invalidate cached proofs.
    pub(crate) fn replaced_input(&self, previous: usize, input: usize) -> bool {
        self.rewrite.as_ref().map_or(previous != input, |_| self.inputs_changed(&[input]))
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
            .field("rewrite", &self.rewrite)
            .finish_non_exhaustive()
    }
}
