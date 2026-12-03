//! Operator-scoped binding and validation over the existing expression owner.

use crate::{InputBindings, Operator, Schema};
use brew_common::{Error, LogicalType, Result};
use brew_expr::{ExprAccess, ExprRef};
use brew_plan::NodeRef;

/// Narrow binding service for object-safe node methods, adapted from the original ExprAccess.
///
/// This owns no expressions and defines no second expression vocabulary. ExprAccess's generic
/// visitors stay unchanged; only coarse node preparation calls cross this boundary.
pub trait ExpressionBinder {
    /// The existing bound expression's type.
    fn expr_type(&self, expr: ExprRef) -> &LogicalType;
    /// Resolve an operator's expression roots against a particular input layout.
    ///
    /// # Errors
    /// If a reference has the wrong scope or type.
    fn bind(&self, roots: &[ExprRef], input: &Schema) -> Result<InputBindings>;
    /// Reject an executable binding whose input layout has changed.
    ///
    /// # Errors
    /// If expressions no longer resolve to the recorded input slots.
    fn validate(&self, roots: &[ExprRef], input: &Schema, bindings: &InputBindings) -> Result<()>;
}

pub(crate) struct Expressions<'a, E>(pub &'a E);
impl<E: ExprAccess> ExpressionBinder for Expressions<'_, E> {
    fn expr_type(&self, expr: ExprRef) -> &LogicalType {
        self.0.expr_type(expr)
    }
    fn bind(&self, roots: &[ExprRef], input: &Schema) -> Result<InputBindings> {
        InputBindings::resolve(self.0, roots, input)
    }
    fn validate(&self, roots: &[ExprRef], input: &Schema, bindings: &InputBindings) -> Result<()> {
        bindings.validate(self.0, roots, input)
    }
}

/// A node's validation/rewrite scope; it cannot look up an unbuilt or future input.
pub struct OperatorContext<'a> {
    /// Source identity of the node being validated or replaced.
    pub logical: NodeRef,
    /// Binding service backed by the original expression owner.
    pub expressions: &'a dyn ExpressionBinder,
    pub(crate) predecessors: &'a [Operator],
}

impl OperatorContext<'_> {
    /// Resolve a preceding physical input.
    ///
    /// # Errors
    /// If the input is absent or points forwards, which would violate plan topology.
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

pub(crate) fn single_input(inputs: &[usize]) -> Result<usize> {
    match inputs {
        [input] => Ok(*input),
        _ => Err(Error::internal("physical unary operator requires one input")),
    }
}
