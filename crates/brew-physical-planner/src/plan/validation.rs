//! Operator-scoped binding and validation over the existing expression owner.

use crate::{ExpressionBinder, InputBindings};
use brew_common::{Error, LogicalType, Result};
use brew_expr::{BoundSchema, ExprAccess, ExprRef};

pub(crate) struct Expressions<'a, E>(pub &'a E);
impl<E: ExprAccess> ExpressionBinder for Expressions<'_, E> {
    fn expr_type(&self, expr: ExprRef) -> &LogicalType {
        self.0.expr_type(expr)
    }
    fn bind(&self, roots: &[ExprRef], input: &BoundSchema) -> Result<InputBindings> {
        InputBindings::resolve(self.0, roots, input)
    }
    fn validate(
        &self,
        roots: &[ExprRef],
        input: &BoundSchema,
        bindings: &InputBindings,
    ) -> Result<()> {
        bindings.validate(self.0, roots, input)
    }
}

pub(crate) fn single_input(inputs: &[usize]) -> Result<usize> {
    match inputs {
        [input] => Ok(*input),
        _ => Err(Error::internal("physical unary operator requires one input")),
    }
}
