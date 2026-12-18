//! Operator-scoped binding and validation over the existing expression owner.

use crate::{ExpressionBinder, InputBindings};
use brew_common::{Error, LogicalType, Result};
use brew_expr::{AggregateExpr, BoundSchema, ExprAccess, ExprRef};

pub(crate) struct Expressions<'a, E>(pub &'a E);
impl<E: ExprAccess> ExpressionBinder for Expressions<'_, E> {
    fn expr_type(&self, expr: ExprRef) -> &LogicalType {
        self.0.expr_type(expr)
    }
    fn bind(&self, roots: &[ExprRef], input: &BoundSchema) -> Result<InputBindings> {
        InputBindings::resolve(self.0, roots, input)
    }
    fn bind_aggregate(
        &self,
        groups: &[ExprRef],
        calls: &[ExprRef],
        input: &BoundSchema,
    ) -> Result<InputBindings> {
        let mut roots = groups.to_vec();
        for &root in calls {
            let call = self
                .0
                .expr_as::<AggregateExpr>(root)
                .ok_or_else(|| Error::internal("physical Aggregate expected an aggregate call"))?;
            roots.extend_from_slice(self.0.expr_list(call.args));
            if let Some(filter) = call.filter {
                if self.expr_type(filter) != &LogicalType::Boolean {
                    return Err(Error::internal("physical Aggregate FILTER must be BOOLEAN"));
                }
                roots.push(filter);
            }
        }
        self.bind(&roots, input)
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
