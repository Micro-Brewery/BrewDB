//! The logical Values operator.

use crate::operator::LogicalOperator;
use crate::{NodeRef, Slice};
use brew_common::{Error, Result};

/// Literal rows.
///
/// Every row has the same length as `columns`, which [`Plan::validate`](crate::Plan::validate)
/// checks, because a ragged `VALUES` is a wrong answer rather than a crash.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Values {
    /// The table index that these columns bind against.
    pub index: u32,
    /// The output columns with their types, into the field pool.
    pub columns: Slice,
    /// The rows, into the row pool, each row a slice of the expression list pool.
    pub rows: Slice,
}

impl LogicalOperator for Values {
    fn keyword(&self) -> &'static str {
        "Values"
    }
    fn arity(&self) -> usize {
        0
    }
    fn input(&self, _position: usize) -> Option<NodeRef> {
        None
    }
    fn table_index(&self) -> Option<u32> {
        Some(self.index)
    }
    fn equals(&self, other: &dyn LogicalOperator) -> bool {
        other.downcast_ref::<Self>().is_some_and(|other| self == other)
    }
    fn replace_inputs(&mut self, inputs: &[NodeRef]) -> Result<()> {
        if !inputs.is_empty() {
            return Err(Error::internal("Values received an invalid input count"));
        }

        Ok(())
    }

    fn validate(&self, plan: &crate::Plan, reference: NodeRef) -> Result<()> {
        plan.validate_values(self, reference)
    }
    fn format_arguments(
        &self,
        plan: &crate::Plan,
        out: &mut dyn std::fmt::Write,
    ) -> std::fmt::Result {
        crate::print::operators::values(plan, out, self)
    }
    fn visit_expressions(
        &self,
        plan: &crate::Plan,
        visit: &mut dyn FnMut(crate::ExprRef, crate::ExpressionScope),
    ) {
        for &row in plan.row_list(self.rows) {
            for &expr in plan.expr_list(row) {
                visit(expr, crate::ExpressionScope::Scalar);
            }
        }
    }
    fn rewrite_expressions(
        &mut self,
        plan: &mut crate::Plan,
        rewrite: &mut dyn FnMut(&mut crate::Plan, crate::ExprRef) -> crate::ExprRef,
    ) {
        let held = plan.row_list(self.rows).to_vec();
        let changed: Vec<_> =
            held.iter().map(|&row| crate::expressions::list(plan, row, rewrite)).collect();
        if changed != held {
            self.rows = plan.add_rows(&changed);
        }
    }
    fn output_columns(
        &self,
        plan: &crate::Plan,
    ) -> Vec<(crate::ColumnBinding, brew_common::LogicalType)> {
        let Values { index, columns, .. } = *self;

        plan.field_list(columns)
            .iter()
            .enumerate()
            .map(|(position, field)| (crate::schema::binding(index, position), field.ty.clone()))
            .collect()
    }
}
