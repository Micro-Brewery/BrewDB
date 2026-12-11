//! The logical Values operator.

use crate::operators::logical_operator::LogicalOperator;
use crate::plan::print::{write_expr_list, write_schema};
use crate::plan::{NodeRef, Slice};
use brew_common::{Error, Result};

/// Literal rows.
///
/// Every row has the same length as `columns`, which [`Plan::validate`](crate::plan::Plan::validate)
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
    fn accept(&self, visitor: &mut dyn crate::operators::LogicalOperatorVisitor) {
        visitor.visit_values(self);
    }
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

    fn validate(&self, plan: &crate::plan::Plan, reference: NodeRef) -> Result<()> {
        let Self { columns, rows, .. } = *self;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", self.keyword())))
        };

        let width = plan.checked_field_list(columns, reference)?.len();
        let end = rows.start as usize + rows.len as usize;
        if end > plan.row_count() {
            return fail("names a row run that is not in the pool");
        }
        for row in plan.row_list(rows) {
            if plan.checked_expr_list(*row, reference)?.len() != width {
                return fail("has a row whose length is not the number of columns");
            }
        }

        Ok(())
    }
    fn print(&self, plan: &crate::plan::Plan, out: &mut dyn std::fmt::Write) -> std::fmt::Result {
        let Self { index, columns, rows } = *self;

        write!(out, " #{index} ")?;
        write_schema(plan, out, columns)?;
        out.write_str(" rows=[")?;
        for (position, row) in plan.row_list(rows).iter().enumerate() {
            if position > 0 {
                out.write_str(", ")?;
            }
            write_expr_list(plan, out, *row)?;
        }
        out.write_char(']')
    }
    fn visit_expressions(
        &self,
        plan: &crate::plan::Plan,
        visit: &mut dyn FnMut(crate::plan::ExprRef, crate::plan::ExpressionScope),
    ) {
        for &row in plan.row_list(self.rows) {
            for &expr in plan.expr_list(row) {
                visit(expr, crate::plan::ExpressionScope::Scalar);
            }
        }
    }
    fn rewrite_expressions(
        &mut self,
        plan: &mut crate::plan::Plan,
        rewrite: &mut dyn FnMut(
            &mut crate::plan::Plan,
            crate::plan::ExprRef,
        ) -> crate::plan::ExprRef,
    ) {
        let held = plan.row_list(self.rows).to_vec();
        let changed: Vec<_> =
            held.iter().map(|&row| crate::plan::expressions::list(plan, row, rewrite)).collect();
        if changed != held {
            self.rows = plan.add_rows(&changed);
        }
    }
    fn output_columns(
        &self,
        plan: &crate::plan::Plan,
    ) -> Vec<(crate::plan::ColumnBinding, brew_common::LogicalType)> {
        let Values { index, columns, .. } = *self;

        plan.field_list(columns)
            .iter()
            .enumerate()
            .map(|(position, field)| {
                (crate::plan::schema::binding(index, position), field.ty.clone())
            })
            .collect()
    }
}
