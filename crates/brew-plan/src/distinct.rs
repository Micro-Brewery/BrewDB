//! The logical Distinct operator.

use crate::operator::LogicalOperator;
use crate::print::write_expr_list;
use crate::{NodeRef, Slice};
use brew_common::{Error, Result};

/// Duplicate elimination, over the whole row or over named expressions.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Distinct {
    /// The input.
    pub input: NodeRef,
    /// The `DISTINCT ON` expressions, into the expression list pool. Empty means the whole
    /// row, which is plain `DISTINCT`.
    pub on: Slice,
}

impl LogicalOperator for Distinct {
    fn keyword(&self) -> &'static str {
        "Distinct"
    }
    fn arity(&self) -> usize {
        1
    }
    fn input(&self, position: usize) -> Option<NodeRef> {
        match position {
            0 => Some(self.input),
            _ => None,
        }
    }
    fn table_index(&self) -> Option<u32> {
        None
    }
    fn equals(&self, other: &dyn LogicalOperator) -> bool {
        other.downcast_ref::<Self>().is_some_and(|other| self == other)
    }
    fn replace_inputs(&mut self, inputs: &[NodeRef]) -> Result<()> {
        if inputs.len() != 1 {
            return Err(Error::internal("Distinct received an invalid input count"));
        }
        self.input = inputs[0];
        Ok(())
    }

    fn validate(&self, plan: &crate::Plan, reference: NodeRef) -> Result<()> {
        let Self { on, .. } = *self;

        plan.checked_expr_list(on, reference)?;

        Ok(())
    }
    fn format_arguments(
        &self,
        plan: &crate::Plan,
        out: &mut dyn std::fmt::Write,
    ) -> std::fmt::Result {
        let Self { on, .. } = *self;

        out.write_str(" on=")?;
        write_expr_list(plan, out, on)
    }
    fn visit_expressions(
        &self,
        plan: &crate::Plan,
        visit: &mut dyn FnMut(crate::ExprRef, crate::ExpressionScope),
    ) {
        for &expr in plan.expr_list(self.on) {
            visit(expr, crate::ExpressionScope::Scalar);
        }
    }
    fn rewrite_expressions(
        &mut self,
        plan: &mut crate::Plan,
        rewrite: &mut dyn FnMut(&mut crate::Plan, crate::ExprRef) -> crate::ExprRef,
    ) {
        self.on = crate::expressions::list(plan, self.on, rewrite);
    }
    fn output_columns(
        &self,
        plan: &crate::Plan,
    ) -> Vec<(crate::ColumnBinding, brew_common::LogicalType)> {
        let Distinct { input, .. } = *self;
        crate::schema::outputs(plan, input)
    }
    fn seams(&self) -> &'static [brew_seam::SeamId] {
        use brew_seam::SeamId;
        &[SeamId::HashKey, SeamId::HashFunction, SeamId::HashTable]
    }
}
