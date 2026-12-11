//! The logical Distinct operator.

use crate::operators::logical_operator::LogicalOperator;
use crate::plan::print::write_expr_list;
use crate::plan::{NodeRef, Slice};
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
    fn accept(&self, visitor: &mut dyn crate::operators::LogicalOperatorVisitor) {
        visitor.visit_distinct(self);
    }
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

    fn validate(&self, plan: &crate::plan::Plan, reference: NodeRef) -> Result<()> {
        let Self { on, .. } = *self;

        plan.checked_expr_list(on, reference)?;

        Ok(())
    }
    fn print(&self, plan: &crate::plan::Plan, out: &mut dyn std::fmt::Write) -> std::fmt::Result {
        let Self { on, .. } = *self;

        out.write_str(" on=")?;
        write_expr_list(plan, out, on)
    }
    fn visit_expressions(
        &self,
        plan: &crate::plan::Plan,
        visit: &mut dyn FnMut(crate::plan::ExprRef, crate::plan::ExpressionScope),
    ) {
        for &expr in plan.expr_list(self.on) {
            visit(expr, crate::plan::ExpressionScope::Scalar);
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
        self.on = crate::plan::expressions::list(plan, self.on, rewrite);
    }
    fn output_columns(
        &self,
        plan: &crate::plan::Plan,
    ) -> Vec<(crate::plan::ColumnBinding, brew_common::LogicalType)> {
        let Distinct { input, .. } = *self;
        crate::plan::schema::outputs(plan, input)
    }
    fn seams(&self) -> &'static [brew_common::seam::SeamId] {
        use brew_common::seam::SeamId;
        &[SeamId::HashKey, SeamId::HashFunction, SeamId::HashTable]
    }
}
