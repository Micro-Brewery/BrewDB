//! The logical Filter operator.

use crate::operators::logical_operator::LogicalOperator;
use crate::plan::print::write_expr;
use crate::plan::{ExprRef, NodeRef};
use brew_common::{Error, LogicalType, Result};

/// A predicate over the input, keeping the rows where it is true.
///
/// True, not "not false". A null predicate drops the row, which is SQL's rule and is the
/// difference between `WHERE` and `CHECK`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Filter {
    /// The input.
    pub input: NodeRef,
    /// The predicate, which has to be `BOOLEAN`.
    pub predicate: ExprRef,
}

impl LogicalOperator for Filter {
    fn accept(&self, visitor: &mut dyn crate::operators::LogicalOperatorVisitor) {
        visitor.visit_filter(self);
    }
    fn keyword(&self) -> &'static str {
        "Filter"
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
            return Err(Error::internal("Filter received an invalid input count"));
        }
        self.input = inputs[0];
        Ok(())
    }

    fn validate(&self, plan: &crate::plan::Plan, reference: NodeRef) -> Result<()> {
        let Self { predicate, .. } = *self;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", self.keyword())))
        };

        plan.checked_expr(predicate, reference)?;
        if *plan.expr_type(predicate) != LogicalType::Boolean {
            return fail("filters on an expression that is not BOOLEAN");
        }

        Ok(())
    }
    fn print(&self, plan: &crate::plan::Plan, out: &mut dyn std::fmt::Write) -> std::fmt::Result {
        let Self { predicate, .. } = *self;

        out.write_char(' ')?;
        write_expr(plan, out, predicate)
    }
    fn visit_expressions(
        &self,
        _plan: &crate::plan::Plan,
        visit: &mut dyn FnMut(ExprRef, crate::plan::ExpressionScope),
    ) {
        visit(self.predicate, crate::plan::ExpressionScope::Scalar);
    }
    fn rewrite_expressions(
        &mut self,
        plan: &mut crate::plan::Plan,
        rewrite: &mut dyn FnMut(&mut crate::plan::Plan, ExprRef) -> ExprRef,
    ) {
        self.predicate = rewrite(plan, self.predicate);
    }
    fn output_columns(
        &self,
        plan: &crate::plan::Plan,
    ) -> Vec<(crate::plan::ColumnBinding, LogicalType)> {
        let Filter { input, .. } = *self;
        crate::plan::schema::outputs(plan, input)
    }
    fn seams(&self) -> &'static [brew_common::seam::SeamId] {
        use brew_common::seam::SeamId;
        &[SeamId::ExprEval, SeamId::KernelCompare, SeamId::KernelFilter, SeamId::ChunkCompaction]
    }
    fn preserves_order(&self) -> bool {
        true
    }
    fn supports_filter_pushdown(&self) -> bool {
        true
    }
}
