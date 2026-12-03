//! The logical Filter operator.

use crate::operator::LogicalOperator;
use crate::{ExprRef, NodeRef};
use brew_common::{Error, Result};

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

    fn validate(&self, plan: &crate::Plan, reference: NodeRef) -> Result<()> {
        plan.validate_filter(self, reference)
    }
    fn format_arguments(
        &self,
        plan: &crate::Plan,
        out: &mut dyn std::fmt::Write,
    ) -> std::fmt::Result {
        crate::print::operators::filter(plan, out, self)
    }
    fn visit_expressions(
        &self,
        _plan: &crate::Plan,
        visit: &mut dyn FnMut(ExprRef, crate::ExpressionScope),
    ) {
        visit(self.predicate, crate::ExpressionScope::Scalar);
    }
    fn rewrite_expressions(
        &mut self,
        plan: &mut crate::Plan,
        rewrite: &mut dyn FnMut(&mut crate::Plan, ExprRef) -> ExprRef,
    ) {
        self.predicate = rewrite(plan, self.predicate);
    }
    fn output_columns(
        &self,
        plan: &crate::Plan,
    ) -> Vec<(crate::ColumnBinding, brew_common::LogicalType)> {
        let Filter { input, .. } = *self;
        crate::schema::outputs(plan, input)
    }
    fn seams(&self) -> &'static [brew_seam::SeamId] {
        use brew_seam::SeamId;
        &[SeamId::ExprEval, SeamId::KernelCompare, SeamId::KernelFilter, SeamId::ChunkCompaction]
    }
}
