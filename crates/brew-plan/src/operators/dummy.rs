//! The logical Dummy operator.

use crate::NodeRef;
use crate::operator::LogicalOperator;
use brew_common::{Error, Result};

/// One row and no columns.
///
/// What `SELECT 1` sits on top of. Not an empty result: an empty result produces no rows and
/// `SELECT 1` produces one, and conflating them is how a scalar subquery starts returning
/// nothing instead of null.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Dummy;

impl LogicalOperator for Dummy {
    fn keyword(&self) -> &'static str {
        "Dummy"
    }
    fn arity(&self) -> usize {
        0
    }
    fn input(&self, _position: usize) -> Option<NodeRef> {
        None
    }
    fn table_index(&self) -> Option<u32> {
        None
    }
    fn equals(&self, other: &dyn LogicalOperator) -> bool {
        other.downcast_ref::<Self>().is_some_and(|other| self == other)
    }
    fn replace_inputs(&mut self, inputs: &[NodeRef]) -> Result<()> {
        if !inputs.is_empty() {
            return Err(Error::internal("Dummy received an invalid input count"));
        }

        Ok(())
    }

    fn validate(&self, plan: &crate::Plan, reference: NodeRef) -> Result<()> {
        plan.validate_dummy(self, reference)
    }
    fn format_arguments(
        &self,
        plan: &crate::Plan,
        out: &mut dyn std::fmt::Write,
    ) -> std::fmt::Result {
        crate::print::operators::dummy(plan, out, self)
    }
    fn visit_expressions(
        &self,
        _plan: &crate::Plan,
        _visit: &mut dyn FnMut(crate::ExprRef, crate::ExpressionScope),
    ) {
    }
    fn rewrite_expressions(
        &mut self,
        _plan: &mut crate::Plan,
        _rewrite: &mut dyn FnMut(&mut crate::Plan, crate::ExprRef) -> crate::ExprRef,
    ) {
    }
    fn output_columns(
        &self,
        _plan: &crate::Plan,
    ) -> Vec<(crate::ColumnBinding, brew_common::LogicalType)> {
        let Dummy = *self;
        Vec::new()
    }
}
