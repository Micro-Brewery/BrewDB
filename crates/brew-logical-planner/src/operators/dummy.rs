//! The logical Dummy operator.

use crate::operators::logical_operator::LogicalOperator;
use crate::plan::NodeRef;
use brew_common::{Error, Result};

/// One row and no columns.
///
/// What `SELECT 1` sits on top of. Not an empty result: an empty result produces no rows and
/// `SELECT 1` produces one, and conflating them is how a scalar subquery starts returning
/// nothing instead of null.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Dummy;

impl LogicalOperator for Dummy {
    fn accept(&self, visitor: &mut dyn crate::operators::LogicalOperatorVisitor) {
        visitor.visit_dummy(self);
    }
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

    fn validate(&self, _plan: &crate::plan::Plan, _reference: NodeRef) -> Result<()> {
        Ok(())
    }
    fn print(&self, _plan: &crate::plan::Plan, _out: &mut dyn std::fmt::Write) -> std::fmt::Result {
        Ok(())
    }
    fn visit_expressions(
        &self,
        _plan: &crate::plan::Plan,
        _visit: &mut dyn FnMut(crate::plan::ExprRef, crate::plan::ExpressionScope),
    ) {
    }
    fn rewrite_expressions(
        &mut self,
        _plan: &mut crate::plan::Plan,
        _rewrite: &mut dyn FnMut(
            &mut crate::plan::Plan,
            crate::plan::ExprRef,
        ) -> crate::plan::ExprRef,
    ) {
    }
    fn output_columns(
        &self,
        _plan: &crate::plan::Plan,
    ) -> Vec<(crate::plan::ColumnBinding, brew_common::LogicalType)> {
        let Dummy = *self;
        Vec::new()
    }
}
