//! The logical CrossProduct operator.

use crate::operators::logical_operator::LogicalOperator;
use crate::plan::NodeRef;
use brew_common::{Error, Result};

/// An unconditional cross product.
///
/// Separate from a [`crate::plan::Join`] with no conditions because join ordering treats them
/// differently: a cross product has no edge in the join graph and section 9.4's dynamic
/// program enumerates connected subgraphs.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CrossProduct {
    /// The left input.
    pub left: NodeRef,
    /// The right input.
    pub right: NodeRef,
}

impl LogicalOperator for CrossProduct {
    fn accept(&self, visitor: &mut dyn crate::operators::LogicalOperatorVisitor) {
        visitor.visit_cross_product(self);
    }
    fn keyword(&self) -> &'static str {
        "CrossProduct"
    }
    fn arity(&self) -> usize {
        2
    }
    fn input(&self, position: usize) -> Option<NodeRef> {
        match position {
            0 => Some(self.left),
            1 => Some(self.right),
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
        if inputs.len() != 2 {
            return Err(Error::internal("CrossProduct received an invalid input count"));
        }
        self.left = inputs[0];
        self.right = inputs[1];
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
        plan: &crate::plan::Plan,
    ) -> Vec<(crate::plan::ColumnBinding, brew_common::LogicalType)> {
        let CrossProduct { left, right } = *self;
        {
            let mut found = crate::plan::schema::outputs(plan, left);
            found.extend(crate::plan::schema::outputs(plan, right));
            found
        }
    }
}
