//! The logical CrossProduct operator.

use crate::NodeRef;
use crate::operator::LogicalOperator;
use brew_common::{Error, Result};

/// An unconditional cross product.
///
/// Separate from a [`crate::operators::Join`] with no conditions because join ordering treats them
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

    fn validate(&self, plan: &crate::Plan, reference: NodeRef) -> Result<()> {
        plan.validate_cross_product(self, reference)
    }
    fn format_arguments(
        &self,
        plan: &crate::Plan,
        out: &mut dyn std::fmt::Write,
    ) -> std::fmt::Result {
        crate::print::operators::cross_product(plan, out, self)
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
        plan: &crate::Plan,
    ) -> Vec<(crate::ColumnBinding, brew_common::LogicalType)> {
        let CrossProduct { left, right } = *self;
        {
            let mut found = crate::schema::outputs(plan, left);
            found.extend(crate::schema::outputs(plan, right));
            found
        }
    }
}
