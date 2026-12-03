//! The logical SetOp operator.

use crate::operator::LogicalOperator;
use crate::{NodeRef, SetOpKind};
use brew_common::{Error, Result};

/// `UNION`, `EXCEPT` or `INTERSECT`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SetOp {
    /// The left input.
    pub left: NodeRef,
    /// The right input.
    pub right: NodeRef,
    /// Which operation.
    pub kind: SetOpKind,
    /// Whether duplicates are kept.
    pub all: bool,
    /// The table index the produced columns bind against, since the output is neither side's
    /// columns.
    pub index: u32,
}

impl LogicalOperator for SetOp {
    fn keyword(&self) -> &'static str {
        "SetOp"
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
        Some(self.index)
    }
    fn equals(&self, other: &dyn LogicalOperator) -> bool {
        other.downcast_ref::<Self>().is_some_and(|other| self == other)
    }
    fn replace_inputs(&mut self, inputs: &[NodeRef]) -> Result<()> {
        if inputs.len() != 2 {
            return Err(Error::internal("SetOp received an invalid input count"));
        }
        self.left = inputs[0];
        self.right = inputs[1];
        Ok(())
    }

    fn validate(&self, _plan: &crate::Plan, _reference: NodeRef) -> Result<()> {
        Ok(())
    }
    fn format_arguments(
        &self,
        _plan: &crate::Plan,
        out: &mut dyn std::fmt::Write,
    ) -> std::fmt::Result {
        let Self { kind, all, index, .. } = *self;

        let quantifier = if all { "ALL" } else { "DISTINCT" };
        write!(out, " {} {quantifier} #{index}", kind.keyword())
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
        let SetOp { left, index, .. } = *self;

        crate::schema::outputs(plan, left)
            .into_iter()
            .enumerate()
            .map(|(position, (_, ty))| (crate::schema::binding(index, position), ty))
            .collect()
    }
    fn seams(&self) -> &'static [brew_seam::SeamId] {
        use brew_seam::SeamId;
        &[SeamId::HashKey, SeamId::HashFunction, SeamId::HashTable]
    }
}
