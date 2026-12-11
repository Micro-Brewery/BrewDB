//! The logical SetOp operator.

use crate::operators::logical_operator::LogicalOperator;
use crate::plan::{NodeRef, SetOpKind};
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
    fn accept(&self, visitor: &mut dyn crate::operators::LogicalOperatorVisitor) {
        visitor.visit_set_op(self);
    }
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

    fn validate(&self, _plan: &crate::plan::Plan, _reference: NodeRef) -> Result<()> {
        Ok(())
    }
    fn print(&self, _plan: &crate::plan::Plan, out: &mut dyn std::fmt::Write) -> std::fmt::Result {
        let Self { kind, all, index, .. } = *self;

        let quantifier = if all { "ALL" } else { "DISTINCT" };
        write!(out, " {} {quantifier} #{index}", kind.keyword())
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
        let SetOp { left, index, .. } = *self;

        crate::plan::schema::outputs(plan, left)
            .into_iter()
            .enumerate()
            .map(|(position, (_, ty))| (crate::plan::schema::binding(index, position), ty))
            .collect()
    }
    fn seams(&self) -> &'static [brew_common::seam::SeamId] {
        use brew_common::seam::SeamId;
        &[SeamId::HashKey, SeamId::HashFunction, SeamId::HashTable]
    }
}
