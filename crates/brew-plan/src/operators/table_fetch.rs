//! The logical TableFetch operator.

use crate::operator::LogicalOperator;
use crate::{ExprRef, NodeRef, Slice, StrRef};
use brew_common::{Error, Result};

/// Rows of a catalog table read back by their table-wide ordinal.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TableFetch {
    pub input: NodeRef,
    pub index: u32,
    pub catalog: StrRef,
    pub schema: StrRef,
    pub table: StrRef,
    pub columns: Slice,
    pub row: ExprRef,
}

impl LogicalOperator for TableFetch {
    fn keyword(&self) -> &'static str {
        "TableFetch"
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
        Some(self.index)
    }
    fn equals(&self, other: &dyn LogicalOperator) -> bool {
        other.downcast_ref::<Self>().is_some_and(|other| self == other)
    }
    fn replace_inputs(&mut self, inputs: &[NodeRef]) -> Result<()> {
        if inputs.len() != 1 {
            return Err(Error::internal("TableFetch received an invalid input count"));
        }
        self.input = inputs[0];
        Ok(())
    }

    fn validate(&self, plan: &crate::Plan, reference: NodeRef) -> Result<()> {
        plan.validate_table_fetch(self, reference)
    }
    fn format_arguments(
        &self,
        plan: &crate::Plan,
        out: &mut dyn std::fmt::Write,
    ) -> std::fmt::Result {
        crate::print::operators::table_fetch(plan, out, self)
    }
    fn visit_expressions(
        &self,
        _plan: &crate::Plan,
        visit: &mut dyn FnMut(ExprRef, crate::ExpressionScope),
    ) {
        visit(self.row, crate::ExpressionScope::Scalar);
    }
    fn rewrite_expressions(
        &mut self,
        plan: &mut crate::Plan,
        rewrite: &mut dyn FnMut(&mut crate::Plan, ExprRef) -> ExprRef,
    ) {
        self.row = rewrite(plan, self.row);
    }
    fn output_columns(
        &self,
        plan: &crate::Plan,
    ) -> Vec<(crate::ColumnBinding, brew_common::LogicalType)> {
        let TableFetch { index, columns, .. } = *self;

        plan.field_list(columns)
            .iter()
            .enumerate()
            .map(|(position, field)| (crate::schema::binding(index, position), field.ty.clone()))
            .collect()
    }
}
