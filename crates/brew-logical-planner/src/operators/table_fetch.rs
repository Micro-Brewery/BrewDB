//! The logical TableFetch operator.

use crate::operators::logical_operator::LogicalOperator;
use crate::plan::print::{write_expr, write_schema};
use crate::plan::{ExprRef, NodeRef, Slice, StrRef};
use brew_common::{Error, LogicalType, Result};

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
    /// When true, the input columns are preserved ahead of the fetched columns (used when deferring
    /// wide columns from one table below a `TopN` over joins).
    pub keep_input: bool,
}

impl LogicalOperator for TableFetch {
    fn accept(&self, visitor: &mut dyn crate::operators::LogicalOperatorVisitor) {
        visitor.visit_table_fetch(self);
    }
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

    fn validate(&self, plan: &crate::plan::Plan, reference: NodeRef) -> Result<()> {
        let Self { catalog, schema, table, columns, row, .. } = *self;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", self.keyword())))
        };

        for name in [catalog, schema, table] {
            if name as usize >= plan.string_count() {
                return fail("names a string that is not in the table");
            }
        }
        plan.checked_field_list(columns, reference)?;
        plan.checked_expr(row, reference)?;
        if *plan.expr_type(row) != LogicalType::BigInt {
            return fail("takes its ordinals from an expression that is not BIGINT");
        }

        Ok(())
    }
    fn print(&self, plan: &crate::plan::Plan, out: &mut dyn std::fmt::Write) -> std::fmt::Result {
        let Self { index, catalog, schema, table, columns, row, keep_input, .. } = *self;

        write!(
            out,
            " {}.{}.{} row=",
            plan.string(catalog),
            plan.string(schema),
            plan.string(table)
        )?;
        write_expr(plan, out, row)?;
        if keep_input {
            write!(out, " keep_input")?;
        }
        write!(out, " #{index} ")?;
        write_schema(plan, out, columns)
    }
    fn visit_expressions(
        &self,
        _plan: &crate::plan::Plan,
        visit: &mut dyn FnMut(ExprRef, crate::plan::ExpressionScope),
    ) {
        visit(self.row, crate::plan::ExpressionScope::Scalar);
    }
    fn rewrite_expressions(
        &mut self,
        plan: &mut crate::plan::Plan,
        rewrite: &mut dyn FnMut(&mut crate::plan::Plan, ExprRef) -> ExprRef,
    ) {
        self.row = rewrite(plan, self.row);
    }
    fn output_columns(&self, plan: &crate::plan::Plan) -> Vec<(crate::plan::ColumnBinding, LogicalType)> {
        let TableFetch { input, index, columns, keep_input, .. } = *self;

        let mut out = if keep_input { plan.node(input).output_columns(plan) } else { Vec::new() };
        out.extend(
            plan.field_list(columns)
                .iter()
                .enumerate()
                .map(|(position, field)| {
                    (crate::plan::schema::binding(index, position), field.ty.clone())
                }),
        );
        out
    }
}
