//! The logical TableFunction operator.

use crate::operator::LogicalOperator;
use crate::{NodeRef, Slice, StrRef};
use brew_common::{Error, Result};

/// A function call where a table goes, such as `range(10)`.
///
/// The arguments are expressions rather than numbers, because `range(2 + 3)` is a legal call
/// and folding it here would mean the plan could not be printed back as what was written. They
/// cannot refer to a column: a table function that sees the row on its left is `LATERAL`, and
/// that is [`crate::operators::LateralFunction`].
///
/// A separate node from [`crate::operators::Values`] even though `range(3)` and `VALUES (0), (1), (2)`
/// produce the same rows, because the one that produces three million rows should be three
/// numbers in the plan rather than three million expressions in it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TableFunction {
    /// The table index that this call's columns bind against.
    pub index: u32,
    /// Which function, as its own canonical name.
    pub function: StrRef,
    /// The arguments, into the expression list pool.
    pub args: Slice,
    /// The names of the named parameters the call was written with, into the name pool.
    ///
    /// `read_csv('f.csv', delim=';')` keeps the `delim` here rather than only in whatever the
    /// binder made of it, because the executor opens the file a second time and has to open it
    /// the same way. A parameter the binder answers on its own, such as `binary_as_string`,
    /// is here too, so that a plan prints back as the call that was written.
    pub options: Slice,
    /// What each of those names was given, into the expression list pool and the same length.
    ///
    /// Constants, every one of them. The binder refuses anything else, because a parameter can
    /// decide what the columns are and the columns are settled there.
    pub settings: Slice,
    /// The produced columns with their types, into the field pool.
    pub columns: Slice,
    /// Whether the last of `columns` is the `BIGINT` of `WITH ORDINALITY`, which numbers the
    /// rows of the call from 1. Only a call that knows the place of each of its rows has one,
    /// and the columns of such a call are not narrowed.
    pub ordinality: bool,
}

impl LogicalOperator for TableFunction {
    fn keyword(&self) -> &'static str {
        "TableFunction"
    }
    fn arity(&self) -> usize {
        0
    }
    fn input(&self, _position: usize) -> Option<NodeRef> {
        None
    }
    fn table_index(&self) -> Option<u32> {
        Some(self.index)
    }
    fn equals(&self, other: &dyn LogicalOperator) -> bool {
        other.downcast_ref::<Self>().is_some_and(|other| self == other)
    }
    fn replace_inputs(&mut self, inputs: &[NodeRef]) -> Result<()> {
        if !inputs.is_empty() {
            return Err(Error::internal("TableFunction received an invalid input count"));
        }

        Ok(())
    }

    fn validate(&self, plan: &crate::Plan, reference: NodeRef) -> Result<()> {
        plan.validate_table_function(self, reference)
    }
    fn format_arguments(
        &self,
        plan: &crate::Plan,
        out: &mut dyn std::fmt::Write,
    ) -> std::fmt::Result {
        crate::print::operators::table_function(plan, out, self)
    }
    fn visit_expressions(
        &self,
        plan: &crate::Plan,
        visit: &mut dyn FnMut(crate::ExprRef, crate::ExpressionScope),
    ) {
        for &expr in plan.expr_list(self.args) {
            visit(expr, crate::ExpressionScope::Scalar);
        }
        for &expr in plan.expr_list(self.settings) {
            visit(expr, crate::ExpressionScope::Scalar);
        }
    }
    fn rewrite_expressions(
        &mut self,
        plan: &mut crate::Plan,
        rewrite: &mut dyn FnMut(&mut crate::Plan, crate::ExprRef) -> crate::ExprRef,
    ) {
        self.args = crate::expressions::list(plan, self.args, rewrite);
        self.settings = crate::expressions::list(plan, self.settings, rewrite);
    }
    fn output_columns(
        &self,
        plan: &crate::Plan,
    ) -> Vec<(crate::ColumnBinding, brew_common::LogicalType)> {
        let TableFunction { index, columns, .. } = *self;

        plan.field_list(columns)
            .iter()
            .enumerate()
            .map(|(position, field)| (crate::schema::binding(index, position), field.ty.clone()))
            .collect()
    }
}
