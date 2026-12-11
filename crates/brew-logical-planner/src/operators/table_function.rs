//! The logical TableFunction operator.

use crate::operators::logical_operator::LogicalOperator;
use crate::plan::print::{write_expr, write_expr_list, write_identifier, write_schema};
use crate::plan::{NodeRef, Slice, StrRef};
use brew_common::{Error, Result};

/// A function call where a table goes, such as `range(10)`.
///
/// The arguments are expressions rather than numbers, because `range(2 + 3)` is a legal call
/// and folding it here would mean the plan could not be printed back as what was written. They
/// cannot refer to a column: a table function that sees the row on its left is `LATERAL`, and
/// that is [`crate::plan::LateralFunction`].
///
/// A separate node from [`crate::plan::Values`] even though `range(3)` and `VALUES (0), (1), (2)`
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
    fn accept(&self, visitor: &mut dyn crate::operators::LogicalOperatorVisitor) {
        visitor.visit_table_function(self);
    }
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

    fn validate(&self, plan: &crate::plan::Plan, reference: NodeRef) -> Result<()> {
        let Self { function, args, options, settings, columns, .. } = *self;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", self.keyword())))
        };

        if function as usize >= plan.string_count() {
            return fail("names a string that is not in the table");
        }
        plan.checked_field_list(columns, reference)?;
        plan.checked_expr_list(args, reference)?;
        if plan.checked_expr_list(settings, reference)?.len() != options.len as usize {
            return fail("has a named parameter with no value or a value with no name");
        }
        let end = options.start as usize + options.len as usize;
        if end > plan.name_count() {
            return fail("names a name run that is not in the pool");
        }
        for &name in plan.name_list(options) {
            if name as usize >= plan.string_count() {
                return fail("names a parameter that is not in the string table");
            }
        }

        Ok(())
    }
    fn print(&self, plan: &crate::plan::Plan, out: &mut dyn std::fmt::Write) -> std::fmt::Result {
        let Self { index, function, args, options, settings, columns, ordinality } = *self;

        out.write_char(' ')?;
        write_identifier(out, plan.string(function))?;
        out.write_str(" args=")?;
        write_expr_list(plan, out, args)?;
        // Written only when there are some, so that the plan of a call with no named parameter
        // is the same text it was before there were any to write.
        if options.len > 0 {
            out.write_str(" options=[")?;
            for (at, (&name, &value)) in
                plan.name_list(options).iter().zip(plan.expr_list(settings)).enumerate()
            {
                if at > 0 {
                    out.write_str(", ")?;
                }
                write_identifier(out, plan.string(name))?;
                out.write_char('=')?;
                write_expr(plan, out, value)?;
            }
            out.write_char(']')?;
        }
        write!(out, " #{index} ")?;
        write_schema(plan, out, columns)?;
        if ordinality {
            out.write_str(" ordinality")?;
        }
        Ok(())
    }
    fn visit_expressions(
        &self,
        plan: &crate::plan::Plan,
        visit: &mut dyn FnMut(crate::plan::ExprRef, crate::plan::ExpressionScope),
    ) {
        for &expr in plan.expr_list(self.args) {
            visit(expr, crate::plan::ExpressionScope::Scalar);
        }
        for &expr in plan.expr_list(self.settings) {
            visit(expr, crate::plan::ExpressionScope::Scalar);
        }
    }
    fn rewrite_expressions(
        &mut self,
        plan: &mut crate::plan::Plan,
        rewrite: &mut dyn FnMut(
            &mut crate::plan::Plan,
            crate::plan::ExprRef,
        ) -> crate::plan::ExprRef,
    ) {
        self.args = crate::plan::expressions::list(plan, self.args, rewrite);
        self.settings = crate::plan::expressions::list(plan, self.settings, rewrite);
    }
    fn output_columns(
        &self,
        plan: &crate::plan::Plan,
    ) -> Vec<(crate::plan::ColumnBinding, brew_common::LogicalType)> {
        let TableFunction { index, columns, .. } = *self;

        plan.field_list(columns)
            .iter()
            .enumerate()
            .map(|(position, field)| {
                (crate::plan::schema::binding(index, position), field.ty.clone())
            })
            .collect()
    }
}
