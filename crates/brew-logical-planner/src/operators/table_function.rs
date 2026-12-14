//! Function-specific arguments of a logical table scan.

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
    /// Execution requirements chosen at binding. Extension scans carry a bound storage instead.
    pub execution: Option<brew_functions::table::TableExecution>,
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
    /// Schema-dependent settings are constants. A fixed-signature extension
    /// may retain expressions to evaluate once at scan initialization.
    pub settings: Slice,
    /// The produced columns with their types, into the field pool.
    pub columns: Slice,
    /// Whether the last of `columns` is the `BIGINT` of `WITH ORDINALITY`, which numbers the
    /// rows of the call from 1. Only a call that knows the place of each of its rows has one,
    /// and the columns of such a call are not narrowed.
    pub ordinality: bool,
}

impl TableFunction {
    pub(super) fn validate(&self, plan: &crate::plan::Plan, reference: NodeRef) -> Result<()> {
        let Self { function, args, options, settings, columns, .. } = *self;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a TableFunction, {what}")))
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
    pub(super) fn print(
        &self,
        plan: &crate::plan::Plan,
        out: &mut dyn std::fmt::Write,
    ) -> std::fmt::Result {
        let Self { index, function, args, options, settings, columns, ordinality, .. } = *self;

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
    pub(super) fn visit_expressions(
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
    pub(super) fn rewrite_expressions(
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
}
