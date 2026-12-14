//! The logical LateralFunction operator.

use crate::operators::logical_operator::LogicalOperator;
use crate::plan::print::{write_expr, write_expr_list, write_identifier, write_schema};
use crate::plan::{NodeRef, Slice, StrRef};
use brew_common::{Error, Result};

/// A table function evaluated once per row of its input, which is what `LATERAL` means.
///
/// `FROM t, range(t.n)` is this. A table function's arguments are what produce its rows rather
/// than something read over rows that already exist, so there is nothing underneath one for a
/// domain to be pushed into and nothing the rules in the unnesting pass can rewrite it into.
/// This is the operator those rules stop at: the domain goes in on the left, the arguments read
/// it, and the call is made once per row of it.
///
/// The output is the input's columns followed by the function's, which is a cross product whose
/// right side is allowed to change per left row. That is what lets the join putting the rows
/// back beside their outer row sit above this and read the domain columns where it reads them
/// everywhere else.
///
/// Only the series family, `unnest` and the two document walks reach here. A reader takes a file
/// name, the binder settles the columns by opening the file, and a name that is not a constant
/// is refused there, so a correlated `read_csv` never gets this far.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LateralFunction {
    /// The rows the call is made against, one call per row.
    pub input: NodeRef,
    /// The table index that this call's columns bind against.
    pub index: u32,
    /// Which function, as its own canonical name.
    pub function: StrRef,
    /// Execution requirements chosen at binding. Extension scans carry a bound storage instead.
    pub execution: Option<brew_functions::table::TableExecution>,
    /// The arguments, into the expression list pool, read against a row of `input`.
    pub args: Slice,
    /// The names of the named parameters the call was written with, into the name pool.
    pub options: Slice,
    /// What each of those names was given, into the expression list pool and the same length.
    pub settings: Slice,
    /// The produced columns with their types, into the field pool, not counting the input's.
    pub columns: Slice,
    /// Whether the last of `columns` is the `BIGINT` of `WITH ORDINALITY`, which numbers the
    /// rows that each input row makes from 1.
    pub ordinality: bool,
}

impl LogicalOperator for LateralFunction {
    fn accept(&self, visitor: &mut dyn crate::operators::LogicalOperatorVisitor) {
        visitor.visit_lateral_function(self);
    }
    fn keyword(&self) -> &'static str {
        "LateralFunction"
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
    fn table_visibility(&self) -> crate::operators::TableVisibility {
        crate::operators::TableVisibility::Append { input: self.input, index: self.index }
    }
    fn equals(&self, other: &dyn LogicalOperator) -> bool {
        other.downcast_ref::<Self>().is_some_and(|other| self == other)
    }
    fn replace_inputs(&mut self, inputs: &[NodeRef]) -> Result<()> {
        if inputs.len() != 1 {
            return Err(Error::internal("LateralFunction received an invalid input count"));
        }
        self.input = inputs[0];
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
        let LateralFunction { input, index, columns, .. } = *self;
        {
            let mut found = crate::plan::schema::outputs(plan, input);
            found.extend(plan.field_list(columns).iter().enumerate().map(|(position, field)| {
                (crate::plan::schema::binding(index, position), field.ty.clone())
            }));
            found
        }
    }
}
