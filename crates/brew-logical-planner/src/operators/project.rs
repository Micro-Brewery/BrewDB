//! The logical Project operator.

use crate::operators::logical_operator::LogicalOperator;
use crate::plan::print::{write_expr, write_identifier};
use crate::plan::{NodeRef, Slice};
use brew_common::{Error, Result};

/// A projection, producing a new set of columns from the input's.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Project {
    /// The input.
    pub input: NodeRef,
    /// The table index the produced columns bind against.
    pub index: u32,
    /// The expressions, into the expression list pool.
    pub exprs: Slice,
    /// One output name per expression, into the name list pool.
    ///
    /// Names are carried through the whole plan rather than attached at the root, because the
    /// thing a person reads a plan dump to answer is usually which column this is, and a dump
    /// with the names stripped out answers that with a number.
    pub names: Slice,
}

impl LogicalOperator for Project {
    fn accept(&self, visitor: &mut dyn crate::operators::LogicalOperatorVisitor) {
        visitor.visit_project(self);
    }
    fn keyword(&self) -> &'static str {
        "Project"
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
            return Err(Error::internal("Project received an invalid input count"));
        }
        self.input = inputs[0];
        Ok(())
    }

    fn validate(&self, plan: &crate::plan::Plan, reference: NodeRef) -> Result<()> {
        let Self { exprs, names, .. } = *self;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", self.keyword())))
        };

        let count = plan.checked_expr_list(exprs, reference)?.len();
        let end = names.start as usize + names.len as usize;
        if end > plan.name_count() {
            return fail("names a name run that is not in the pool");
        }
        if plan.name_list(names).len() != count {
            return fail("has a different number of names and expressions");
        }
        for &name in plan.name_list(names) {
            if name as usize >= plan.string_count() {
                return fail("names an output name that is not in the string table");
            }
        }

        Ok(())
    }
    fn print(&self, plan: &crate::plan::Plan, out: &mut dyn std::fmt::Write) -> std::fmt::Result {
        let Self { index, exprs, names, .. } = *self;

        write!(out, " #{index} [")?;
        for (position, &expr) in plan.expr_list(exprs).iter().enumerate() {
            if position > 0 {
                out.write_str(", ")?;
            }
            write_expr(plan, out, expr)?;
            out.write_str(" AS ")?;
            write_identifier(out, plan.string(plan.name_list(names)[position]))?;
        }
        out.write_char(']')
    }
    fn visit_expressions(
        &self,
        plan: &crate::plan::Plan,
        visit: &mut dyn FnMut(crate::plan::ExprRef, crate::plan::ExpressionScope),
    ) {
        for &expr in plan.expr_list(self.exprs) {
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
        self.exprs = crate::plan::expressions::list(plan, self.exprs, rewrite);
    }
    fn output_columns(
        &self,
        plan: &crate::plan::Plan,
    ) -> Vec<(crate::plan::ColumnBinding, brew_common::LogicalType)> {
        let Project { index, exprs, .. } = *self;
        crate::plan::schema::listed(plan, index, 0, exprs)
    }
    fn seams(&self) -> &'static [brew_common::seam::SeamId] {
        use brew_common::seam::SeamId;
        &[SeamId::ExprEval]
    }
    fn preserves_order(&self) -> bool {
        true
    }
    fn preserves_row_count(&self) -> bool {
        true
    }
    fn supports_filter_pushdown(&self) -> bool {
        true
    }
}
