//! The logical Window operator.

use crate::operators::logical_operator::LogicalOperator;
use crate::plan::print::{write_expr_list, write_sort_keys, write_window_frame};
use crate::plan::{NodeRef, Slice, WindowBound, WindowExpr, WindowFrame};
use brew_common::{Error, Result};

/// Window expressions that share one partition, ordering, and frame.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Window {
    /// Rows over which the windows are evaluated.
    pub input: NodeRef,
    /// The table index of the appended window result columns.
    pub index: u32,
    /// Expressions that divide the input into independent partitions.
    pub partition: Slice,
    /// The ordering within each partition.
    pub order: Slice,
    /// The complete frame shared by this compatible expression run.
    pub frame: WindowFrame,
    /// Direct [`WindowExpr`](crate::plan::WindowExpr) expressions appended to the input columns.
    pub expressions: Slice,
}

impl LogicalOperator for Window {
    fn accept(&self, visitor: &mut dyn crate::operators::LogicalOperatorVisitor) {
        visitor.visit_window(self);
    }
    fn keyword(&self) -> &'static str {
        "Window"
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
            return Err(Error::internal("Window received an invalid input count"));
        }
        self.input = inputs[0];
        Ok(())
    }

    fn validate(&self, plan: &crate::plan::Plan, reference: NodeRef) -> Result<()> {
        let Self { partition, order, frame, expressions, .. } = *self;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", self.keyword())))
        };

        plan.checked_expr_list(partition, reference)?;
        let end = order.start as usize + order.len as usize;
        if end > plan.sort_key_count() {
            return fail("names a window order run that is not in the pool");
        }
        for key in plan.sort_key_list(order) {
            plan.checked_expr(key.expr, reference)?;
        }
        for bound in [frame.start, frame.end] {
            match bound {
                WindowBound::Preceding(offset) | WindowBound::Following(offset) => {
                    plan.checked_expr(offset, reference)?;
                }
                WindowBound::UnboundedPreceding
                | WindowBound::CurrentRow
                | WindowBound::UnboundedFollowing => {}
            }
        }
        if matches!(frame.start, WindowBound::UnboundedFollowing)
            || matches!(frame.end, WindowBound::UnboundedPreceding)
        {
            return fail("has an impossible frame boundary");
        }
        let expressions = plan.checked_expr_list(expressions, reference)?;
        if expressions.is_empty() {
            return fail("has no window expressions");
        }
        for &expression in expressions {
            if !plan.is_expr::<WindowExpr>(expression) {
                return fail("has something in its expression list that is not a window function");
            }
        }

        Ok(())
    }
    fn print(&self, plan: &crate::plan::Plan, out: &mut dyn std::fmt::Write) -> std::fmt::Result {
        let Self { index, partition, order, frame, expressions, .. } = *self;

        write!(out, " #{index} partition=")?;
        write_expr_list(plan, out, partition)?;
        out.write_str(" order=")?;
        write_sort_keys(plan, out, order)?;
        out.write_str(" frame=")?;
        write_window_frame(plan, out, frame)?;
        out.write_str(" expressions=")?;
        write_expr_list(plan, out, expressions)
    }
    fn visit_expressions(
        &self,
        plan: &crate::plan::Plan,
        visit: &mut dyn FnMut(crate::plan::ExprRef, crate::plan::ExpressionScope),
    ) {
        for &expr in plan.expr_list(self.partition) {
            visit(expr, crate::plan::ExpressionScope::Scalar);
        }
        for key in plan.sort_key_list(self.order) {
            visit(key.expr, crate::plan::ExpressionScope::Scalar);
        }
        for bound in [self.frame.start, self.frame.end] {
            if let WindowBound::Preceding(expr) | WindowBound::Following(expr) = bound {
                visit(expr, crate::plan::ExpressionScope::Scalar);
            }
        }
        for &expr in plan.expr_list(self.expressions) {
            visit(expr, crate::plan::ExpressionScope::Window);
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
        self.partition = crate::plan::expressions::list(plan, self.partition, rewrite);
        self.order = crate::plan::expressions::keys(plan, self.order, rewrite);
        self.frame.start = crate::plan::expressions::window_bound(plan, self.frame.start, rewrite);
        self.frame.end = crate::plan::expressions::window_bound(plan, self.frame.end, rewrite);
        self.expressions = crate::plan::expressions::list(plan, self.expressions, rewrite);
    }
    fn output_columns(
        &self,
        plan: &crate::plan::Plan,
    ) -> Vec<(crate::plan::ColumnBinding, brew_common::LogicalType)> {
        let Window { input, index, expressions, .. } = *self;
        {
            let mut found = crate::plan::schema::outputs(plan, input);
            found.extend(crate::plan::schema::listed(plan, index, 0, expressions));
            found
        }
    }
    fn seams(&self) -> &'static [brew_common::seam::SeamId] {
        use brew_common::seam::SeamId;
        &[SeamId::Sort]
    }
}
