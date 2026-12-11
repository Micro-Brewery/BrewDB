//! The logical DependentJoin operator.

use crate::operators::logical_operator::LogicalOperator;
use crate::plan::print::write_expr_list;
use crate::plan::{JoinKind, NodeRef, Slice};
use brew_common::{Error, LogicalType, Result};

/// A join whose right input can refer to columns produced by its left input.
///
/// Binding emits this for a correlated subquery. The unnesting pass has to replace every one
/// before execution, so the executor never evaluates the right input once per left row.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct DependentJoin {
    /// The outer input whose columns the right side may reference.
    pub left: NodeRef,
    /// The correlated input.
    pub right: NodeRef,
    /// Which result shape the subquery needs.
    pub kind: JoinKind,
    /// Conditions introduced while binding the subquery.
    pub conditions: Slice,
}

impl LogicalOperator for DependentJoin {
    fn accept(&self, visitor: &mut dyn crate::operators::LogicalOperatorVisitor) {
        visitor.visit_dependent_join(self);
    }
    fn keyword(&self) -> &'static str {
        "DependentJoin"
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
        None
    }
    fn equals(&self, other: &dyn LogicalOperator) -> bool {
        other.downcast_ref::<Self>().is_some_and(|other| self == other)
    }
    fn replace_inputs(&mut self, inputs: &[NodeRef]) -> Result<()> {
        if inputs.len() != 2 {
            return Err(Error::internal("DependentJoin received an invalid input count"));
        }
        self.left = inputs[0];
        self.right = inputs[1];
        Ok(())
    }

    fn validate(&self, plan: &crate::plan::Plan, reference: NodeRef) -> Result<()> {
        let Self { kind, conditions, .. } = *self;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", self.keyword())))
        };

        if matches!(kind, JoinKind::Right | JoinKind::Full | JoinKind::Positional) {
            return fail("has a join kind that cannot preserve an outer row dependency");
        }
        for &condition in plan.checked_expr_list(conditions, reference)? {
            if *plan.expr_type(condition) != LogicalType::Boolean {
                return fail("joins on a condition that is not BOOLEAN");
            }
        }

        Ok(())
    }
    fn print(&self, plan: &crate::plan::Plan, out: &mut dyn std::fmt::Write) -> std::fmt::Result {
        let Self { kind, conditions, .. } = *self;

        write!(out, " {} on=", kind.keyword())?;
        write_expr_list(plan, out, conditions)
    }
    fn visit_expressions(
        &self,
        plan: &crate::plan::Plan,
        visit: &mut dyn FnMut(crate::plan::ExprRef, crate::plan::ExpressionScope),
    ) {
        for &expr in plan.expr_list(self.conditions) {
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
        self.conditions = crate::plan::expressions::list(plan, self.conditions, rewrite);
    }
    fn output_columns(
        &self,
        plan: &crate::plan::Plan,
    ) -> Vec<(crate::plan::ColumnBinding, LogicalType)> {
        let mut found = plan.node(self.left).output_columns(plan);
        if !matches!(self.kind, JoinKind::Semi | JoinKind::Anti) {
            found.extend(plan.node(self.right).output_columns(plan));
        }
        found
    }
}
