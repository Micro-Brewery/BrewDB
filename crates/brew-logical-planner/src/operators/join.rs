//! The logical Join operator.

use crate::operators::logical_operator::LogicalOperator;
use crate::plan::print::write_expr_list;
use crate::plan::{BuildSide, JoinKind, NodeRef, Slice};
use brew_common::{Error, LogicalType, Result};

/// A join with a condition.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Join {
    /// The left input.
    pub left: NodeRef,
    /// The right input.
    pub right: NodeRef,
    /// Which join.
    pub kind: JoinKind,
    /// The conditions, into the expression list pool, combined with `AND`. Empty is a join
    /// with no condition, which for an inner join is a cross product and for an outer join
    /// is not.
    pub conditions: Slice,
    /// Which input is gathered whole before the other one starts.
    ///
    /// The binder emits [`BuildSide::Right`] for everything, because at binding time there is
    /// nothing to choose with. `brew_optimizer`'s `sides` pass overwrites it from an estimate, and
    /// the executor honours whatever it finds here.
    pub build: BuildSide,
}

impl LogicalOperator for Join {
    fn accept(&self, visitor: &mut dyn crate::operators::LogicalOperatorVisitor) {
        visitor.visit_join(self);
    }
    fn keyword(&self) -> &'static str {
        "Join"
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
            return Err(Error::internal("Join received an invalid input count"));
        }
        self.left = inputs[0];
        self.right = inputs[1];
        Ok(())
    }

    fn validate(&self, plan: &crate::plan::Plan, reference: NodeRef) -> Result<()> {
        let Self { conditions, .. } = *self;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", self.keyword())))
        };

        for &condition in plan.checked_expr_list(conditions, reference)? {
            if *plan.expr_type(condition) != LogicalType::Boolean {
                return fail("joins on a condition that is not BOOLEAN");
            }
        }

        Ok(())
    }
    fn print(&self, plan: &crate::plan::Plan, out: &mut dyn std::fmt::Write) -> std::fmt::Result {
        let Self { kind, conditions, build, .. } = *self;

        write!(out, " {} on=", kind.keyword())?;
        write_expr_list(plan, out, conditions)?;
        // Only when it is not the side the binder emits. A flag printed on every join would
        // put the word `right` on every line of every plan in the repository to say that
        // nothing had been decided, and the reason to print it at all is that something was.
        if build != BuildSide::default() {
            write!(out, " build={}", build.keyword())?;
        }
        Ok(())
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
    fn seams(&self) -> &'static [brew_common::seam::SeamId] {
        use brew_common::seam::SeamId;
        &[SeamId::JoinBuild, SeamId::JoinFilter, SeamId::HashKey, SeamId::HashFunction]
    }
}
