//! The logical Aggregate operator.

use crate::operators::logical_operator::LogicalOperator;
use crate::plan::print::write_expr_list;
use crate::plan::{AggregateExpr, NodeRef, Slice};
use brew_common::{Error, Result};

/// A grouped or ungrouped aggregation.
///
/// The output is the group expressions followed by the aggregates, in that order, and that is
/// what a binding into `index` means. An ungrouped aggregate has an empty `groups` and still
/// produces exactly one row, including over an empty input.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Aggregate {
    /// The input.
    pub input: NodeRef,
    /// The table index the produced columns bind against.
    pub index: u32,
    /// The group expressions, into the expression list pool.
    pub groups: Slice,
    /// The aggregate expressions, into the expression list pool. Every element is an
    /// [`AggregateExpr`](crate::plan::AggregateExpr) and this is the only place one may appear.
    pub aggregates: Slice,
}

impl LogicalOperator for Aggregate {
    fn accept(&self, visitor: &mut dyn crate::operators::LogicalOperatorVisitor) {
        visitor.visit_aggregate(self);
    }
    fn keyword(&self) -> &'static str {
        "Aggregate"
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
            return Err(Error::internal("Aggregate received an invalid input count"));
        }
        self.input = inputs[0];
        Ok(())
    }

    fn validate(&self, plan: &crate::plan::Plan, reference: NodeRef) -> Result<()> {
        let Self { groups, aggregates, .. } = *self;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", self.keyword())))
        };

        for &group in plan.checked_expr_list(groups, reference)? {
            if plan.is_expr::<AggregateExpr>(group) {
                return fail("groups by an aggregate");
            }
        }
        for &aggregate in plan.checked_expr_list(aggregates, reference)? {
            if !plan.is_expr::<AggregateExpr>(aggregate) {
                return fail("has something in its aggregate list that is not an aggregate");
            }
        }

        Ok(())
    }
    fn print(&self, plan: &crate::plan::Plan, out: &mut dyn std::fmt::Write) -> std::fmt::Result {
        let Self { index, groups, aggregates, .. } = *self;

        write!(out, " #{index} groups=")?;
        write_expr_list(plan, out, groups)?;
        out.write_str(" aggregates=")?;
        write_expr_list(plan, out, aggregates)
    }
    fn visit_expressions(
        &self,
        plan: &crate::plan::Plan,
        visit: &mut dyn FnMut(crate::plan::ExprRef, crate::plan::ExpressionScope),
    ) {
        for &expr in plan.expr_list(self.groups) {
            visit(expr, crate::plan::ExpressionScope::Scalar);
        }
        for &expr in plan.expr_list(self.aggregates) {
            visit(expr, crate::plan::ExpressionScope::Aggregate);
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
        self.groups = crate::plan::expressions::list(plan, self.groups, rewrite);
        self.aggregates = crate::plan::expressions::list(plan, self.aggregates, rewrite);
    }
    fn output_columns(
        &self,
        plan: &crate::plan::Plan,
    ) -> Vec<(crate::plan::ColumnBinding, brew_common::LogicalType)> {
        let Aggregate { index, groups, aggregates, .. } = *self;
        {
            let mut found = crate::plan::schema::listed(plan, index, 0, groups);
            let width = found.len();
            found.extend(crate::plan::schema::listed(plan, index, width, aggregates));
            found
        }
    }
    fn seams(&self) -> &'static [brew_common::seam::SeamId] {
        use brew_common::seam::SeamId;
        &[
            SeamId::HashKey,
            SeamId::HashFunction,
            SeamId::HashTable,
            SeamId::AggState,
            SeamId::AggParallel,
        ]
    }
}
