//! The logical LinkJoin operator.

use crate::operators::logical_operator::LogicalOperator;
use crate::plan::print::{write_expr, write_expr_list};
use crate::plan::{ExprRef, JoinKind, NodeRef, Slice};
use brew_common::{Error, LogicalType, Result};

/// A join answered by reading a stored forward link rather than by building a hash table.
///
/// docs/specs/graph/05-execution.md section 5.2. The condition is `child.fk = parent.pk` for a
/// declared relationship whose forward link is stored, and the child side reaches the join
/// with its row id intact. Where a [`crate::plan::Join`] builds one side and probes it with the
/// other, this reads one link value beside the child's own columns and emits the parent's
/// projected columns as gathers into the parent's column vectors. There is no build side,
/// no hash table, no probe and no materialization of the parent per child row.
///
/// It is a node of its own rather than a flag on [`crate::plan::Join`] because the two are different
/// operators with different shapes: this one has a driving side and no gathered side, so the
/// pipeline under it is one pipeline rather than two, and a reader of an explain output that
/// saw `Join` with a flag would have to know the flag to know what ran.
///
/// Nothing produces this unless the graph sections are on. Section 3.1 says deleting every
/// graph section from a file must change no answer, only the time, so every plan holding one
/// of these is a plan the optimizer could have written as a [`crate::plan::Join`] over the same two
/// inputs, and the rule that rewrites it says so by construction.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LinkJoin {
    /// The child input, whose rows carry the row id the link is indexed by.
    pub child: NodeRef,
    /// The parent input.
    ///
    /// Never scanned as a pipeline. It is here so that the column bindings above this node
    /// keep naming the scan they named, so that the projection pushdown pass can still see
    /// which of the parent's columns are wanted, and so that dropping back to a hash join is
    /// a change of node rather than a re-plan.
    pub parent: NodeRef,
    /// Inner, left, semi or anti. Section 5.2 handles no others: right and full need the
    /// parent rows nothing pointed at, which is the backward direction.
    pub kind: JoinKind,
    /// The join condition, into the expression list pool. One equality per key column, which
    /// is one or two, and is what makes this shape recognizable at all.
    pub conditions: Slice,
    /// The child column holding the row id the link is indexed by, which has to be `BIGINT`.
    ///
    /// Named here rather than looked for by the builder, the same way [`crate::plan::Fetch`] names
    /// its ordinal. The rule that writes this node is the one thing that has proved the row id
    /// survives to here, by way of [`crate::plan::rids_of`], and a builder that went looking for the
    /// column by name afterwards would be trusting a name where the rule trusted an analysis.
    ///
    /// When `keyed` is set this is the child's key instead, cast to `BIGINT`, and it may be null.
    pub rid: ExprRef,
    /// Whether the parent row is found from the child's key through the parent's key map
    /// rather than from the child's row id through a link.
    ///
    /// Only for a parent whose key map is the identity form, where the parent row of a key is
    /// the key less the smallest one. That needs no section in the child's file and no row id
    /// in the child's rows, so it answers a join over a relationship whose link was over its
    /// budget, and a join whose child rows stopped being rows of a stored table two joins ago.
    pub keyed: bool,
}

impl LogicalOperator for LinkJoin {
    fn accept(&self, visitor: &mut dyn crate::operators::LogicalOperatorVisitor) {
        visitor.visit_link_join(self);
    }
    fn keyword(&self) -> &'static str {
        "LinkJoin"
    }
    fn arity(&self) -> usize {
        2
    }
    fn input(&self, position: usize) -> Option<NodeRef> {
        match position {
            0 => Some(self.child),
            1 => Some(self.parent),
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
            return Err(Error::internal("LinkJoin received an invalid input count"));
        }
        self.child = inputs[0];
        self.parent = inputs[1];
        Ok(())
    }

    fn validate(&self, plan: &crate::plan::Plan, reference: NodeRef) -> Result<()> {
        let Self { kind, conditions, rid, .. } = *self;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", self.keyword())))
        };

        // Section 5.2's four. Right and full need the parent rows nothing pointed at,
        // which is the backward direction, and the rest are not joins over a key at all.
        if !matches!(kind, JoinKind::Inner | JoinKind::Left | JoinKind::Semi | JoinKind::Anti) {
            return fail("reads a link for a join kind a forward link cannot answer");
        }
        let conditions = plan.checked_expr_list(conditions, reference)?;
        // One, or two for a key over two columns, because the shape this node names is the
        // equalities of a declared relationship. Anything more is a filter the rewrite
        // should have left above the join, and accepting one here would mean silently
        // dropping it.
        if !(1..=2).contains(&conditions.len()) {
            return fail("reads a link for something other than a relationship's key");
        }
        for &condition in conditions {
            if *plan.expr_type(condition) != LogicalType::Boolean {
                return fail("joins on a condition that is not BOOLEAN");
            }
        }
        plan.checked_expr(rid, reference)?;
        if *plan.expr_type(rid) != LogicalType::BigInt {
            return fail("reads a link through a row id that is not BIGINT");
        }

        Ok(())
    }
    fn print(&self, plan: &crate::plan::Plan, out: &mut dyn std::fmt::Write) -> std::fmt::Result {
        let Self { kind, conditions, rid, keyed, .. } = *self;

        write!(out, " {} on=", kind.keyword())?;
        write_expr_list(plan, out, conditions)?;
        write!(out, " {}=", if keyed { "key" } else { "rid" })?;
        write_expr(plan, out, rid)
    }
    fn visit_expressions(
        &self,
        plan: &crate::plan::Plan,
        visit: &mut dyn FnMut(ExprRef, crate::plan::ExpressionScope),
    ) {
        for &expr in plan.expr_list(self.conditions) {
            visit(expr, crate::plan::ExpressionScope::Scalar);
        }
        visit(self.rid, crate::plan::ExpressionScope::Scalar);
    }
    fn rewrite_expressions(
        &mut self,
        plan: &mut crate::plan::Plan,
        rewrite: &mut dyn FnMut(&mut crate::plan::Plan, ExprRef) -> ExprRef,
    ) {
        self.conditions = crate::plan::expressions::list(plan, self.conditions, rewrite);
        self.rid = rewrite(plan, self.rid);
    }
    fn output_columns(
        &self,
        plan: &crate::plan::Plan,
    ) -> Vec<(crate::plan::ColumnBinding, LogicalType)> {
        let mut found = plan.node(self.child).output_columns(plan);
        if !matches!(self.kind, JoinKind::Semi | JoinKind::Anti) {
            found.extend(plan.node(self.parent).output_columns(plan));
        }
        found
    }
    fn seams(&self) -> &'static [brew_common::seam::SeamId] {
        use brew_common::seam::SeamId;
        &[SeamId::VectorForm]
    }
}
