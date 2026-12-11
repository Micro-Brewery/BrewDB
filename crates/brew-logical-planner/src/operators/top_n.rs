//! The logical TopN operator.

use crate::operators::logical_operator::LogicalOperator;
use crate::plan::print::write_sort_keys;
use crate::plan::{NodeRef, Slice};
use brew_common::{Error, Result};

/// A sort with a limit over it, which never holds more rows than the limit can emit.
///
/// The same answer as a [`crate::plan::Limit`] over a [`crate::plan::Sort`] and a different amount of work.
/// A sort has to see every row before it can emit the first one, so it holds the whole input;
/// this holds the rows that could still come out and throws the rest away as it goes, which on
/// `ORDER BY x LIMIT 10` over a hundred million rows is ten rows rather than a hundred million.
///
/// `count` is not optional, because `LIMIT ALL` over a sort is a sort and there would be nothing
/// to bound. The offset is part of the node rather than left above it, since the rows that are
/// skipped still have to be found to be skipped, so what this has to keep is `count + offset`.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TopN {
    /// The input.
    pub input: NodeRef,
    /// The keys in priority order, into the sort key pool.
    pub keys: Slice,
    /// How many rows to emit.
    pub count: u64,
    /// How many rows to skip first.
    pub offset: u64,
}

impl LogicalOperator for TopN {
    fn accept(&self, visitor: &mut dyn crate::operators::LogicalOperatorVisitor) {
        visitor.visit_top_n(self);
    }
    fn keyword(&self) -> &'static str {
        "TopN"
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
        None
    }
    fn equals(&self, other: &dyn LogicalOperator) -> bool {
        other.downcast_ref::<Self>().is_some_and(|other| self == other)
    }
    fn replace_inputs(&mut self, inputs: &[NodeRef]) -> Result<()> {
        if inputs.len() != 1 {
            return Err(Error::internal("TopN received an invalid input count"));
        }
        self.input = inputs[0];
        Ok(())
    }

    fn validate(&self, plan: &crate::plan::Plan, reference: NodeRef) -> Result<()> {
        let Self { keys, .. } = *self;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", self.keyword())))
        };

        let end = keys.start as usize + keys.len as usize;
        if end > plan.sort_key_count() {
            return fail("names a sort key run that is not in the pool");
        }
        if keys.is_empty() {
            return fail("sorts on nothing");
        }
        for key in plan.sort_key_list(keys) {
            plan.checked_expr(key.expr, reference)?;
        }

        Ok(())
    }
    fn print(&self, plan: &crate::plan::Plan, out: &mut dyn std::fmt::Write) -> std::fmt::Result {
        let Self { keys, count, offset, .. } = *self;

        write!(out, " {count} offset {offset} ")?;
        write_sort_keys(plan, out, keys)
    }
    fn visit_expressions(
        &self,
        plan: &crate::plan::Plan,
        visit: &mut dyn FnMut(crate::plan::ExprRef, crate::plan::ExpressionScope),
    ) {
        for key in plan.sort_key_list(self.keys) {
            visit(key.expr, crate::plan::ExpressionScope::Scalar);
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
        self.keys = crate::plan::expressions::keys(plan, self.keys, rewrite);
    }
    fn output_columns(
        &self,
        plan: &crate::plan::Plan,
    ) -> Vec<(crate::plan::ColumnBinding, brew_common::LogicalType)> {
        let TopN { input, .. } = *self;
        crate::plan::schema::outputs(plan, input)
    }
    fn seams(&self) -> &'static [brew_common::seam::SeamId] {
        use brew_common::seam::SeamId;
        &[SeamId::TopK]
    }
}
