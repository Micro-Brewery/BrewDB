//! The logical TopN operator.

use crate::operator::LogicalOperator;
use crate::print::write_sort_keys;
use crate::{NodeRef, Slice};
use brew_common::{Error, Result};

/// A sort with a limit over it, which never holds more rows than the limit can emit.
///
/// The same answer as a [`crate::Limit`] over a [`crate::Sort`] and a different amount of work.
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

    fn validate(&self, plan: &crate::Plan, reference: NodeRef) -> Result<()> {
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
    fn format_arguments(
        &self,
        plan: &crate::Plan,
        out: &mut dyn std::fmt::Write,
    ) -> std::fmt::Result {
        let Self { keys, count, offset, .. } = *self;

        write!(out, " {count} offset {offset} ")?;
        write_sort_keys(plan, out, keys)
    }
    fn visit_expressions(
        &self,
        plan: &crate::Plan,
        visit: &mut dyn FnMut(crate::ExprRef, crate::ExpressionScope),
    ) {
        for key in plan.sort_key_list(self.keys) {
            visit(key.expr, crate::ExpressionScope::Scalar);
        }
    }
    fn rewrite_expressions(
        &mut self,
        plan: &mut crate::Plan,
        rewrite: &mut dyn FnMut(&mut crate::Plan, crate::ExprRef) -> crate::ExprRef,
    ) {
        self.keys = crate::expressions::keys(plan, self.keys, rewrite);
    }
    fn output_columns(
        &self,
        plan: &crate::Plan,
    ) -> Vec<(crate::ColumnBinding, brew_common::LogicalType)> {
        let TopN { input, .. } = *self;
        crate::schema::outputs(plan, input)
    }
    fn seams(&self) -> &'static [brew_seam::SeamId] {
        use brew_seam::SeamId;
        &[SeamId::TopK]
    }
}
