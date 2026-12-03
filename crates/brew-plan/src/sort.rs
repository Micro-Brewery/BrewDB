//! The logical Sort operator.

use crate::operator::LogicalOperator;
use crate::print::write_sort_keys;
use crate::{NodeRef, Slice};
use brew_common::{Error, Result};

/// An ordering.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Sort {
    /// The input.
    pub input: NodeRef,
    /// The keys in priority order, into the sort key pool.
    pub keys: Slice,
}

impl LogicalOperator for Sort {
    fn keyword(&self) -> &'static str {
        "Sort"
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
            return Err(Error::internal("Sort received an invalid input count"));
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
        let Self { keys, .. } = *self;

        out.write_char(' ')?;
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
        let Sort { input, .. } = *self;
        crate::schema::outputs(plan, input)
    }
    fn seams(&self) -> &'static [brew_seam::SeamId] {
        use brew_seam::SeamId;
        &[SeamId::Sort]
    }
}
