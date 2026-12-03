//! The logical Consistent operator.

use crate::operator::LogicalOperator;
use crate::{NodeRef, Slice};
use brew_common::{Error, Result};

/// A MIN or MAX over an acyclic chain of inner equi-joins, answered without running the join.
///
/// What it replaces is an ungrouped aggregate whose every call is a MIN or a MAX of one
/// relation's column. Neither answer changes when a row is repeated, so the extreme over the
/// joined rows is the extreme over the rows of that one relation that take part in at least one
/// joined row, and on an acyclic join those rows are found with two sweeps of semijoins over a
/// join tree and no join at all. That is Yannakakis's full reducer, and the relations, the
/// classes of columns the equalities made equal and the tree are all in the
/// [`Reducer`](crate::Reducer) this points at.
///
/// A leaf here, and the relations it reads are not its children. A node has two input slots and
/// a join of seventeen relations has seventeen inputs, and the passes that run after this one
/// have nothing to do inside it anyway: each relation is a scan with its own filter, already as
/// narrow as it is going to get. The two walks that do have to reach them, the pipeline shape
/// and the printer, read the reducer.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Consistent {
    /// The table index the produced columns bind against, which is the index of the aggregate
    /// this replaced, so nothing above it had to be rebound.
    pub index: u32,
    /// The produced columns with their types, into the field pool, one per extreme.
    pub columns: Slice,
    /// Which reducer in the plan's pool describes the relations and the tree.
    pub reducer: u32,
}

impl LogicalOperator for Consistent {
    fn keyword(&self) -> &'static str {
        "Consistent"
    }
    fn arity(&self) -> usize {
        0
    }
    fn input(&self, _position: usize) -> Option<NodeRef> {
        None
    }
    fn table_index(&self) -> Option<u32> {
        Some(self.index)
    }
    fn equals(&self, other: &dyn LogicalOperator) -> bool {
        other.downcast_ref::<Self>().is_some_and(|other| self == other)
    }
    fn replace_inputs(&mut self, inputs: &[NodeRef]) -> Result<()> {
        if !inputs.is_empty() {
            return Err(Error::internal("Consistent received an invalid input count"));
        }

        Ok(())
    }

    fn validate(&self, plan: &crate::Plan, reference: NodeRef) -> Result<()> {
        plan.validate_consistent(self, reference)
    }
    fn format_arguments(
        &self,
        plan: &crate::Plan,
        out: &mut dyn std::fmt::Write,
    ) -> std::fmt::Result {
        crate::print::operators::consistent(plan, out, self)
    }
    fn visit_expressions(
        &self,
        _plan: &crate::Plan,
        _visit: &mut dyn FnMut(crate::ExprRef, crate::ExpressionScope),
    ) {
    }
    fn rewrite_expressions(
        &mut self,
        _plan: &mut crate::Plan,
        _rewrite: &mut dyn FnMut(&mut crate::Plan, crate::ExprRef) -> crate::ExprRef,
    ) {
    }
    fn output_columns(
        &self,
        plan: &crate::Plan,
    ) -> Vec<(crate::ColumnBinding, brew_common::LogicalType)> {
        let Consistent { index, columns, .. } = *self;

        plan.field_list(columns)
            .iter()
            .enumerate()
            .map(|(position, field)| (crate::schema::binding(index, position), field.ty.clone()))
            .collect()
    }
}
