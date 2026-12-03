//! The logical RecursiveCte operator.

use crate::operator::LogicalOperator;
use crate::{NodeRef, Slice, StrRef};
use brew_common::{Error, Result};

/// A `WITH RECURSIVE` definition that reads itself, run to a fixpoint.
///
/// The anchor runs once. Then the recursive side runs over the rows the round before it added,
/// and again over what that run added, until a run adds nothing. Every row any round added is
/// what this produces. With `all` unset a row that was already produced is not added again,
/// which is also what stops a cycle.
///
/// It is always the definition of a [`crate::operators::MaterializedCte`] with the same `cte`, so a read of
/// the name in the body is a [`crate::operators::CteScan`] of the finished rows the way any held definition
/// is read. A [`crate::operators::CteScan`] of that `cte` inside `recursive` reads the previous round
/// instead, which is the only place in the plan where one scan number means two sets of rows.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RecursiveCte {
    /// The query run once at the start.
    pub anchor: NodeRef,
    /// The query run once per round.
    pub recursive: NodeRef,
    /// The table index the produced columns bind against.
    pub index: u32,
    /// Which materialisation the reads inside `recursive` name.
    pub cte: u32,
    /// The name it was written with.
    pub name: StrRef,
    /// Whether a row already produced is produced again, which is `UNION ALL`.
    pub all: bool,
    /// The produced columns with their types, into the field pool.
    pub columns: Slice,
    /// Which materialisation a `recurring.` read inside `recursive` names, which is every row
    /// produced so far, as it stood when the round began.
    pub recurring: u32,
    /// The positions of the `USING KEY` columns, into the position pool, empty without one.
    ///
    /// With a key the produced rows are a table keyed on those columns. A row whose key is
    /// already there replaces the row that had it, the last one winning within a round. With
    /// `all` set the next round reads every row this one made, and without it only the rows
    /// that changed what the table holds for their key.
    pub key: Slice,
    /// The aggregates `USING KEY` names, into the field pool, each named by the aggregate it
    /// runs and typed by what it answers, empty without any.
    ///
    /// An aggregate keeps a running answer per key in the column it lands in, in place of the
    /// last row's value. Its arguments are computed by both sides as columns after the
    /// produced ones, in the order the aggregates come, so the sides are wider than `columns`.
    pub aggregates: Slice,
    /// Two positions per aggregate, into the position pool: the column its answer lands in and
    /// how many argument columns it reads.
    pub folds: Slice,
    /// How many of the rows produced the query reads, when a limit says so, see
    /// `brew_optimizer::limit`. The rounds stop once this many rows are produced, and only the
    /// first this many are kept, so a recursion that never ends on its own ends here, as it
    /// does in PostgreSQL and on the pin, which make the rows as they are read.
    pub wanted: Option<u64>,
}

impl LogicalOperator for RecursiveCte {
    fn keyword(&self) -> &'static str {
        "RecursiveCte"
    }
    fn arity(&self) -> usize {
        2
    }
    fn input(&self, position: usize) -> Option<NodeRef> {
        match position {
            0 => Some(self.anchor),
            1 => Some(self.recursive),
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
        if inputs.len() != 2 {
            return Err(Error::internal("RecursiveCte received an invalid input count"));
        }
        self.anchor = inputs[0];
        self.recursive = inputs[1];
        Ok(())
    }

    fn validate(&self, plan: &crate::Plan, reference: NodeRef) -> Result<()> {
        plan.validate_recursive_cte(self, reference)
    }
    fn format_arguments(
        &self,
        plan: &crate::Plan,
        out: &mut dyn std::fmt::Write,
    ) -> std::fmt::Result {
        crate::print::operators::recursive_cte(plan, out, self)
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
        let RecursiveCte { index, columns, .. } = *self;

        plan.field_list(columns)
            .iter()
            .enumerate()
            .map(|(position, field)| (crate::schema::binding(index, position), field.ty.clone()))
            .collect()
    }
}
