//! The logical RecursiveCte operator.

use crate::operators::logical_operator::LogicalOperator;
use crate::plan::print::{write_identifier, write_schema};
use crate::plan::{NodeRef, Slice, StrRef};
use brew_common::{Error, Result};

/// A `WITH RECURSIVE` definition that reads itself, run to a fixpoint.
///
/// The anchor runs once. Then the recursive side runs over the rows the round before it added,
/// and again over what that run added, until a run adds nothing. Every row any round added is
/// what this produces. With `all` unset a row that was already produced is not added again,
/// which is also what stops a cycle.
///
/// It is always the definition of a [`crate::plan::MaterializedCte`] with the same `cte`, so a read of
/// the name in the body is a [`crate::plan::CteScan`] of the finished rows the way any held definition
/// is read. A [`crate::plan::CteScan`] of that `cte` inside `recursive` reads the previous round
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
    fn accept(&self, visitor: &mut dyn crate::operators::LogicalOperatorVisitor) {
        visitor.visit_recursive_cte(self);
    }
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

    fn validate(&self, plan: &crate::plan::Plan, reference: NodeRef) -> Result<()> {
        let Self { name, columns, key, aggregates, folds, .. } = *self;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", self.keyword())))
        };

        if name as usize >= plan.string_count() {
            return fail("names a string that is not in the table");
        }
        let width = plan.checked_field_list(columns, reference)?.len();
        let calls = plan.checked_field_list(aggregates, reference)?.len();
        for run in [key, folds] {
            if run.start as usize + run.len as usize > plan.position_count() {
                return fail("names a position run that is not in the pool");
            }
        }
        if plan.position_list(key).iter().any(|&at| at as usize >= width) {
            return fail("keys on a column it does not have");
        }
        let folds = plan.position_list(folds);
        if folds.len() != 2 * calls {
            return fail("has a different number of aggregates than folds");
        }
        if folds.chunks(2).any(|fold| fold[0] as usize >= width) {
            return fail("folds into a column it does not have");
        }

        Ok(())
    }
    fn print(&self, plan: &crate::plan::Plan, out: &mut dyn std::fmt::Write) -> std::fmt::Result {
        let Self {
            index, cte, name, all, columns, recurring, key, aggregates, folds, wanted, ..
        } = *self;

        out.write_char(' ')?;
        write_identifier(out, plan.string(name))?;
        let quantifier = if all { "ALL" } else { "DISTINCT" };
        write!(out, " @{cte} @{recurring} {quantifier} ")?;
        if !key.is_empty() {
            let positions: Vec<String> =
                plan.position_list(key).iter().map(u32::to_string).collect();
            write!(out, "KEY ({}) ", positions.join(", "))?;
        }
        if !aggregates.is_empty() {
            out.write_str("FOLD (")?;
            let calls = plan.field_list(aggregates);
            for (at, (call, fold)) in
                calls.iter().zip(plan.position_list(folds).chunks(2)).enumerate()
            {
                if at > 0 {
                    out.write_str(", ")?;
                }
                write!(out, "{} ", fold[0])?;
                write_identifier(out, &call.name)?;
                write!(out, " {} {}", fold[1], call.ty)?;
            }
            out.write_str(") ")?;
        }
        if let Some(wanted) = wanted {
            write!(out, "WANTED {wanted} ")?;
        }
        write!(out, "#{index} ")?;
        write_schema(plan, out, columns)
    }
    fn visit_expressions(
        &self,
        _plan: &crate::plan::Plan,
        _visit: &mut dyn FnMut(crate::plan::ExprRef, crate::plan::ExpressionScope),
    ) {
    }
    fn rewrite_expressions(
        &mut self,
        _plan: &mut crate::plan::Plan,
        _rewrite: &mut dyn FnMut(
            &mut crate::plan::Plan,
            crate::plan::ExprRef,
        ) -> crate::plan::ExprRef,
    ) {
    }
    fn output_columns(
        &self,
        plan: &crate::plan::Plan,
    ) -> Vec<(crate::plan::ColumnBinding, brew_common::LogicalType)> {
        let RecursiveCte { index, columns, .. } = *self;

        plan.field_list(columns)
            .iter()
            .enumerate()
            .map(|(position, field)| {
                (crate::plan::schema::binding(index, position), field.ty.clone())
            })
            .collect()
    }
}
