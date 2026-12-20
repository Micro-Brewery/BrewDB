//! The logical Consistent operator.

use crate::operators::logical_operator::LogicalOperator;
use crate::plan::print::write_schema;
use crate::plan::{NodeRef, Slice};
use brew_common::{Error, Result};

/// A MIN or MAX over an acyclic chain of inner equi-joins, answered without running the join.
///
/// What it replaces is an ungrouped aggregate whose every call is a MIN or a MAX of one
/// relation's column. Neither answer changes when a row is repeated, so the extreme over the
/// joined rows is the extreme over the rows of that one relation that take part in at least one
/// joined row, and on an acyclic join those rows are found with two sweeps of semijoins over a
/// join tree and no join at all. That is Yannakakis's full reducer, and the relations, the
/// classes of columns the equalities made equal and the tree are all in the
/// [`Reducer`](crate::plan::Reducer) this points at.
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
    fn accept(&self, visitor: &mut dyn crate::operators::LogicalOperatorVisitor) {
        visitor.visit_consistent(self);
    }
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

    fn validate(&self, plan: &crate::plan::Plan, reference: NodeRef) -> Result<()> {
        let Self { columns, reducer, .. } = *self;
        let fail = |what: &str| {
            Err(Error::internal(format!("node {reference}, which is a {}, {what}", self.keyword())))
        };

        if reducer as usize >= plan.reducer_count() {
            return fail("names a join tree that is not in the pool");
        }
        let width = plan.checked_field_list(columns, reference)?.len();
        let tree = plan.reducer(reducer);
        if tree.extremes.len() != width {
            return fail("produces a different number of columns than it has extremes");
        }
        if tree.leaves.iter().any(|leaf| leaf.input >= reference) {
            return fail("reads a relation that is not behind it");
        }
        if tree
            .extremes
            .iter()
            .filter_map(|extreme| extreme.fetch)
            .any(|name| name as usize >= plan.string_count())
        {
            return fail("fetches a column whose name is not in the table");
        }
        plan.reduction_schedule(reducer)?;

        Ok(())
    }
    fn print(&self, plan: &crate::plan::Plan, out: &mut dyn std::fmt::Write) -> std::fmt::Result {
        let Self { index, columns, reducer } = *self;

        write!(out, " #{index} ")?;
        write_schema(plan, out, columns)?;
        let reducer = plan.reducer(reducer);

        out.write_str(" keys=[")?;
        for (at, leaf) in reducer.leaves.iter().enumerate() {
            if at > 0 {
                out.write_char(' ')?;
            }
            write!(out, "{at}:")?;
            for (position, key) in leaf.keys.iter().enumerate() {
                if position > 0 {
                    out.write_char(',')?;
                }
                write!(out, "c{}@{}", key.class, key.column)?;
            }
        }
        out.write_str("] tree=[")?;
        let mut first = true;
        for (at, leaf) in reducer.leaves.iter().enumerate() {
            if let Some(edge) = leaf.parent {
                if !first {
                    out.write_char(' ')?;
                }
                first = false;
                write!(out, "{at}>{}@c{}", edge.leaf, edge.class)?;
            }
        }
        out.write_str("] extremes=[")?;
        for (position, extreme) in reducer.extremes.iter().enumerate() {
            if position > 0 {
                out.write_str(", ")?;
            }
            let name = if extreme.max { "max" } else { "min" };
            write!(out, "{name} {}@{}", extreme.leaf, extreme.column)?;
            if let Some(fetched) = extreme.fetch {
                write!(out, " of {}", plan.string(fetched))?;
            }
        }
        out.write_char(']')
    }
    fn visit_explain_inputs(&self, plan: &crate::plan::Plan, visit: &mut dyn FnMut(NodeRef)) {
        // Reducer leaves are displayed children, but are not ordinary relational inputs.
        for leaf in &plan.reducer(self.reducer).leaves {
            visit(leaf.input);
        }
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
        let Consistent { index, columns, .. } = *self;

        plan.field_list(columns)
            .iter()
            .enumerate()
            .map(|(position, field)| {
                (crate::plan::schema::binding(index, position), field.ty.clone())
            })
            .collect()
    }
}
