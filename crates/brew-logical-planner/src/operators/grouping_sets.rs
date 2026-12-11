//! Multiple grouping sets over one input, with an explicit grouping mask.

use std::sync::Arc;

use brew_common::{Error, LogicalType, Result};

use crate::operators::logical_operator::LogicalOperator;
use crate::plan::print::write_expr_list;
use crate::plan::{AggregateExpr, ColumnBinding, ExpressionScope, NodeRef, Plan, Slice};

/// An ordered collection of grouping sets. The output is the full key layout, one BIGINT
/// grouping mask, and aggregate results. Missing keys produce typed NULL values; the mask
/// distinguishes those values from actual NULL keys. Repeated sets remain separate instances.
#[derive(Debug, Clone, PartialEq)]
pub struct GroupingSets {
    /// The relation aggregated once for all grouping sets.
    pub input: NodeRef,
    /// Binding index for the output columns.
    pub index: u32,
    /// All grouping expressions, in output order.
    pub groups: Slice,
    /// Active key positions for each grouping-set instance, including empty sets.
    pub sets: Arc<[Arc<[u32]>]>,
    /// Aggregate calls, shared semantically by all grouping-set instances.
    pub aggregates: Slice,
}

impl LogicalOperator for GroupingSets {
    fn accept(&self, visitor: &mut dyn crate::operators::LogicalOperatorVisitor) {
        visitor.visit_grouping_sets(self);
    }

    fn keyword(&self) -> &'static str {
        "GroupingSets"
    }
    fn arity(&self) -> usize {
        1
    }
    fn input(&self, position: usize) -> Option<NodeRef> {
        (position == 0).then_some(self.input)
    }
    fn table_index(&self) -> Option<u32> {
        Some(self.index)
    }
    fn equals(&self, other: &dyn LogicalOperator) -> bool {
        other.downcast_ref::<Self>().is_some_and(|other| self == other)
    }

    fn replace_inputs(&mut self, inputs: &[NodeRef]) -> Result<()> {
        let [input] = inputs else {
            return Err(Error::internal("GroupingSets requires one input"));
        };
        self.input = *input;
        Ok(())
    }

    fn validate(&self, plan: &Plan, reference: NodeRef) -> Result<()> {
        let groups = plan.checked_expr_list(self.groups, reference)?;
        let aggregates = plan.checked_expr_list(self.aggregates, reference)?;
        if self.sets.is_empty() || groups.len() > 63 {
            return Err(Error::internal("GroupingSets requires sets and at most 63 keys"));
        }
        for set in self.sets.iter() {
            let mut seen = 0u64;
            for &key in set.iter() {
                if key as usize >= groups.len() || seen & (1u64 << key) != 0 {
                    return Err(Error::internal(
                        "GroupingSets has an invalid or repeated key position",
                    ));
                }
                seen |= 1u64 << key;
            }
        }
        if groups.iter().any(|&expr| plan.is_expr::<AggregateExpr>(expr))
            || aggregates.iter().any(|&expr| !plan.is_expr::<AggregateExpr>(expr))
        {
            return Err(Error::internal(
                "GroupingSets expression scopes disagree with their layout",
            ));
        }
        Ok(())
    }

    fn print(&self, plan: &Plan, out: &mut dyn std::fmt::Write) -> std::fmt::Result {
        write!(out, " #{} groups=", self.index)?;
        write_expr_list(plan, out, self.groups)?;
        out.write_str(" sets=[")?;
        for (position, set) in self.sets.iter().enumerate() {
            if position > 0 {
                out.write_str(", ")?;
            }
            write!(out, "{set:?}")?;
        }
        out.write_str("] aggregates=")?;
        write_expr_list(plan, out, self.aggregates)
    }

    fn visit_expressions(
        &self,
        plan: &Plan,
        visit: &mut dyn FnMut(crate::plan::ExprRef, ExpressionScope),
    ) {
        for &group in plan.expr_list(self.groups) {
            visit(group, ExpressionScope::Scalar);
        }
        for &aggregate in plan.expr_list(self.aggregates) {
            visit(aggregate, ExpressionScope::Aggregate);
        }
    }

    fn rewrite_expressions(
        &mut self,
        plan: &mut Plan,
        rewrite: &mut dyn FnMut(&mut Plan, crate::plan::ExprRef) -> crate::plan::ExprRef,
    ) {
        self.groups = crate::plan::expressions::list(plan, self.groups, rewrite);
        self.aggregates = crate::plan::expressions::list(plan, self.aggregates, rewrite);
    }

    fn output_columns(&self, plan: &Plan) -> Vec<(ColumnBinding, LogicalType)> {
        let mut columns = crate::plan::schema::listed(plan, self.index, 0, self.groups);
        let mask = columns.len();
        columns.push((ColumnBinding::new(self.index, mask as u32), LogicalType::BigInt));
        columns.extend(crate::plan::schema::listed(plan, self.index, mask + 1, self.aggregates));
        columns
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
