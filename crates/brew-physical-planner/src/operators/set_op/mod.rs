//! Physical set operation operator (`SetOp`: `UNION`, `EXCEPT`, `INTERSECT`).

mod sink;
mod union_all;
use std::sync::Arc;

use brew_common::{Error, Result};
use brew_expr::{BoundSchema, ExprRef};
use brew_logical_planner::SetOpKind;
use brew_vector::VECTOR_SIZE;

use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties};

/// Physical set operation (`UNION`, `EXCEPT`, `INTERSECT`, with optional `ALL`).
#[derive(Debug, Clone)]
pub struct SetOp {
    /// Pair of `[left, right]` physical input indices.
    pub inputs: [usize; 2],
    /// Set operation kind.
    pub kind: SetOpKind,
    /// Whether duplicates are preserved.
    pub all: bool,
    /// Table index introduced by the set operation's output.
    pub index: u32,
    /// Output layout.
    pub output: BoundSchema,
    /// Output properties.
    pub provided: Properties,
}

impl SetOp {
    // Values evaluates every cell at binding time, right before left. There is
    // no remaining expression, scan or drain to skip when a consumer stops.
    // Require one driving chunk and at most one held chunk. An unaligned
    // boundary is safe only if both sides fit in the same output chunk.
    pub(crate) fn can_stream(&self, plan: &crate::PhysicalPlan, at: usize) -> bool {
        let [Some(left), Some(right)] =
            self.inputs.map(|at| plan.operators().get(at)?.node.downcast_ref::<crate::Values>())
        else {
            return false;
        };
        let left_rows = left.rows.len as usize;
        let right_rows = right.rows.len as usize;
        self.kind == SetOpKind::Union
            && self.all
            && (1..=VECTOR_SIZE).contains(&left_rows)
            && right_rows <= VECTOR_SIZE
            && (left_rows + right_rows <= VECTOR_SIZE
                || (left_rows == VECTOR_SIZE && Self::can_resume(plan, at)))
            // Both inputs must use flat Values vectors. In particular no
            // deferred repack of a stored row may fail after the first push.
            && self.output.fields().iter().all(|field| {
                !field.ty.is_nested() && !matches!(field.ty, brew_common::LogicalType::AggregateState(_))
            })
            && BoundSchema::numbered(left.output.fields().to_vec(), self.index) == self.output
            && right.output.types() == self.output.types()
    }

    // Again borrows the first output and bypasses sparse chunk compaction.
    // A volatile projection must not run before the next filter batch if
    // the original pipeline would have held its input across morsels.
    fn can_resume(plan: &crate::PhysicalPlan, at: usize) -> bool {
        let ops = plan.operators();
        let Some(first) = ops.get(at + 1) else { return true };
        if let Some(grouped) = first.node.downcast_ref::<crate::Aggregate>() {
            return grouped.input == at;
        }

        let root = &plan.root().node;
        let project = root.downcast_ref::<crate::Project>();
        let consumer = project.map_or(root, |p| &ops[p.input].node);
        let Some(limit) = consumer.downcast_ref::<crate::Limit>() else { return false };
        if project.is_none() && limit.input == at {
            return true;
        }
        // LIMIT disables holding up to its input. With a filter or projection
        // require every nonempty result to clear Again via Done or come
        // from the resume itself. Filters can only shrink the left.
        let skips_left = limit.offset.rows().is_some_and(|n| n >= VECTOR_SIZE as u64);
        if limit.count.rows() != Some(1) && !skips_left {
            return false;
        }
        let mut input = limit.input;
        while input != at {
            let Some(filter) = ops[input].node.downcast_ref::<crate::Filter>() else {
                return false;
            };
            input = filter.input;
        }
        true
    }

    /// Bind the streaming probe selected by the physical topology.
    ///
    /// # Errors
    /// Reject changed inputs before attaching the stream to a consumer.
    pub fn prepare_stream(
        &self,
        plan: &crate::PhysicalPlan,
        at: usize,
        ctx: &crate::PrepareContext<'_, '_>,
        memory: &brew_common::Memory,
    ) -> Result<super::common::BinaryStates<'static>> {
        if at >= plan.operators().len()
            || !self.can_stream(plan, at)
            || ctx.input(0)? != plan.operators()[self.inputs[0]].output()
            || ctx.input(1)? != plan.operators()[self.inputs[1]].output()
        {
            return Err(Error::internal("UNION ALL stream requires matching VALUES inputs"));
        }
        Ok(union_all::stream(self.output.clone(), memory))
    }
}

impl PhysicalOperator for SetOp {
    fn prepare_pair<'q>(
        &self,
        ctx: &crate::PrepareContext<'_, 'q>,
        memory: &brew_common::Memory,
    ) -> Result<super::common::BinaryStates<'q>> {
        use super::common::BinaryStates;
        let schema = BoundSchema::numbered(ctx.input(0)?.fields().to_vec(), self.index);
        if self.kind == SetOpKind::Union
            && self.all
            && schema == self.output
            && ctx.input(1)?.types() == schema.types()
        {
            return Ok(union_all::prepare(schema, memory));
        }
        let gather = Arc::new(sink::SetOpInput::new(memory));
        let (sink, out) =
            sink::SetOpSink::new(schema.types(), Arc::clone(&gather), self.kind, self.all);
        Ok(BinaryStates {
            build: gather,
            build_name: "Gather",
            schema,
            probe: crate::OperatorStates::breaker(Arc::new(sink), Arc::new(out)),
        })
    }

    fn input_order(&self) -> Option<crate::InputOrder> {
        Some(crate::InputOrder::BuildProbe(crate::BuildSide::Right))
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_set_op(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::MultiInput
    }

    fn name(&self) -> &str {
        "SetOp"
    }

    fn explain_detail(&self) -> Option<String> {
        Some(if self.all {
            format!("{} ALL", self.kind.keyword())
        } else {
            self.kind.keyword().to_owned()
        })
    }

    fn inputs(&self) -> &[usize] {
        &self.inputs
    }

    fn schema(&self) -> &BoundSchema {
        &self.output
    }

    fn properties(&self) -> Properties {
        self.provided
    }

    fn expressions(&self) -> &[ExprRef] {
        &[]
    }

    fn validate(&self, context: &OperatorContext<'_>) -> Result<()> {
        let left = context.input(self.inputs[0])?;
        let right = context.input(self.inputs[1])?;
        if self.provided != Properties::combine(left.node.properties(), right.node.properties()) {
            return Err(Error::internal("physical properties disagree with inputs"));
        }
        let matches = |input: &BoundSchema| {
            input.fields().iter().map(|field| &field.ty).eq(self
                .output
                .fields()
                .iter()
                .map(|field| &field.ty))
        };
        if !matches(left.output()) || !matches(right.output()) {
            return Err(Error::internal("physical SetOp input/output types disagree"));
        }
        Ok(())
    }

    fn with_new_inputs(
        &self,
        inputs: &[usize],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let [left, right] = *inputs else {
            return Err(Error::internal("physical SetOp requires two inputs"));
        };
        let left_node = context.input(left)?;
        let right_node = context.input(right)?;
        let mut updated = self.clone();
        updated.provided =
            Properties::combine(left_node.node.properties(), right_node.node.properties());
        updated.inputs = [left, right];
        Ok(Arc::new(updated))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if !roots.is_empty() {
            return Err(Error::internal("physical SetOp owns no expressions"));
        }
        Ok(Arc::new(self.clone()))
    }
}
