//! Physical set operation operator (`SetOp`: `UNION`, `EXCEPT`, `INTERSECT`).

mod sink;
mod union_all;
use std::sync::Arc;

use brew_common::{Error, Result};
use brew_expr::{BoundSchema, ExprRef};
use brew_logical_planner::SetOpKind;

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
