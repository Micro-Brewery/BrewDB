//! Stream each left row against the buffered right input.
mod stream;
use super::common::inputs::pair_inputs;
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties};

use brew_common::{Error, Result};
use brew_expr::{BoundSchema, ExprRef};
use brew_logical_planner::BuildSide;
use std::sync::Arc;

/// Physical unconditional cross product (`CrossProduct`).
#[derive(Debug, Clone)]
pub struct CrossProduct {
    /// Pair of `[left, right]` physical input indices.
    pub inputs: [usize; 2],
    /// Output layout.
    pub output: BoundSchema,
    /// Output properties.
    pub provided: Properties,
}

impl PhysicalOperator for CrossProduct {
    fn prepare_pair<'q>(
        &self,
        ctx: &crate::PrepareContext<'_, 'q>,
        memory: &brew_common::Memory,
    ) -> Result<super::common::BinaryStates<'q>> {
        use super::common::{BinaryStates, gather};
        let (keep, kept) = gather::Keep::new(memory);
        let cross = stream::CrossProductStream::new(ctx.input(0)?, ctx.input(1)?, kept);
        Ok(BinaryStates {
            build: Arc::new(keep),
            build_name: "Keep",
            schema: cross.schema().clone(),
            probe: crate::OperatorStates::stream(Arc::new(cross)),
        })
    }

    fn input_order(&self) -> Option<crate::InputOrder> {
        Some(crate::InputOrder::BuildProbe(BuildSide::Right))
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_cross_product(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::MultiInput
    }

    fn name(&self) -> &str {
        "CrossProduct"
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
        if BoundSchema::concat(left.output(), right.output()) != self.output {
            return Err(Error::internal("physical CrossProduct schema disagrees with its inputs"));
        }
        Ok(())
    }

    fn with_new_inputs(
        &self,
        inputs: &[usize],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let pair = pair_inputs(inputs, "CrossProduct")?;
        let left = context.input(pair[0])?;
        let right = context.input(pair[1])?;
        let mut updated = self.clone();
        updated.provided = Properties::combine(left.node.properties(), right.node.properties());
        updated.inputs = pair;
        updated.output = BoundSchema::concat(left.output(), right.output());
        Ok(Arc::new(updated))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if !roots.is_empty() {
            return Err(Error::internal("physical CrossProduct owns no expressions"));
        }
        Ok(Arc::new(self.clone()))
    }
}
