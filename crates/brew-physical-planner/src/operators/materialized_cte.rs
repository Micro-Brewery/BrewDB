//! Named materialization and its producer.
use super::Buffered;
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties};

use brew_common::{Error, Result};
use brew_expr::{BoundSchema, ExprRef, Slice, StrRef};

use std::sync::Arc;

/// Physical materialized CTE coordinator (`MaterializedCte`).
#[derive(Debug, Clone)]
pub struct MaterializedCte {
    /// Pair of `[definition, body]` physical input indices.
    pub inputs: [usize; 2],
    /// CTE name token.
    pub name: StrRef,
    /// CTE identifier matched by [`crate::CteScan`].
    pub cte: u32,
    /// Materialized column definitions slice.
    pub columns: Slice,
    /// Output layout (inherited from `body`).
    pub output: BoundSchema,
    /// Output properties.
    pub provided: Properties,
}

impl PhysicalOperator for MaterializedCte {
    fn input_order(&self) -> Option<crate::InputOrder> {
        Some(crate::InputOrder::Materialize)
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_materialized_cte(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::MultiInput
    }

    fn name(&self) -> &str {
        "MaterializedCte"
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
        let definition = context.input(self.inputs[0])?;
        let body = context.input(self.inputs[1])?;
        if self.provided
            != Properties::combine(definition.node.properties(), body.node.properties())
        {
            return Err(Error::internal("physical properties disagree with inputs"));
        }
        if body.output() != &self.output {
            return Err(Error::internal("physical MaterializedCte schema disagrees with its body"));
        }
        Ok(())
    }

    fn with_new_inputs(
        &self,
        inputs: &[usize],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let [definition, body] = *inputs else {
            return Err(Error::internal("physical MaterializedCte requires two inputs"));
        };
        let definition_node = context.input(definition)?;
        let body_node = context.input(body)?;
        let mut updated = self.clone();
        updated.provided =
            Properties::combine(definition_node.node.properties(), body_node.node.properties());
        updated.inputs = [definition, body];
        updated.output = body_node.output().clone();
        Ok(Arc::new(updated))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if !roots.is_empty() {
            return Err(Error::internal("physical MaterializedCte owns no expressions"));
        }
        Ok(Arc::new(self.clone()))
    }
}

impl MaterializedCte {
    /// Collect the definition once, keeping a separate cursor for each scan of the body.
    #[must_use]
    pub fn prepare_definition<'q>(
        &self,
        memory: &brew_common::Memory,
    ) -> (Arc<dyn brew_pipeline::GlobalSinkState + 'q>, Buffered) {
        let (sink, chunks) = super::common::gather::Keep::new(memory);
        (Arc::new(sink), chunks)
    }
}
