//! Correlated join placeholder rejected before execution.
use super::common::inputs::{join_output, pair_inputs};
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties};
use brew_common::{Error, Result};
use brew_expr::{BoundSchema, ExprRef, Slice};
use brew_logical_planner::JoinKind;
use std::sync::Arc;

/// Physical representation of an unlowered `DependentJoin` (rejected at execution if unnesting was
/// disabled, matching DuckDB).
#[derive(Debug, Clone)]
pub struct DependentJoin {
    /// Pair of `[left, right]` physical input indices.
    pub inputs: [usize; 2],
    /// Join kind.
    pub kind: JoinKind,
    /// Condition expressions slice.
    pub conditions: Slice,
    /// Condition expressions.
    pub exprs: Vec<ExprRef>,
    /// Output layout.
    pub output: BoundSchema,
    /// Output properties.
    pub provided: Properties,
}

impl PhysicalOperator for DependentJoin {
    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_dependent_join(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::MultiInput
    }

    fn name(&self) -> &str {
        "DependentJoin"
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
        &self.exprs
    }

    fn validate(&self, context: &OperatorContext<'_>) -> Result<()> {
        let left = context.input(self.inputs[0])?;
        let right = context.input(self.inputs[1])?;
        let expected = join_output(self.kind, left.output(), right.output());
        if self.provided != Properties::combine(left.node.properties(), right.node.properties()) {
            return Err(Error::internal("physical properties disagree with inputs"));
        }
        if expected != self.output {
            return Err(Error::internal("physical DependentJoin schema disagrees with its inputs"));
        }
        Ok(())
    }

    fn with_new_inputs(
        &self,
        inputs: &[usize],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let pair = pair_inputs(inputs, "DependentJoin")?;
        let left = context.input(pair[0])?;
        let right = context.input(pair[1])?;
        let mut updated = self.clone();
        updated.provided = Properties::combine(left.node.properties(), right.node.properties());
        updated.inputs = pair;
        updated.output = join_output(self.kind, left.output(), right.output());
        Ok(Arc::new(updated))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if roots.len() != self.exprs.len() {
            return Err(Error::internal("physical DependentJoin expression rewrite changed arity"));
        }
        if roots != self.exprs {
            return Err(Error::not_implemented(
                "physical DependentJoin expression rewrite requires replanning",
            ));
        }
        Ok(Arc::new(self.clone()))
    }
}
