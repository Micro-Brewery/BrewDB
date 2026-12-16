//! LIMIT with ties on the ordering keys.
use super::limit::{edge, state::LimitStream};
use crate::plan::validation::single_input;
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties};
use brew_common::{Error, Result};
use brew_expr::{BoundSchema, ExpressionExecutor};
use brew_expr::{ExprRef, Slice};
use brew_logical_planner::Bound;
use std::sync::Arc;

/// Streaming limit over sorted rows preserving ties on `keys` (`FETCH FIRST n ROWS WITH TIES`).
#[derive(Debug, Clone)]
pub struct LimitTies {
    /// Child physical node.
    pub input: usize,
    /// Sort keys slice defining tie equivalence.
    pub keys: Slice,
    /// Row count bound before ties.
    pub count: Bound,
    /// Offset bound.
    pub offset: Bound,
    /// Expressions owned by this operator (key expressions and any dynamic bounds).
    pub exprs: Vec<ExprRef>,
    /// Output layout inherited from child.
    pub output: BoundSchema,
    /// Properties inherited from child.
    pub provided: Properties,
}

impl PhysicalOperator for LimitTies {
    fn execution_capabilities(&self) -> Result<crate::ExecutionCapabilities> {
        Ok(crate::ExecutionCapabilities::STREAM)
    }

    fn create_state<'q>(
        self: Arc<Self>,
        ctx: &crate::PrepareContext<'_, '_>,
    ) -> Result<crate::OperatorStates<'q>> {
        let input = ctx.input(0)?;
        let keys = self
            .exprs
            .get(..self.keys.len as usize)
            .ok_or_else(|| Error::internal("missing limit tie expressions"))?;
        let limit = LimitStream::new(
            edge(ctx.plan, self.count, input)?,
            edge(ctx.plan, self.offset, input)?,
        )
        .with_ties(ExpressionExecutor::new(ctx.plan, keys, input)?)
        .in_session(ctx.session);
        Ok(crate::OperatorStates::stream(Arc::new(limit)))
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_limit_ties(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::Streaming
    }

    fn name(&self) -> &str {
        "LimitTies"
    }

    fn inputs(&self) -> &[usize] {
        std::slice::from_ref(&self.input)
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
        let child = context.input(self.input)?;
        if child.output() != &self.output {
            return Err(Error::internal("physical LimitTies schema disagrees with its input"));
        }
        Ok(())
    }

    fn with_new_inputs(
        &self,
        inputs: &[usize],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let input = single_input(inputs)?;
        let child = context.input(input)?;
        let mut updated = self.clone();
        updated.input = input;
        updated.output = child.output().clone();
        updated.provided = child.node.properties();
        Ok(Arc::new(updated))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if roots.len() != self.exprs.len() {
            return Err(Error::internal("physical LimitTies expression rewrite changed arity"));
        }
        let mut updated = self.clone();
        let mut bounds = roots.iter().rev();
        if self.offset.read().is_some() {
            updated.offset =
                Bound::Read(*bounds.next().ok_or_else(|| Error::internal("missing offset"))?);
        }
        if self.count.read().is_some() {
            updated.count =
                Bound::Read(*bounds.next().ok_or_else(|| Error::internal("missing limit"))?);
        }
        updated.exprs = roots.to_vec();
        Ok(Arc::new(updated))
    }
}
