//! Percentage limits.
mod sink;
use super::limit::edge;
use crate::plan::validation::single_input;
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties};
use brew_common::{Error, Result};
use brew_expr::ExpressionExecutor;
use brew_expr::{BoundSchema, ExprRef};
use brew_logical_planner::{Bound, Plan, Share};
use sink::{LimitPercentSink, Portion};
use std::sync::Arc;

/// Pipeline-breaking percentage limit (`LIMIT p PERCENT`).
#[derive(Debug, Clone)]
pub struct LimitPercent {
    /// Child physical node.
    pub input: usize,
    /// Share of input rows to keep (`0..=100`).
    pub percent: Share,
    /// Offset bound.
    pub offset: Bound,
    /// Dynamic bound/share expressions owned by this operator.
    pub exprs: Vec<ExprRef>,
    /// Output layout inherited from child.
    pub output: BoundSchema,
    /// Properties inherited from child.
    pub provided: Properties,
}

impl PhysicalOperator for LimitPercent {
    fn execution_capabilities(&self) -> Result<crate::ExecutionCapabilities> {
        Ok(crate::ExecutionCapabilities::BREAKER)
    }

    fn prepare_state_for_query<'q>(
        self: Arc<Self>,
        ctx: &crate::PrepareContext<'_, 'q>,
        resources: &crate::ExecutionResources<'_, 'q>,
    ) -> Result<crate::OperatorStates<'q>> {
        let input = ctx.input(0)?;
        let (sink, output) = LimitPercentSink::new(
            portion(ctx.plan, self.percent, input)?,
            edge(ctx.plan, self.offset, input)?,
            resources.memory,
            ctx.session,
        );
        Ok(crate::OperatorStates::breaker(Arc::new(sink), Arc::new(output)))
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_limit_percent(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::Breaker
    }

    fn name(&self) -> &str {
        "LimitPercent"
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
        if child.output() != &self.output || self.provided != child.node.properties() {
            return Err(Error::internal("physical LimitPercent schema disagrees with its input"));
        }
        if let Share::Percent(percent) = self.percent
            && !(0.0..=100.0).contains(&percent)
        {
            return Err(Error::internal("invalid physical limit percentage"));
        }
        super::limit::validate_bounds(
            context,
            child.output(),
            &self.exprs,
            self.percent.read(),
            self.offset,
        )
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
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if roots.len() != self.exprs.len() {
            return Err(Error::internal("physical LimitPercent expression rewrite changed arity"));
        }
        let mut updated = self.clone();
        super::limit::check_bound_types(context, &self.exprs, roots)?;
        let mut bounds = roots.iter().rev();
        if self.offset.read().is_some() {
            updated.offset =
                Bound::Read(*bounds.next().ok_or_else(|| Error::internal("missing offset"))?);
        }
        if self.percent.read().is_some() {
            updated.percent =
                Share::Read(*bounds.next().ok_or_else(|| Error::internal("missing limit"))?);
        }
        updated.exprs = roots.to_vec();
        updated.validate(context)?;
        Ok(Arc::new(updated))
    }
}

/// The share of a limit written as a percentage, ready to run, and the same rule as [`edge`].
fn portion(plan: &Plan, share: Share, input: &BoundSchema) -> Result<Portion> {
    Ok(match share {
        Share::Percent(percent) => Portion::Percent(percent),
        Share::Read(expr) => Portion::Read(Box::new(ExpressionExecutor::one(plan, expr, input)?)),
    })
}
