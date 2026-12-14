//! Physical row-limit operators (`Limit`, `LimitPercent`, `LimitTies`).

use std::sync::Arc;

use super::limit_state::{Edge, Limit as LimitState};
use super::percent::{LimitPercent as PercentState, Portion};
use crate::Prepared;
use brew_common::{Error, Result};
use brew_expr::{ExprRef, Slice};
use brew_logical_planner::{Bound, Plan, Share};

use crate::plan::validation::single_input;
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties, Schema};

/// Streaming row-count limit and offset.
#[derive(Debug, Clone)]
pub struct Limit {
    /// Child physical node.
    pub input: usize,
    /// Row count bound (fixed or dynamic column).
    pub count: Bound,
    /// Offset bound (fixed or dynamic column).
    pub offset: Bound,
    /// Dynamic bound expressions owned by this operator.
    pub exprs: Vec<ExprRef>,
    /// Output layout inherited from child.
    pub output: Schema,
    /// Properties inherited from child.
    pub provided: Properties,
}

impl PhysicalOperator for Limit {
    fn execution_capabilities(&self) -> Result<crate::ExecutionCapabilities> {
        Ok(crate::ExecutionCapabilities::STREAM)
    }

    fn create_state<'q>(
        self: Arc<Self>,
        ctx: &crate::PrepareContext<'_, '_>,
    ) -> Result<crate::OperatorStates<'q>> {
        let input = ctx.input(0)?;
        let limit = LimitState::new(
            edge(ctx.plan, self.count, input)?,
            edge(ctx.plan, self.offset, input)?,
        )
        .in_session(ctx.session);
        Ok(crate::OperatorStates::stream(Arc::new(limit)))
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_limit(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::Streaming
    }

    fn name(&self) -> &str {
        "Limit"
    }

    fn inputs(&self) -> &[usize] {
        std::slice::from_ref(&self.input)
    }

    fn schema(&self) -> &Schema {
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
            return Err(Error::internal("physical Limit schema disagrees with its input"));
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
            return Err(Error::internal("physical Limit expression rewrite changed arity"));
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
    pub output: Schema,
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
        let (sink, output) = PercentState::new(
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

    fn schema(&self) -> &Schema {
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
            return Err(Error::internal("physical LimitPercent schema disagrees with its input"));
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
            return Err(Error::internal("physical LimitPercent expression rewrite changed arity"));
        }
        let mut updated = self.clone();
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
        Ok(Arc::new(updated))
    }
}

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
    pub output: Schema,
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
        let limit = LimitState::new(
            edge(ctx.plan, self.count, input)?,
            edge(ctx.plan, self.offset, input)?,
        )
        .with_ties(Prepared::new(ctx.plan, keys, input)?)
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

    fn schema(&self) -> &Schema {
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
/// One end of a limit, ready to run.
///
/// A number the binder worked out comes over as it is. One it could not is an expression over the
/// limit's own input, because the binder put the value in a column of every row that reaches here,
/// and it is compiled now so that the first chunk has nothing to do but evaluate it.
fn edge(plan: &Plan, bound: Bound, input: &Schema) -> Result<Edge> {
    Ok(match bound {
        Bound::All => Edge::All,
        Bound::Rows(rows) => Edge::Rows(rows),
        Bound::Read(expr) => Edge::Read(Box::new(Prepared::one(plan, expr, input)?)),
    })
}

/// The share of a limit written as a percentage, ready to run, and the same rule as [`edge`].
fn portion(plan: &Plan, share: Share, input: &Schema) -> Result<Portion> {
    Ok(match share {
        Share::Percent(percent) => Portion::Percent(percent),
        Share::Read(expr) => Portion::Read(Box::new(Prepared::one(plan, expr, input)?)),
    })
}

impl Limit {
    /// Upper bound on the groups needed by a literal LIMIT directly above an aggregate.
    #[must_use]
    pub fn group_bound(&self) -> Option<usize> {
        let rows = self.count.rows()?.checked_add(self.offset.rows()?)?;
        usize::try_from(rows).ok()
    }
}
