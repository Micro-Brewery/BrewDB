//! Limit and offset, with shared boundary evaluation for ties and percentages.
pub(super) mod state;
use crate::plan::validation::single_input;
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties};
use brew_common::{Error, Result};
use brew_expr::ExpressionExecutor;
use brew_expr::{BoundSchema, ExprRef};
use brew_logical_planner::{Bound, Plan};
use state::{Edge, LimitStream};
use std::sync::Arc;

/// Streaming row count and offset.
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
    pub output: BoundSchema,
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
        let limit = LimitStream::new(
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
            return Err(Error::internal("physical Limit schema disagrees with its input"));
        }
        validate_bounds(context, child.output(), &self.exprs, self.count.read(), self.offset)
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
            return Err(Error::internal("physical Limit expression rewrite changed arity"));
        }
        let mut updated = self.clone();
        check_bound_types(context, &self.exprs, roots)?;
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
        updated.validate(context)?;
        Ok(Arc::new(updated))
    }
}

/// One end of a limit, ready to run.
///
/// A number the binder worked out comes over as it is. One it could not is an expression over the
/// limit's own input, because the binder put the value in a column of every row that reaches here,
/// and it is compiled now so that the first chunk has nothing to do but evaluate it.
pub(super) fn edge(plan: &Plan, bound: Bound, input: &BoundSchema) -> Result<Edge> {
    Ok(match bound {
        Bound::All => Edge::All,
        Bound::Rows(rows) => Edge::Rows(rows),
        Bound::Read(expr) => Edge::Read(Box::new(ExpressionExecutor::one(plan, expr, input)?)),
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

/// The binder accepts castable expressions (including strings and volatile calls).
/// Preserve the bound types and leave conversion and range checks to the existing executor.
pub(super) fn validate_bounds(
    context: &OperatorContext<'_>,
    input: &BoundSchema,
    roots: &[ExprRef],
    count: Option<ExprRef>,
    offset: Bound,
) -> Result<()> {
    if offset == Bound::All || !count.into_iter().chain(offset.read()).eq(roots.iter().copied()) {
        return Err(Error::internal("physical limit expressions disagree with its bounds"));
    }
    context.expressions.bind(roots, input)?;
    Ok(())
}

pub(super) fn check_bound_types(
    context: &OperatorContext<'_>,
    old: &[ExprRef],
    new: &[ExprRef],
) -> Result<()> {
    if old.len() != new.len()
        || old
            .iter()
            .zip(new)
            .any(|(&a, &b)| context.expressions.expr_type(a) != context.expressions.expr_type(b))
    {
        return Err(Error::internal("physical limit rewrite changed bound types"));
    }
    Ok(())
}
