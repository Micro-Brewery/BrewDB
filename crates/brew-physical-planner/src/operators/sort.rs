//! Physical ordering operators (`Sort`, `TopN`).

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_expr::{ExprRef, Slice};

use crate::plan::validation::single_input;
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties, Schema};

/// Full-input pipeline-breaking sort (`ORDER BY`).
#[derive(Debug, Clone)]
pub struct Sort {
    /// Child physical node.
    pub input: usize,
    /// Sort keys slice in the owning plan's sort-key pool.
    pub keys: Slice,
    /// Sort key expressions.
    pub exprs: Vec<ExprRef>,
    /// Output layout inherited from child.
    pub output: Schema,
    /// Properties inherited from child.
    pub provided: Properties,
}

impl PhysicalOperator for Sort {
    fn execution_capabilities(&self) -> Result<crate::ExecutionCapabilities> {
        Ok(crate::ExecutionCapabilities::BREAKER)
    }

    fn prepare_state_for_query<'q>(
        self: Arc<Self>,
        ctx: &crate::PrepareContext<'_, 'q>,
        resources: &crate::ExecutionResources<'_, 'q>,
    ) -> Result<crate::OperatorStates<'q>> {
        let keys = sort_keys(ctx.plan, self.keys, &self.exprs)?;
        let (sort, output) =
            super::runtime::ordering::Sort::new(ctx.plan, ctx.input(0)?, keys, resources.memory)?;
        Ok(crate::OperatorStates::breaker(Arc::new(sort.in_session(ctx.session)), Arc::new(output)))
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_sort(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::Breaker
    }

    fn name(&self) -> &str {
        "Sort"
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
            return Err(Error::internal("physical Sort schema disagrees with its input"));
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
            return Err(Error::internal("physical Sort expression rewrite changed arity"));
        }
        let mut updated = self.clone();
        updated.exprs = roots.to_vec();
        Ok(Arc::new(updated))
    }
}

/// Bounded heap-based fused sort + limit (`ORDER BY ... LIMIT n OFFSET m`).
#[derive(Debug, Clone)]
pub struct TopN {
    /// Child physical node.
    pub input: usize,
    /// Sort keys slice in the owning plan's sort-key pool.
    pub keys: Slice,
    /// Number of rows to emit.
    pub count: u64,
    /// Number of leading rows to skip.
    pub offset: u64,
    /// Sort key expressions.
    pub exprs: Vec<ExprRef>,
    /// Output layout inherited from child.
    pub output: Schema,
    /// Properties inherited from child.
    pub provided: Properties,
}

impl PhysicalOperator for TopN {
    fn execution_capabilities(&self) -> Result<crate::ExecutionCapabilities> {
        Ok(crate::ExecutionCapabilities::BREAKER)
    }

    fn prepare_state_for_query<'q>(
        self: Arc<Self>,
        ctx: &crate::PrepareContext<'_, 'q>,
        resources: &crate::ExecutionResources<'_, 'q>,
    ) -> Result<crate::OperatorStates<'q>> {
        let keys = sort_keys(ctx.plan, self.keys, &self.exprs)?;
        let (mut top, output) = super::runtime::topn::TopN::new(
            ctx.plan,
            ctx.input(0)?,
            keys,
            self.count,
            self.offset,
            resources.memory,
        )?;
        if let Some(cutoff) = &resources.cutoff {
            top = top.telling(Arc::clone(cutoff));
        }
        Ok(crate::OperatorStates::breaker(Arc::new(top.in_session(ctx.session)), Arc::new(output)))
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_top_n(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::Breaker
    }

    fn name(&self) -> &str {
        "TopN"
    }

    fn explain_detail(&self) -> Option<String> {
        Some(format!("limit={}, offset={}", self.count, self.offset))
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
            return Err(Error::internal("physical TopN schema disagrees with its input"));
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
            return Err(Error::internal("physical TopN expression rewrite changed arity"));
        }
        let mut updated = self.clone();
        updated.exprs = roots.to_vec();
        Ok(Arc::new(updated))
    }
}

fn sort_keys(
    plan: &brew_logical_planner::Plan,
    keys: Slice,
    exprs: &[ExprRef],
) -> Result<Vec<brew_logical_planner::SortKey>> {
    let mut keys = plan.sort_key_list(keys).to_vec();
    if keys.len() != exprs.len() {
        return Err(Error::internal("sort expression count disagrees with key count"));
    }
    for (key, &expr) in keys.iter_mut().zip(exprs) {
        key.expr = expr;
    }
    Ok(keys)
}
