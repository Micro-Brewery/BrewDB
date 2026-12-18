//! Bounded ordering with a scan cutoff.
pub mod cutoff;
mod sink;
use super::common::order::sort_keys;
use crate::plan::validation::single_input;
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties};
use brew_common::{Error, Result};
use brew_expr::{BoundSchema, ExprAccess, ExprRef, Slice, SortKey};
use std::sync::Arc;

/// Bounded heap-based fused sort + limit (`ORDER BY ... LIMIT n OFFSET m`).
#[derive(Debug, Clone)]
pub struct TopN {
    /// Child physical node.
    pub input: usize,
    /// Original ordering options. Use [`Self::effective_keys`] to evaluate the order.
    pub keys: Slice,
    /// Number of rows to emit.
    pub count: u64,
    /// Number of leading rows to skip.
    pub offset: u64,
    /// Sort key expressions.
    pub exprs: Vec<ExprRef>,
    /// Output layout inherited from child.
    pub output: BoundSchema,
    /// Properties inherited from child.
    pub provided: Properties,
}

impl TopN {
    /// Pair the current physical roots with the original ordering options.
    ///
    /// # Errors
    /// Reject a different number of roots and ordering options.
    pub fn effective_keys<'a>(
        &'a self,
        source: &'a dyn ExprAccess,
    ) -> Result<impl ExactSizeIterator<Item = SortKey> + 'a> {
        sort_keys(source, self.keys, &self.exprs)
    }

    /// Logical cutoff and count pruning are valid only for the order they were derived from.
    #[must_use]
    pub fn logical_keys(&self, source: &dyn ExprAccess) -> Option<Slice> {
        source
            .sort_key_list(self.keys)
            .iter()
            .map(|key| key.expr)
            .eq(self.exprs.iter().copied())
            .then_some(self.keys)
    }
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
        let keys = self.effective_keys(ctx.plan)?.collect();
        let (mut top, output) = sink::TopNSink::new(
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
            return Err(Error::internal("physical TopN schema disagrees with its input"));
        }
        if self.keys.len as usize != self.exprs.len() {
            return Err(Error::internal("sort expression count disagrees with key count"));
        }
        context.expressions.bind(&self.exprs, child.output())?;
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
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if roots.len() != self.exprs.len() {
            return Err(Error::internal("physical TopN expression rewrite changed arity"));
        }
        let mut updated = self.clone();
        updated.exprs = roots.to_vec();
        updated.validate(context)?;
        Ok(Arc::new(updated))
    }
}
