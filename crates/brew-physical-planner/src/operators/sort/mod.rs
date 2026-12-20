//! Full sort with memory-bounded runs and a merge source.
use super::common::order::sort_keys;

mod normal;
mod runs;
mod sink;
mod source;
use std::sync::Arc;

use brew_common::{Error, Result};
use brew_expr::{BoundSchema, ExprAccess, ExprRef, Slice, SortKey};

use crate::plan::validation::single_input;
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties};

/// Full-input pipeline-breaking sort (`ORDER BY`).
#[derive(Debug, Clone)]
pub struct Sort {
    /// Child physical node.
    pub input: usize,
    /// Original ordering options. Use [`Self::effective_keys`] to evaluate the order.
    pub keys: Slice,
    /// Sort key expressions.
    pub exprs: Vec<ExprRef>,
    /// Output layout inherited from child.
    pub output: BoundSchema,
    /// Properties inherited from child.
    pub provided: Properties,
}

impl Sort {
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
        let keys = self.effective_keys(ctx.plan)?.collect();
        let (sort, output) = sink::SortSink::new(
            ctx.plan,
            ctx.input(0)?,
            keys,
            resources.memory,
            resources.counters.cloned(),
        )?;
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
            return Err(Error::internal("physical Sort schema disagrees with its input"));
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
            return Err(Error::internal("physical Sort expression rewrite changed arity"));
        }
        let mut updated = self.clone();
        updated.exprs = roots.to_vec();
        updated.validate(context)?;
        Ok(Arc::new(updated))
    }
}
