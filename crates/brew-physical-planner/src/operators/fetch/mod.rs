//! File fetch by row ordinal.
mod stream;
use crate::plan::validation::single_input;
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties, Schema};
use brew_common::{Error, Result};
use brew_expr::{ExprRef, Slice};
use std::sync::Arc;

/// Physical late-materialization file fetch by row ordinal (`Fetch`).
#[derive(Debug, Clone)]
pub struct Fetch {
    /// Child physical node carrying row ordinals.
    pub input: usize,
    /// Table index introduced for fetched columns.
    pub index: u32,
    /// File path expression list slice.
    pub args: Slice,
    /// Output columns slice.
    pub columns: Slice,
    /// Input expression holding the `BIGINT` row ordinal.
    pub row: ExprRef,
    /// Owned expressions (args + row).
    pub exprs: Vec<ExprRef>,
    /// Output layout.
    pub output: Schema,
    /// Output properties.
    pub provided: Properties,
}

impl PhysicalOperator for Fetch {
    fn execution_capabilities(&self) -> Result<crate::ExecutionCapabilities> {
        Ok(crate::ExecutionCapabilities::STREAM)
    }

    fn prepare_state_for_query<'q>(
        self: Arc<Self>,
        ctx: &crate::PrepareContext<'_, 'q>,
        resources: &crate::ExecutionResources<'_, 'q>,
    ) -> Result<crate::OperatorStates<'q>> {
        let (&row, args) =
            self.exprs.split_last().ok_or_else(|| Error::internal("missing file fetch ordinal"))?;
        let mut fetch =
            stream::FetchStream::new(ctx.plan, ctx.input(0)?, self.index, args, self.columns, row)?
                .in_session(ctx.session);
        if let Some(counters) = resources.counters {
            fetch = fetch.watched(Arc::clone(counters));
        }
        Ok(crate::OperatorStates::stream(Arc::new(fetch)))
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_fetch(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::Streaming
    }

    fn name(&self) -> &str {
        "Fetch"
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
        let _ = context.input(self.input)?;
        if self.output.width() != self.columns.len as usize {
            return Err(Error::internal("physical Fetch schema width disagrees with columns"));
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
        updated.provided = child.node.properties();
        Ok(Arc::new(updated))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if roots.len() != self.exprs.len() {
            return Err(Error::internal("physical Fetch expression rewrite changed arity"));
        }
        let mut updated = self.clone();
        updated.row = *roots.last().ok_or_else(|| Error::internal("missing fetch ordinal"))?;
        updated.exprs = roots.to_vec();
        Ok(Arc::new(updated))
    }
}
