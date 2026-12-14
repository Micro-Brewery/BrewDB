//! Catalog table fetch by row ordinal.
mod stream;
use crate::plan::validation::single_input;
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties, Schema};
use brew_common::{Error, Result};
use brew_expr::{ExprRef, Slice, StrRef};
use std::sync::Arc;

/// Physical late-materialization catalog-table fetch by row ordinal (`TableFetch`).
#[derive(Debug, Clone)]
pub struct TableFetch {
    /// Child physical node carrying row ordinals.
    pub input: usize,
    /// Table index introduced for fetched columns.
    pub index: u32,
    /// Target catalog name token.
    pub catalog: StrRef,
    /// Target schema name token.
    pub schema: StrRef,
    /// Target table name token.
    pub table: StrRef,
    /// Output columns slice.
    pub columns: Slice,
    /// Input expression holding the `BIGINT` row ordinal.
    pub row: ExprRef,
    /// When true, input columns are preserved ahead of the fetched columns.
    pub keep_input: bool,
    /// Owned expressions (`[row]`).
    pub exprs: Vec<ExprRef>,
    /// Output layout.
    pub output: Schema,
    /// Output properties.
    pub provided: Properties,
}

impl PhysicalOperator for TableFetch {
    fn execution_capabilities(&self) -> Result<crate::ExecutionCapabilities> {
        Ok(crate::ExecutionCapabilities::STREAM)
    }

    fn prepare_state_for_query<'q>(
        self: Arc<Self>,
        ctx: &crate::PrepareContext<'_, 'q>,
        resources: &crate::ExecutionResources<'_, 'q>,
    ) -> Result<crate::OperatorStates<'q>> {
        let plan = ctx.plan;
        let table = resources.tables.resolve_table(
            plan.string(self.catalog),
            plan.string(self.schema),
            plan.string(self.table),
        )?;
        let fetch = stream::TableFetchStream::new(
            plan,
            ctx.input(0)?,
            self.index,
            table,
            self.columns,
            self.row,
            self.keep_input,
        )?
        .in_session(ctx.session);
        Ok(crate::OperatorStates::stream(Arc::new(fetch)))
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_table_fetch(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::Streaming
    }

    fn name(&self) -> &str {
        "TableFetch"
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
        let expected = if self.keep_input {
            child.node.schema().width() + self.columns.len as usize
        } else {
            self.columns.len as usize
        };
        if self.output.width() != expected {
            return Err(Error::internal("physical TableFetch schema width disagrees with columns"));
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
            return Err(Error::internal("physical TableFetch expression rewrite changed arity"));
        }
        let mut updated = self.clone();
        updated.row = *roots.last().ok_or_else(|| Error::internal("missing fetch ordinal"))?;
        updated.exprs = roots.to_vec();
        Ok(Arc::new(updated))
    }
}
