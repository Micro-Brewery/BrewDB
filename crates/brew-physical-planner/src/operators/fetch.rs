//! Physical late-materialization fetch operators (`Fetch`, `TableFetch`).

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_expr::{ExprRef, Slice, StrRef};

use crate::plan::validation::single_input;
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties, Schema};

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
        updated.exprs = roots.to_vec();
        Ok(Arc::new(updated))
    }
}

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
        updated.exprs = roots.to_vec();
        Ok(Arc::new(updated))
    }
}
