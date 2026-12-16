//! Independent cursor over a materialization or recursive delta.
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties};
use brew_common::{Error, Result};
use brew_expr::{BoundSchema, ExprRef, Slice, StrRef};
use std::sync::Arc;

/// Physical scan over a materialized or recursive CTE buffer (`CteScan`).
#[derive(Debug, Clone)]
pub struct CteScan {
    /// Table index introduced by this scan.
    pub index: u32,
    /// CTE identifier being read.
    pub cte: u32,
    /// CTE name token.
    pub name: StrRef,
    /// Output columns slice.
    pub columns: Slice,
    /// Output layout.
    pub output: BoundSchema,
    /// Output properties.
    pub provided: Properties,
}

impl PhysicalOperator for CteScan {
    fn execution_capabilities(&self) -> Result<crate::ExecutionCapabilities> {
        Ok(crate::ExecutionCapabilities::SOURCE)
    }

    fn reads_storage(&self) -> bool {
        false
    }

    fn prepare_state_for_query<'q>(
        self: Arc<Self>,
        _ctx: &crate::PrepareContext<'_, 'q>,
        resources: &crate::ExecutionResources<'_, 'q>,
    ) -> Result<crate::OperatorStates<'q>> {
        let held = resources.materialized.ok_or_else(|| {
            Error::internal("a read of a materialisation that is not being filled")
        })?;
        Ok(crate::OperatorStates::source(Arc::new(held.reader())))
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_cte_scan(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::Source
    }

    fn name(&self) -> &str {
        "CteScan"
    }

    fn inputs(&self) -> &[usize] {
        &[]
    }

    fn schema(&self) -> &BoundSchema {
        &self.output
    }

    fn properties(&self) -> Properties {
        self.provided
    }

    fn expressions(&self) -> &[ExprRef] {
        &[]
    }

    fn validate(&self, _context: &OperatorContext<'_>) -> Result<()> {
        if self.output.width() != self.columns.len as usize {
            return Err(Error::internal("physical CteScan schema width disagrees with columns"));
        }
        Ok(())
    }

    fn with_new_inputs(
        &self,
        inputs: &[usize],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if !inputs.is_empty() {
            return Err(Error::internal("physical CteScan takes no inputs"));
        }
        Ok(Arc::new(self.clone()))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if !roots.is_empty() {
            return Err(Error::internal("physical CteScan owns no expressions"));
        }
        Ok(Arc::new(self.clone()))
    }
}
