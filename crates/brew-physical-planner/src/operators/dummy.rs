//! Single-row empty-schema physical source (`Dummy`).

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_expr::{BoundSchema, ExprRef};

use crate::{Boundedness, OperatorContext, PhysicalOperator, PhysicalRole, Properties};

/// Physical single-row, zero-column source backing constant projections such as `SELECT 1`.
#[derive(Debug, Clone)]
pub struct Dummy {
    /// Empty output schema.
    pub output: BoundSchema,
    /// Finite row-count proof (always exactly one row).
    pub provided: Properties,
}

impl Default for Dummy {
    fn default() -> Self {
        Self::new()
    }
}

impl Dummy {
    /// Creates a physical `Dummy` source.
    #[must_use]
    pub fn new() -> Self {
        Self {
            output: BoundSchema::empty(),
            provided: Properties { boundedness: Boundedness::Finite },
        }
    }
}

impl PhysicalOperator for Dummy {
    fn execution_capabilities(&self) -> Result<crate::ExecutionCapabilities> {
        Ok(crate::ExecutionCapabilities::SOURCE)
    }

    fn create_state<'q>(
        self: Arc<Self>,
        _ctx: &crate::PrepareContext<'_, '_>,
    ) -> Result<crate::OperatorStates<'q>> {
        let one = brew_vector::Chunk::with_rows(Vec::new(), 1)?;
        Ok(crate::OperatorStates::source(Arc::new(super::common::literals::LiteralRows::new(
            vec![one],
        ))))
    }
    fn reads_storage(&self) -> bool {
        false
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_dummy(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::Source
    }

    fn name(&self) -> &str {
        "Dummy"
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
        if self.output.width() != 0 {
            return Err(Error::internal("physical Dummy must have zero output columns"));
        }
        Ok(())
    }

    fn with_new_inputs(
        &self,
        inputs: &[usize],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if !inputs.is_empty() {
            return Err(Error::internal("physical Dummy takes no inputs"));
        }
        Ok(Arc::new(self.clone()))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if !roots.is_empty() {
            return Err(Error::internal("physical Dummy owns no expressions"));
        }
        Ok(Arc::new(self.clone()))
    }
}
