//! Physical literal-row source (`Values`).

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_expr::{ExprRef, Slice};

use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties, Schema};

/// Physical `VALUES` leaf source producing evaluated expression rows.
#[derive(Debug, Clone)]
pub struct Values {
    /// Table index introduced by this `VALUES` clause.
    pub index: u32,
    /// Output field slice in the logical plan's field pool.
    pub columns: Slice,
    /// Row slice in the logical plan's row pool.
    pub rows: Slice,
    /// Flattened cell expression roots in row-major order.
    pub exprs: Vec<ExprRef>,
    /// Output layout with column bindings.
    pub output: Schema,
    /// Finite-output proof.
    pub provided: Properties,
}

impl PhysicalOperator for Values {
    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_values(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::Source
    }

    fn name(&self) -> &str {
        "Values"
    }

    fn inputs(&self) -> &[usize] {
        &[]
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

    fn validate(&self, _context: &OperatorContext<'_>) -> Result<()> {
        if self.output.width() != self.columns.len as usize {
            return Err(Error::internal("physical Values schema width disagrees with columns"));
        }
        Ok(())
    }

    fn with_new_inputs(
        &self,
        inputs: &[usize],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if !inputs.is_empty() {
            return Err(Error::internal("physical Values takes no inputs"));
        }
        Ok(Arc::new(self.clone()))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if roots.len() != self.exprs.len() {
            return Err(Error::internal("physical Values expression rewrite changed arity"));
        }
        let mut updated = self.clone();
        updated.exprs = roots.to_vec();
        Ok(Arc::new(updated))
    }
}
