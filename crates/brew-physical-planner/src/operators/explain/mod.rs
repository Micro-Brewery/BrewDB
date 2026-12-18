//! Physical `EXPLAIN` operator (`Explain`).

mod state;
pub use state::*;
use std::sync::Arc;

use brew_common::{Error, Result};
use brew_expr::{BoundSchema, ExprRef};
use brew_logical_planner::NodeRef;
use brew_logical_planner::explain::Options as PostgresOptions;

use crate::plan::validation::single_input;
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties};

/// Physical operator executing `EXPLAIN`, `EXPLAIN ANALYZE`, `EXPLAIN (STATISTICS)`,
/// `EXPLAIN (CODEGEN)`, and PostgreSQL `EXPLAIN (...)`.
#[derive(Debug, Clone)]
pub struct Explain {
    /// Child physical operator index representing the explained query plan.
    pub input: usize,
    /// Logical node reference of the explained query root.
    pub logical_input: NodeRef,
    /// Output binding table index assigned to this explain operator.
    pub index: u32,
    /// Whether to execute the child plan and include actual measurements.
    pub analyze: bool,
    /// Whether to print planner statistics provenance and usage.
    pub statistics: bool,
    /// Whether to report compiled-engine codegen details.
    pub codegen: bool,
    /// PostgreSQL `EXPLAIN` options when operating under PostgreSQL explain semantics.
    pub postgres: Option<PostgresOptions>,
    /// Output layout (`(explain_key, explain_value)` or `("QUERY PLAN")`).
    pub output: BoundSchema,
    /// Static output is finite. ANALYZE waits for the measured input.
    pub provided: Properties,
}

impl Explain {
    /// Whether to execute the child once and report its measurements.
    #[must_use]
    pub fn measures_input(&self) -> bool {
        self.postgres.map_or(self.analyze, |opts| opts.analyze)
    }
}

impl PhysicalOperator for Explain {
    fn execution_capabilities(&self) -> Result<crate::ExecutionCapabilities> {
        if self.codegen {
            return Err(Error::not_implemented("EXPLAIN (CODEGEN) requires the compiled engine"));
        }
        Ok(if self.measures_input() {
            crate::ExecutionCapabilities::BREAKER
        } else {
            crate::ExecutionCapabilities::STATIC
        })
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_explain(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::Breaker
    }

    fn name(&self) -> &str {
        "Explain"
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
        &[]
    }

    fn validate(&self, context: &OperatorContext<'_>) -> Result<()> {
        let child = context.input(self.input)?;
        if self.measures_input() && self.provided != child.node.properties() {
            return Err(Error::internal("physical Explain properties disagree with its input"));
        }
        let expected_width = if self.postgres.is_some() { 1 } else { 2 };
        if self.output.width() != expected_width {
            return Err(Error::internal("physical Explain output schema width is invalid"));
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
        updated.logical_input = child.logical_output();
        if updated.measures_input() {
            updated.provided = child.node.properties();
        }
        Ok(Arc::new(updated))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if !roots.is_empty() {
            return Err(Error::internal("physical Explain does not accept expressions"));
        }
        Ok(Arc::new(self.clone()))
    }
}
