//! Terminal insertion. An immutable target and child, with one state per execution.
mod sink;
use crate::plan::validation::single_input;
use crate::{
    ExecutionCapabilities, ExecutionResources, OperatorContext, OperatorStates, PhysicalOperator,
    PhysicalRole, PrepareContext, Properties,
};
use brew_common::{Error, Result};
use brew_expr::{BoundSchema, ExprRef};
use brew_logical_planner::InsertTarget;
pub use sink::{InsertGlobalState, InsertLocalState};
use std::sync::Arc;

/// The last operator of a writing statement.
#[derive(Debug, Clone)]
pub struct Insert {
    /// Physical index of the rows to write.
    pub input: usize,
    /// Destination resolved by the binder.
    pub target: InsertTarget,
    /// The statement's final answer, distinct from the input relation.
    pub output: BoundSchema,
}

impl PhysicalOperator for Insert {
    fn name(&self) -> &str {
        "Insert"
    }
    fn role(&self) -> PhysicalRole {
        PhysicalRole::Terminal
    }
    fn accept(&self, v: &mut dyn crate::PhysicalOperatorVisitor) {
        v.visit_insert(self);
    }
    fn execution_capabilities(&self) -> Result<ExecutionCapabilities> {
        Ok(ExecutionCapabilities::SINK)
    }
    fn prepare_state_for_query<'q>(
        self: Arc<Self>,
        _: &PrepareContext<'_, 'q>,
        resources: &ExecutionResources<'_, 'q>,
    ) -> Result<OperatorStates<'q>> {
        let state =
            resources.insert.ok_or_else(|| Error::internal("missing Insert execution state"))?;
        if state.target() != &self.target {
            return Err(Error::internal("mismatched Insert execution target"));
        }
        Ok(OperatorStates::sink(state.clone()))
    }
    fn inputs(&self) -> &[usize] {
        std::slice::from_ref(&self.input)
    }
    fn schema(&self) -> &BoundSchema {
        &self.output
    }
    fn properties(&self) -> Properties {
        // Even a single affected-row count waits for the input to finish.
        // This terminal descriptor carries no proof about that input.
        Properties { boundedness: crate::Boundedness::Unknown }
    }
    fn expressions(&self) -> &[ExprRef] {
        &[]
    }
    fn explain_detail(&self) -> Option<String> {
        let name = &self.target.name;
        Some(format!("{}.{}.{}", name.catalog, name.schema, name.table))
    }
    fn validate(&self, ctx: &OperatorContext<'_>) -> Result<()> {
        let input = ctx.input(self.input)?.output();
        if !input.fields().iter().map(|f| &f.ty).eq(self.target.fields.iter().map(|f| &f.ty)) {
            return Err(Error::internal("physical Insert input differs from target layout"));
        }
        Ok(())
    }
    fn with_new_inputs(
        &self,
        inputs: &[usize],
        ctx: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let updated = Self { input: single_input(inputs)?, ..self.clone() };
        updated.validate(ctx)?;
        Ok(Arc::new(updated))
    }
    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        _: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if !roots.is_empty() {
            return Err(Error::internal("Insert has no scalar roots"));
        }
        Ok(Arc::new(self.clone()))
    }
}
