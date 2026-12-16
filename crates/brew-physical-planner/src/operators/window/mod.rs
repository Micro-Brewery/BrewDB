//! Physical window evaluation operator (`Window`).

mod sink;
use std::sync::Arc;

use brew_common::{Error, Result};
use brew_expr::{BoundSchema, ExprRef, Slice};
use brew_logical_planner::WindowFrame;

use crate::plan::validation::single_input;
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties};

/// Physical partitioned/ordered/framed window operator (`Window`).
#[derive(Debug, Clone)]
pub struct Window {
    /// Child physical node.
    pub input: usize,
    /// Table index assigned to appended window result columns.
    pub index: u32,
    /// Partition-by expressions slice.
    pub partition: Slice,
    /// Order-by sort keys slice.
    pub order: Slice,
    /// Shared window frame specification.
    pub frame: WindowFrame,
    /// Window call expressions slice.
    pub windows: Slice,
    /// All expressions owned by this window operator.
    pub exprs: Vec<ExprRef>,
    /// Output layout (input columns followed by window result columns).
    pub output: BoundSchema,
    /// Properties inherited from child.
    pub provided: Properties,
}

impl PhysicalOperator for Window {
    fn execution_capabilities(&self) -> Result<crate::ExecutionCapabilities> {
        Ok(crate::ExecutionCapabilities::BREAKER)
    }

    fn prepare_state_for_query<'q>(
        self: Arc<Self>,
        ctx: &crate::PrepareContext<'_, 'q>,
        resources: &crate::ExecutionResources<'_, 'q>,
    ) -> Result<crate::OperatorStates<'q>> {
        let (window, output) = sink::WindowSink::new(
            ctx.plan,
            ctx.input(0)?,
            &self,
            resources.memory,
            ctx.session.semantics().frame_offsets(),
        )?;
        Ok(crate::OperatorStates::breaker(
            Arc::new(window.in_session(ctx.session)),
            Arc::new(output),
        ))
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_window(self);
    }

    fn role(&self) -> PhysicalRole {
        PhysicalRole::Breaker
    }

    fn name(&self) -> &str {
        "Window"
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
        if self.output.width() != child.output().width() + self.windows.len as usize {
            return Err(Error::internal(
                "physical Window output width disagrees with input+windows",
            ));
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
            return Err(Error::internal("physical Window expression rewrite changed arity"));
        }
        let mut updated = self.clone();
        updated.exprs = roots.to_vec();
        Ok(Arc::new(updated))
    }
}
