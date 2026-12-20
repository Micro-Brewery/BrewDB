//! Physical window evaluation operator (`Window`).

mod sink;
use std::sync::Arc;

use brew_common::{Error, Result};
use brew_expr::{BoundSchema, ExprRef, Slice, WindowExpr};
use brew_logical_planner::{WindowBound, WindowFrame};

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
    /// Original frame specification. Use the current roots for its distances.
    pub frame: WindowFrame,
    /// Window call expressions slice.
    pub windows: Slice,
    /// Partition keys, order keys, frame distances and window calls, in logical visitor order.
    pub exprs: Vec<ExprRef>,
    /// Output layout (input columns followed by window result columns).
    pub output: BoundSchema,
    /// Properties inherited from child.
    pub provided: Properties,
}

/// The expression one end of a frame was written with, for the ends that were written as one.
fn distance(bound: WindowBound) -> Option<ExprRef> {
    match bound {
        WindowBound::Preceding(expr) | WindowBound::Following(expr) => Some(expr),
        _ => None,
    }
}

impl Window {
    /// Split scalar roots from calls and bind the frame distances to the current roots.
    fn effective_expressions(&self) -> Result<(&[ExprRef], &[ExprRef], WindowFrame)> {
        let keys = self.partition.len as usize + self.order.len as usize;
        let mut frame = self.frame;
        let mut at = keys;
        for bound in [&mut frame.start, &mut frame.end] {
            if let WindowBound::Preceding(offset) | WindowBound::Following(offset) = bound {
                *offset = *self
                    .exprs
                    .get(at)
                    .ok_or_else(|| Error::internal("missing window frame distance"))?;
                at += 1;
            }
        }
        if self.windows.len == 0 || self.exprs.len() != at + self.windows.len as usize {
            return Err(Error::internal("invalid window expression layout"));
        }
        let (scalars, calls) = self.exprs.split_at(at);
        Ok((scalars, calls, frame))
    }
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
            resources.cancel,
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
        let input = child.output();
        crate::plan::validation::validate_output(
            &self.output,
            input,
            self.index,
            self.windows.len as usize,
        )?;
        if self.provided != child.node.properties() {
            return Err(Error::internal("physical Window properties disagree with its input"));
        }
        let (scalars, calls, frame) = self.effective_expressions()?;
        let source = context.expressions.source()?;
        // RANGE arithmetic is selected for the bound order and distance types.
        let offsets = [self.frame.start, self.frame.end].into_iter().filter_map(distance);
        let original = source.sort_key_list(self.order).iter().map(|key| key.expr).chain(offsets);
        if matches!(frame.start, WindowBound::UnboundedFollowing)
            || matches!(frame.end, WindowBound::UnboundedPreceding)
            || original
                .zip(&scalars[self.partition.len as usize..])
                .any(|(old, &new)| source.expr_type(old) != source.expr_type(new))
        {
            return Err(Error::internal("invalid physical Window frame or key type"));
        }
        let mut roots = scalars.to_vec();
        for (&root, field) in calls.iter().zip(&self.output.fields()[input.width()..]) {
            let call = source
                .expression(root)
                .downcast_ref::<WindowExpr>()
                .ok_or_else(|| Error::internal("physical Window expected a window call"))?;
            if source.expr_type(root) != &field.ty
                || call.filter.is_some_and(|filter| {
                    source.expr_type(filter) != &brew_common::LogicalType::Boolean
                })
            {
                return Err(Error::internal("invalid physical Window result or FILTER type"));
            }
            source.visit_operands(root, &mut |expr| roots.push(expr));
        }
        context.expressions.bind(&roots, input)?;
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
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if roots.len() != self.exprs.len() {
            return Err(Error::internal("physical Window expression rewrite changed arity"));
        }
        let mut updated = self.clone();
        updated.exprs = roots.to_vec();
        updated.validate(context)?;
        Ok(Arc::new(updated))
    }
}
