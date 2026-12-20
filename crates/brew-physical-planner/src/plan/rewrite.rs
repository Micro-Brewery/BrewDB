//! Child-first physical rewriting over the original expression owner.

use super::{ordering::ordering_changed, tree::PlanId, validation::Expressions};
use crate::{
    ExpressionBinder, Operator, OperatorContext, PhysicalNodeId, PhysicalOperator, PhysicalPlan,
};
use brew_common::{Error, Result};
use brew_expr::{ExprAccess, ExprRef};
use std::sync::Arc;

/// The replacement of one original occurrence. Every emitted operator retains
/// that occurrence's logical origin. Only mapped inputs and earlier emissions
/// of this step may be used as dependencies.
pub struct PhysicalRewrite<'a> {
    id: PhysicalNodeId,
    original: &'a Operator,
    inputs: &'a [PhysicalNodeId],
    changed: bool,
    expressions: &'a dyn ExpressionBinder,
    scope: PlanId,
    start: usize,
    operators: &'a mut Vec<Operator>,
}

impl std::fmt::Debug for PhysicalRewrite<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PhysicalRewrite")
            .field("id", &self.id)
            .field("original", &self.original)
            .field("inputs", &self.inputs)
            .field("changed", &self.changed)
            .finish_non_exhaustive()
    }
}

impl PhysicalPlan {
    /// Rebuild in preparation order. Return the last emitted node for each
    /// occurrence, or explicitly return one mapped input to remove the node.
    /// The original plan and the expression arena are left intact.
    ///
    /// # Errors
    /// Reject foreign IDs, unavailable inputs, stale bindings and invalid graphs.
    pub fn rebuild(
        &self,
        source: &impl ExprAccess,
        rewrite: &mut impl FnMut(&mut PhysicalRewrite<'_>) -> Result<PhysicalNodeId>,
    ) -> Result<Self> {
        let scope = PlanId::new()?;
        let expressions = Expressions(source);
        let mut operators = Vec::with_capacity(self.operators().len());
        // Change belongs to the old output, not the new array slot. Bypassing
        // a node changes its parent even when its child itself is unchanged.
        let mut outputs: Vec<(PhysicalNodeId, bool)> = Vec::with_capacity(self.operators().len());
        let mut inputs = Vec::new();
        for (id, original) in self.nodes() {
            inputs.clear();
            let mut changed = false;
            for &input in original.node.inputs() {
                let &(mapped, dirty) =
                    outputs.get(input).ok_or_else(|| Error::internal("missing rewritten input"))?;
                inputs.push(mapped);
                changed |= dirty;
            }
            // The driver binds the physical term, but the fixpoint still derives
            // delta/recurring reads and fold layouts from the original logical scope.
            // Keep the conservative guard until those dependencies are validated.
            if let Some(recursive) = original.node.downcast_ref::<crate::RecursiveCte>()
                && outputs[recursive.inputs[1]].1
            {
                return Err(Error::not_implemented(
                    "rewriting a recursive term requires verifying its CTE bindings",
                ));
            }
            let start = operators.len();
            let mut step = PhysicalRewrite {
                id,
                original,
                inputs: &inputs,
                changed,
                expressions: &expressions,
                scope,
                start,
                operators: &mut operators,
            };
            let output = rewrite(&mut step)?;
            let removed = step.operators.len() == start;
            if removed {
                if !inputs.contains(&output) {
                    return Err(Error::internal(
                        "a removed node requires an explicit mapped input",
                    ));
                }
            } else if output != scope.node(step.operators.len() - 1) {
                return Err(Error::internal("rewrite must return its final physical output"));
            }
            outputs.push((output, removed || step.changed));
        }
        if outputs.last().map(|(id, _)| id.index + 1) != Some(operators.len()) {
            return Err(Error::internal("rewritten physical root is not the final output"));
        }
        Self::from_parts(scope, operators, source)
    }

    /// One-for-one expression and layout rewrite with automatic input rebinding.
    /// Use [`Self::rebuild`] for structural changes or private operator semantics.
    ///
    /// # Errors
    /// Reject invalid layouts, types, input substitutions or stale bindings.
    pub fn rewrite(
        &self,
        source: &impl ExprAccess,
        rewrite: &mut impl FnMut(
            &dyn PhysicalOperator,
            &OperatorContext<'_>,
        ) -> Result<Arc<dyn PhysicalOperator>>,
    ) -> Result<Self> {
        self.rebuild(source, &mut |step| step.replace(&mut *rewrite))
    }
}

impl<'a> PhysicalRewrite<'a> {
    /// The occurrence in the original plan, never an output ID.
    #[must_use]
    pub fn id(&self) -> PhysicalNodeId {
        self.id
    }

    /// Original description and logical provenance.
    #[must_use]
    pub fn original(&self) -> &'a Operator {
        self.original
    }

    /// Already rewritten inputs in semantic port order.
    #[must_use]
    pub fn inputs(&self) -> &'a [PhysicalNodeId] {
        self.inputs
    }

    /// Emit the current node rebound to its new inputs.
    ///
    /// # Errors
    /// Reject invalid input layouts and bindings.
    pub fn keep(&mut self) -> Result<PhysicalNodeId> {
        self.replace(|node, ctx| node.with_new_expressions(node.expressions(), ctx))
    }

    /// Emit the current node with new effective roots in operator order.
    ///
    /// # Errors
    /// Reject invalid roots, layouts or bindings.
    pub fn with_new_expressions(&mut self, roots: &[ExprRef]) -> Result<PhysicalNodeId> {
        self.replace(|node, ctx| node.with_new_expressions(roots, ctx))
    }

    fn replace(
        &mut self,
        rewrite: impl FnOnce(
            &dyn PhysicalOperator,
            &OperatorContext<'_>,
        ) -> Result<Arc<dyn PhysicalOperator>>,
    ) -> Result<PhysicalNodeId> {
        self.emit(self.original.node.as_ref(), self.inputs, false, rewrite)
    }

    /// Emit a new operator over explicit output IDs. Ignore the template's raw
    /// input slots and discard assumptions about its previous children.
    ///
    /// # Errors
    /// Reject foreign dependencies, invalid input layouts and stale bindings.
    pub fn push(
        &mut self,
        node: &dyn PhysicalOperator,
        inputs: &[PhysicalNodeId],
    ) -> Result<PhysicalNodeId> {
        self.emit(node, inputs, true, |node, ctx| {
            node.with_new_expressions(node.expressions(), ctx)
        })
    }

    fn emit(
        &mut self,
        template: &dyn PhysicalOperator,
        inputs: &[PhysicalNodeId],
        inserted: bool,
        rewrite: impl FnOnce(
            &dyn PhysicalOperator,
            &OperatorContext<'_>,
        ) -> Result<Arc<dyn PhysicalOperator>>,
    ) -> Result<PhysicalNodeId> {
        let at = self.operators.len();
        let mut slots = Vec::with_capacity(inputs.len());
        for &input in inputs {
            if input.scope != self.scope
                || input.index >= at
                || (input.index < self.start && !self.inputs.contains(&input))
            {
                return Err(Error::internal("unavailable physical rewrite input"));
            }
            slots.push(input.index);
        }
        let logical = self.original.logical;
        let context = OperatorContext::new(logical, self.expressions, self.operators).for_rewrite(
            template,
            &slots,
            inserted || self.changed,
        );
        let rebound = template.with_new_inputs(&slots, &context)?;
        if rebound.inputs() != slots {
            return Err(Error::internal("operator did not rebind its physical inputs"));
        }
        let node = rewrite(rebound.as_ref(), &context)?;
        if node.inputs() != slots {
            return Err(Error::internal("rewrite changed mapped physical inputs"));
        }
        node.validate(&context)?;
        self.changed |= inserted
            || node.as_ref().type_id() != template.type_id()
            || expressions_changed(self.expressions.source()?, template, node.as_ref())?
            || node.schema() != template.schema()
            || node.properties() != template.properties()
            || node.fused_predicate() != template.fused_predicate();
        self.operators.push(Operator { logical, node });
        Ok(self.scope.node(at))
    }
}

// For ordering and direct projections a new reference to the same input
// column has the same meaning. Keep identity checks for computed expressions
// and for other operators whose proofs can depend on the original roots.
fn expressions_changed(
    source: &dyn ExprAccess,
    before: &dyn PhysicalOperator,
    after: &dyn PhysicalOperator,
) -> Result<bool> {
    let old = before.expressions();
    let new = after.expressions();
    if old != new {
        let columns = before.downcast_ref::<crate::Project>().is_some()
            || before.downcast_ref::<crate::Sort>().is_some()
            || before.downcast_ref::<crate::TopN>().is_some()
            || before.downcast_ref::<crate::LimitTies>().is_some();
        if !columns
            || old.len() != new.len()
            || old
                .iter()
                .zip(new)
                .any(|(&a, &b)| a != b && !(source.is_column(a) && source.same_expr(a, b)))
        {
            return Ok(true);
        }
    }
    ordering_changed(source, before, after)
}
