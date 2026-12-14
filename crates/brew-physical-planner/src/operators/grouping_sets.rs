//! Physical multi-set aggregation. Mutable state belongs to one execution backend instance.

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_expr::{ExprRef, Slice};

use crate::plan::validation::single_input;
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties, Schema};

/// One input and multiple independent grouping-set states. Output columns are keys, mask,
/// then aggregate results; set order and repeated instances are semantic metadata.
#[derive(Debug, Clone)]
pub struct GroupingSets {
    /// Child physical node.
    pub input: usize,
    /// Binding index introduced by the relation.
    pub index: u32,
    /// Full key-expression layout.
    pub groups: Slice,
    /// Active positions of each grouping-set instance.
    pub sets: Arc<[Arc<[u32]>]>,
    /// Aggregate-call expressions.
    pub aggregates: Slice,
    /// Scalar group expressions followed by aggregate expression roots.
    pub exprs: Vec<ExprRef>,
    /// Keys, internal mask and aggregate result schema.
    pub output: Schema,
    /// Proven physical properties.
    pub provided: Properties,
}

impl PhysicalOperator for GroupingSets {
    fn execution_capabilities(&self) -> Result<crate::ExecutionCapabilities> {
        Ok(crate::ExecutionCapabilities::BREAKER)
    }

    fn prepare_state_for_query<'q>(
        self: Arc<Self>,
        ctx: &crate::PrepareContext<'_, 'q>,
        resources: &crate::ExecutionResources<'_, 'q>,
    ) -> Result<crate::OperatorStates<'q>> {
        let (sink, source) = super::runtime::aggregate::grouping_sets::GroupingSets::new(
            ctx.plan,
            ctx.input(0)?,
            &self,
            resources.memory,
            ctx.session,
            resources.cancel,
        )?;
        Ok(crate::OperatorStates::breaker(Arc::new(sink), source))
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_grouping_sets(self);
    }
    fn role(&self) -> PhysicalRole {
        PhysicalRole::Breaker
    }
    fn name(&self) -> &str {
        "GroupingSets"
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
        if self.sets.is_empty()
            || self.groups.len > 63
            || self.output.width() != (self.groups.len + self.aggregates.len + 1) as usize
            || self.exprs.len() != (self.groups.len + self.aggregates.len) as usize
        {
            return Err(Error::internal(
                "physical GroupingSets has an invalid expression/output layout",
            ));
        }
        let mask = self.groups.len as usize;
        if self.output.fields()[mask].ty != brew_common::LogicalType::BigInt
            || !self.output.fields()[mask].not_null
            || self.output.bindings().iter().enumerate().any(|(position, &binding)| {
                binding != brew_logical_planner::ColumnBinding::new(self.index, position as u32)
            })
        {
            return Err(Error::internal(
                "physical GroupingSets mask or bindings disagree with its output",
            ));
        }
        for (position, &expr) in self.exprs.iter().enumerate() {
            let output = position + usize::from(position >= mask);
            if context.expressions.expr_type(expr) != &self.output.fields()[output].ty {
                return Err(Error::internal(
                    "physical GroupingSets expression type disagrees with its output",
                ));
            }
        }
        // Aggregate roots carry relational scope and cannot be passed to the scalar binder.
        // Their arguments are prepared by the aggregate kernel; grouping keys are scalar roots.
        let _ = context.expressions.bind(&self.exprs[..mask], child.node.schema())?;
        for set in self.sets.iter() {
            let mut seen = 0u64;
            for &key in set.iter() {
                if key >= self.groups.len || seen & (1u64 << key) != 0 {
                    return Err(Error::internal(
                        "physical GroupingSets has an invalid grouping key",
                    ));
                }
                seen |= 1u64 << key;
            }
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
            return Err(Error::internal("physical GroupingSets expression rewrite changed arity"));
        }
        let mut updated = self.clone();
        updated.exprs = roots.to_vec();
        Ok(Arc::new(updated))
    }
}
