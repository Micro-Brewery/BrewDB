//! Physical duplicate-elimination operator (`Distinct`).

#[cfg(test)]
mod local;
mod sink;

use std::sync::Arc;

use brew_common::{Error, Result};
use brew_expr::{BoundSchema, ExprRef, Slice};

use crate::plan::validation::single_input;
use crate::{OperatorContext, PhysicalOperator, PhysicalRole, Properties};

#[cfg(test)]
#[derive(Debug, Clone)]
pub(crate) enum Stage {
    Single,
    Local(std::num::NonZeroUsize),
    Final(crate::operators::exchange::HashExchange),
}

/// Hash-based duplicate elimination over the whole row or `DISTINCT ON` key expressions.
#[derive(Debug, Clone)]
pub struct Distinct {
    /// Child physical node.
    pub input: usize,
    /// `DISTINCT ON` expressions slice (empty for full-row `DISTINCT`).
    pub on: Slice,
    /// Expressions evaluated for duplicate keys.
    pub exprs: Vec<ExprRef>,
    /// Output layout inherited from child.
    pub output: BoundSchema,
    /// Properties inherited from child.
    pub provided: Properties,
    /// Only the forced, unordered test plan can split duplicate elimination.
    #[cfg(test)]
    pub(crate) stage: Stage,
}

impl PhysicalOperator for Distinct {
    fn execution_capabilities(&self) -> Result<crate::ExecutionCapabilities> {
        #[cfg(test)]
        if matches!(self.stage, Stage::Local(_)) {
            return Ok(crate::ExecutionCapabilities::STREAM);
        }
        Ok(crate::ExecutionCapabilities::BREAKER)
    }

    fn prepare_state_for_query<'q>(
        self: Arc<Self>,
        ctx: &crate::PrepareContext<'_, 'q>,
        resources: &crate::ExecutionResources<'_, 'q>,
    ) -> Result<crate::OperatorStates<'q>> {
        #[cfg(test)]
        if let Stage::Local(limit) = self.stage {
            return Ok(crate::OperatorStates::stream(Arc::new(local::LocalDistinct {
                limit,
                memory: resources.memory.clone(),
                cancel: resources.cancel.clone(),
            })));
        }
        let (distinct, output) =
            sink::DistinctSink::new(ctx.plan, ctx.input(0)?, &self.exprs, resources.memory)?;
        let distinct = distinct.in_session(ctx.session);
        #[cfg(test)]
        if matches!(self.stage, Stage::Final(_)) {
            let sink = sink::partitioned::Partitioned::new(distinct, resources.cancel);
            return Ok(crate::OperatorStates::breaker(Arc::new(sink), Arc::new(output)));
        }
        Ok(crate::OperatorStates::breaker(Arc::new(distinct), Arc::new(output)))
    }

    fn accept(&self, visitor: &mut dyn crate::PhysicalOperatorVisitor) {
        visitor.visit_distinct(self);
    }

    fn role(&self) -> PhysicalRole {
        #[cfg(test)]
        if matches!(self.stage, Stage::Local(_)) {
            return PhysicalRole::Streaming;
        }
        PhysicalRole::Breaker
    }

    fn name(&self) -> &str {
        #[cfg(test)]
        match self.stage {
            Stage::Local(_) => return "LocalDistinct",
            Stage::Final(_) => return "FinalDistinct",
            Stage::Single => {}
        }
        "Distinct"
    }

    #[cfg(test)]
    fn explain_detail(&self) -> Option<String> {
        match self.stage {
            Stage::Local(limit) => Some(format!("max_keys={limit}")),
            _ => None,
        }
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
        #[cfg(test)]
        if let Stage::Local(_) = self.stage
            && (!self.exprs.is_empty()
                || self.output.types() != [brew_common::LogicalType::BigInt]
                || child.node.downcast_ref::<crate::Project>().is_none())
        {
            return Err(Error::internal("LocalDistinct requires one projected BIGINT"));
        }
        #[cfg(test)]
        if let Stage::Final(required) = &self.stage
            && (!self.exprs.is_empty()
                || self.output.width() != 1
                || child.node.downcast_ref() != Some(required)
                || context.inputs_changed(self.inputs()))
        {
            return Err(Error::internal("FinalDistinct requires its original BIGINT exchange"));
        }
        if child.output() != &self.output
            || self.provided != child.node.properties()
            || self.exprs.len() != self.on.len as usize
        {
            return Err(Error::internal("physical Distinct schema disagrees with its input"));
        }
        context.expressions.bind(&self.exprs, child.output())?;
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
        updated.output = child.output().clone();
        updated.provided = child.node.properties();
        Ok(Arc::new(updated))
    }

    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        if roots.len() != self.exprs.len() {
            return Err(Error::internal("physical Distinct expression rewrite changed arity"));
        }
        let mut updated = self.clone();
        updated.exprs = roots.to_vec();
        updated.validate(context)?;
        Ok(Arc::new(updated))
    }
}
