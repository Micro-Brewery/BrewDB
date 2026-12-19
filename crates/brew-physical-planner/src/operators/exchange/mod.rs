//! Forced only at an unordered test root or directly below FinalDistinct.
//! Properties carry no distribution contract and a generic parent need
//! not preserve morsels.
//! Keep this extension out of SQL planning and both public backend APIs.

mod state;
mod tests;

use crate::plan::validation::single_input;
use crate::{
    Boundedness, ExecutionCapabilities, ExecutionResources, OperatorContext, OperatorStates,
    PhysicalOperator, PhysicalRole, PrepareContext, Properties,
};
use brew_common::{Error, LogicalType, Result};
use brew_expr::{BoundSchema, ExprAccess, ExprRef, InputExpr};
use std::sync::Arc;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HashExchange {
    input: usize,
    key: ExprRef,
    slot: usize,
    partitions: usize,
    output: BoundSchema,
}

impl HashExchange {
    fn bind(
        input: usize,
        key: ExprRef,
        partitions: usize,
        context: &OperatorContext<'_>,
    ) -> Result<Self> {
        let child = context.input(input)?;
        let output = child.output();
        if partitions == 0 || child.node.properties().boundedness != Boundedness::Finite {
            return Err(Error::internal(
                "HashExchange requires finite input and nonzero partitions",
            ));
        }
        // The gather below owns fixed-width BIGINT columns, including payloads.
        if output.fields().iter().any(|field| field.ty != LogicalType::BigInt) {
            return Err(Error::internal("HashExchange requires BIGINT columns"));
        }
        let bindings = context.expressions.bind(&[key], output)?;
        let bound = bindings.expressions(context.expressions.source()?);
        let slot = bound
            .expr_as::<InputExpr>(key)
            .ok_or_else(|| Error::internal("HashExchange requires a projected key"))?
            .index as usize;
        Ok(Self { input, key, slot, partitions, output: output.clone() })
    }
}

impl PhysicalOperator for HashExchange {
    fn name(&self) -> &str {
        "HashExchange"
    }
    fn explain_detail(&self) -> Option<String> {
        Some(format!("key_slot={}, partitions={}, unordered", self.slot, self.partitions))
    }
    fn role(&self) -> PhysicalRole {
        PhysicalRole::Breaker
    }
    fn execution_capabilities(&self) -> Result<ExecutionCapabilities> {
        Ok(ExecutionCapabilities::BREAKER)
    }
    fn inputs(&self) -> &[usize] {
        std::slice::from_ref(&self.input)
    }
    fn expressions(&self) -> &[ExprRef] {
        std::slice::from_ref(&self.key)
    }
    fn schema(&self) -> &BoundSchema {
        &self.output
    }
    fn properties(&self) -> Properties {
        Properties { boundedness: Boundedness::Finite }
    }

    fn validate(&self, context: &OperatorContext<'_>) -> Result<()> {
        if *self != Self::bind(self.input, self.key, self.partitions, context)? {
            return Err(Error::internal("stale HashExchange input or key"));
        }
        Ok(())
    }

    fn with_new_inputs(
        &self,
        inputs: &[usize],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        Ok(Arc::new(Self::bind(single_input(inputs)?, self.key, self.partitions, context)?))
    }
    fn with_new_expressions(
        &self,
        roots: &[ExprRef],
        context: &OperatorContext<'_>,
    ) -> Result<Arc<dyn PhysicalOperator>> {
        let [key] = roots else { return Err(Error::internal("HashExchange needs one key")) };
        Ok(Arc::new(Self::bind(self.input, *key, self.partitions, context)?))
    }

    fn prepare_state_for_query<'q>(
        self: Arc<Self>,
        context: &PrepareContext<'_, 'q>,
        resources: &ExecutionResources<'_, 'q>,
    ) -> Result<OperatorStates<'q>> {
        if context.inputs != [&self.output] {
            return Err(Error::internal("HashExchange input layout changed"));
        }
        let state = Arc::new(state::Exchange::new(self, resources.memory, resources.cancel));
        Ok(OperatorStates::breaker(state.clone(), state))
    }
}
