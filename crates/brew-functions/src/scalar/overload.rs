//! Operator overload assembly selects an owner once, before the batch path.
use crate::registry::{ScalarBindContext, ScalarFunctionBinding, ScalarFunctionFactory};
use brew_common::{LogicalType, Result};
use brew_expr::function::Signature;
#[derive(Debug)]
pub(crate) struct NumericOrTemporal {
    pub numeric: crate::scalar::functions::Factory,
    pub temporal: crate::scalar::temporal_function::TemporalDefinition,
}
impl ScalarFunctionFactory for NumericOrTemporal {
    fn resolve(&self, arguments: &[LogicalType]) -> Result<Option<Signature>> {
        if let Some(signature) = self.temporal.resolve(arguments)? {
            return Ok(Some(signature));
        }
        self.numeric.resolve(arguments)
    }
    fn bind(&self, signature: &Signature) -> Result<Option<ScalarFunctionBinding>> {
        if let Some(binding) = self.temporal.bind(signature)? {
            return Ok(Some(binding));
        }
        self.numeric.bind(signature)
    }
    fn bind_scoped(
        &self,
        signature: &Signature,
        context: ScalarBindContext<'_>,
    ) -> Result<Option<ScalarFunctionBinding>> {
        self.temporal.bind_scoped(signature, context)
    }
}
