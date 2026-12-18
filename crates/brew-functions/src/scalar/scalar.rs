//! Bound numeric SQL functions; one callback per batch over existing specialized loops.
use crate::common::{ScalarFunctionBinding, ScalarFunctionFactory};
use brew_common::{LogicalType, Result};
use brew_expr::function::{FunctionDescriptor, NullBehavior, ScalarFunction, Signature};
use brew_vector::Vector;
use std::sync::Arc;

#[derive(Debug)]
pub(crate) struct Factory {
    pub name: Arc<str>,
}
#[derive(Debug)]
struct Scalar {
    name: Arc<str>,
    returns: LogicalType,
}
impl ScalarFunctionFactory for Factory {
    fn resolve(&self, arguments: &[LogicalType]) -> Result<Option<Signature>> {
        let Some(at) = crate::scalar::signature::definitions()
            .iter()
            .position(|d| d.name == self.name.as_ref())
        else {
            return Ok(None);
        };
        crate::scalar::signature::definitions()[at].resolve(arguments).map(Some)
    }
    fn bind(&self, signature: &Signature) -> Result<Option<ScalarFunctionBinding>> {
        // Temporal overloads share SQL operators; their implementation remains with R07.
        let numeric = signature
            .arguments
            .iter()
            .all(|ty| crate::scalar::execution::is_number(ty) || *ty == LogicalType::Null);
        let bits = signature.arguments.contains(&LogicalType::Bit);
        let encoding = crate::scalar::signature::definitions()
            .iter()
            .find(|d| d.name == self.name.as_ref())
            .is_some_and(|d| !d.numeric_only);
        let pg = self.name.starts_with("__brew_pgproc_");
        if !(numeric || bits || encoding || pg) {
            return Ok(None);
        }
        let mut descriptor = match crate::scalar::signature::definitions()
            .iter()
            .find(|d| d.name == self.name.as_ref())
        {
            Some(definition) => definition.descriptor(
                brew_expr::function::FunctionKind::Scalar,
                signature,
                crate::scalar::signature::aliases(),
            ),
            None => FunctionDescriptor::scalar(
                self.name.as_ref(),
                signature.arguments.clone(),
                signature.returns.clone(),
            ),
        };
        descriptor.null_behavior = NullBehavior::Strict;
        Ok(Some(ScalarFunctionBinding {
            descriptor,
            implementation: Arc::new(Scalar {
                name: self.name.clone(),
                returns: signature.returns.clone(),
            }),
        }))
    }
}
impl ScalarFunction for Scalar {
    fn supports_read_ahead(&self, inputs: &[&LogicalType], returns: &LogicalType) -> bool {
        use LogicalType::{BigInt, Integer, SmallInt};
        // pg_math uses checked_abs. The minimum value still raises 22003
        // when this batch reaches the front of an ordered stream.
        self.returns == *returns
            && inputs == [returns]
            && matches!(
                (self.name.as_ref(), returns),
                ("__brew_pgproc_int2abs", SmallInt)
                    | ("__brew_pgproc_int4abs", Integer)
                    | ("__brew_pgproc_int8abs", BigInt)
            )
    }

    fn evaluate(&self, call: brew_expr::function::ScalarFunctionArgs<'_>) -> Result<Vector> {
        let brew_expr::function::ScalarFunctionArgs { arguments, rows, written, .. } = call;
        crate::scalar::execution::call(&self.name, arguments, &self.returns, rows, written)
    }
    fn handles_strict_nulls(&self) -> bool {
        true
    }
    fn supports_compiled_vcall(&self) -> bool {
        true
    }
    fn builtin_lowering(&self) -> Option<&str> {
        Some(&self.name)
    }
}
