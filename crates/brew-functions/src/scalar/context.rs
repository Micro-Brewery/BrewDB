//! Context scalars with no catalog/plan dependency; stable session reads stay folded by the binder.
use brew_common::{Error, LogicalType, Result, Value};
use brew_expr::function::{
    FunctionDescriptor, ScalarFunction, ScalarFunctionBinding, ScalarFunctionFactory, Signature,
};
use brew_vector::Vector;
use std::sync::Arc;
#[derive(Debug)]
pub(crate) struct ContextDefinition {
    pub name: &'static str,
}
#[derive(Debug)]
struct ContextFunction {
    name: &'static str,
    returns: LogicalType,
}
impl ContextDefinition {
    fn selected(&self, signature: &Signature) -> ScalarFunctionBinding {
        let mut descriptor =
            match crate::scalar::family_signature::definitions().iter().find(|d| d.name == self.name) {
                Some(definition) => definition.descriptor(
                    brew_expr::function::FunctionKind::Scalar,
                    signature,
                    crate::scalar::family_signature::ALIASES,
                ),
                None => FunctionDescriptor::scalar(
                    self.name,
                    signature.arguments.clone(),
                    signature.returns.clone(),
                ),
            };
        if self.name == "sleep_ms" {
            crate::scalar::properties::named(self.name).apply(&mut descriptor);
        }
        ScalarFunctionBinding {
            descriptor,
            implementation: Arc::new(ContextFunction {
                name: self.name,
                returns: signature.returns.clone(),
            }),
        }
    }
}
impl ScalarFunctionFactory for ContextDefinition {
    fn bind(&self, signature: &Signature) -> Result<Option<ScalarFunctionBinding>> {
        Ok((self.name != "sleep_ms").then(|| self.selected(signature)))
    }
    fn bind_scoped(
        &self,
        signature: &Signature,
        _context: brew_expr::function::ScalarBindContext<'_>,
    ) -> Result<Option<ScalarFunctionBinding>> {
        Ok((self.name == "sleep_ms").then(|| self.selected(signature)))
    }
}
impl ScalarFunction for ContextFunction {
    fn evaluate(&self, call: brew_expr::function::ScalarFunctionArgs<'_>) -> Result<Vector> {
        let args = call.arguments;
        let rows = call.rows;
        if rows == 0 {
            return Vector::from_values(self.returns.clone(), &[]);
        }
        if args[0].form() == brew_vector::Form::Constant {
            let answer = value(self.name, &[args[0].try_value_at(0)?])?
                .ok_or_else(|| Error::internal("incorrect context scalar arguments"))?;
            return Ok(Vector::constant(self.returns.clone(), answer, rows));
        }
        crate::common::fallback::record(
            crate::common::fallback::Kernel::Scalar,
            args[0].form(),
            args[0].form(),
        );
        let mut values = Vec::with_capacity(rows);
        // row at a time: preserve the original counted value fallback and effect order.
        for row in 0..rows {
            let value = args[0].try_value_at(row)?;
            values.push(
                self::value(self.name, &[value])?
                    .ok_or_else(|| Error::internal("incorrect context scalar arguments"))?,
            );
        }
        Vector::from_values(self.returns.clone(), &values)
    }
}

pub fn value(name: &str, args: &[Value]) -> Result<Option<Value>> {
    if !matches!(name, "uuid_extract_version" | "uuid_extract_timestamp" | "sleep_ms") {
        return Ok(None);
    }
    let [value] = args else {
        return Err(Error::internal("incorrect context scalar arguments"));
    };
    let value = value.clone();
    Ok(Some(match (name, value) {
        ("uuid_extract_version", Value::Uuid(v)) => Value::UInteger(brew_common::uuid::version(v)),
        ("uuid_extract_timestamp", Value::Uuid(v)) => match brew_common::uuid::version(v) {
            7 => Value::TimestampTz(brew_common::uuid::millis(v) * 1000),
            other => {
                return Err(Error::invalid_input(format!(
                    "Given UUID is with version {other}, not version 7."
                )));
            }
        },
        ("sleep_ms", v) => {
            if let Some(ms) = v.as_i64().and_then(|ms| u64::try_from(ms).ok()) {
                std::thread::sleep(std::time::Duration::from_millis(ms));
            }
            Value::Null
        }
        (_, Value::Null) => Value::Null,
        _ => return Ok(None),
    }))
}

pub(crate) const NAMES: &[&str] = &["sleep_ms", "uuid_extract_timestamp", "uuid_extract_version"];
