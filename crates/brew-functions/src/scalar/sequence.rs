//! Sequence functions retain their catalog counter directly after binding.
use crate::common::{
    FunctionRegistry, ScalarBindContext, ScalarFunctionBinding, ScalarFunctionFactory,
};
use brew_common::sequence::Counter;
use brew_common::{LogicalType, Result, Value};
use brew_expr::function::{FunctionDescriptor, NullBehavior, ScalarFunction, Signature};
use brew_vector::Vector;
use std::sync::Arc;
#[derive(Debug, Clone, Copy)]
enum Operation {
    Next,
    Current,
    Set,
}
#[derive(Debug)]
struct Sequence {
    name: &'static str,
    operation: Operation,
}
#[derive(Debug)]
struct BoundSequence {
    counter: Arc<Counter>,
    operation: Operation,
}
pub(crate) fn register_all(registry: &mut FunctionRegistry) -> Result<()> {
    for (name, operation) in
        [("nextval", Operation::Next), ("currval", Operation::Current), ("setval", Operation::Set)]
    {
        registry.register_scalar_factory(&[name], Arc::new(Sequence { name, operation }))?;
    }
    Ok(())
}
impl ScalarFunctionFactory for Sequence {
    fn bind(&self, _: &Signature) -> Result<Option<ScalarFunctionBinding>> {
        Ok(None)
    }
    fn bind_scoped(
        &self,
        signature: &Signature,
        context: ScalarBindContext<'_>,
    ) -> Result<Option<ScalarFunctionBinding>> {
        let Some(counter) = context.sequence else { return Ok(None) };
        let valid = matches!(
            (self.operation, signature.arguments.as_slice()),
            (Operation::Next | Operation::Current, [LogicalType::Varchar])
                | (Operation::Set, [LogicalType::Varchar, LogicalType::BigInt])
                | (
                    Operation::Set,
                    [LogicalType::Varchar, LogicalType::BigInt, LogicalType::Boolean]
                )
        );
        if !valid || signature.returns != LogicalType::BigInt {
            return Ok(None);
        }
        let mut descriptor = FunctionDescriptor::scalar(
            self.name,
            signature.arguments.clone(),
            signature.returns.clone(),
        );
        crate::scalar::properties::named(self.name).apply(&mut descriptor);
        descriptor.null_behavior = NullBehavior::Strict;
        Ok(Some(ScalarFunctionBinding {
            descriptor,
            implementation: Arc::new(BoundSequence {
                counter: counter.clone(),
                operation: self.operation,
            }),
        }))
    }
}
impl ScalarFunction for BoundSequence {
    fn handles_strict_nulls(&self) -> bool {
        true
    }
    fn evaluate(&self, call: brew_expr::function::ScalarFunctionArgs<'_>) -> Result<Vector> {
        let arguments = call.arguments;
        let rows = call.rows;
        // A one-row call needs no heap buffer for its BIGINT. This describes
        // only the value just obtained, never a range of future counter values.
        if rows == 1 && matches!(self.operation, Operation::Next) && !arguments[0].is_null_at(0) {
            return Ok(Vector::sequence(self.counter.next()?, 0, 1));
        }
        let mut values = Vec::with_capacity(rows);
        // row at a time: each row performs the existing ordered counter effect, including constant SQL names.
        for row in 0..rows {
            if arguments[0].is_null_at(row) {
                values.push(Value::Null);
                continue;
            }
            let result = match self.operation {
                Operation::Next => self.counter.next()?,
                Operation::Current => self.counter.current()?,
                Operation::Set => {
                    let Some(value) = arguments[1].try_value_at(row)?.as_i64() else {
                        values.push(Value::Null);
                        continue;
                    };
                    let called = match arguments.get(2) {
                        Some(flag) => match flag.try_value_at(row)? {
                            Value::Boolean(flag) => flag,
                            _ => {
                                values.push(Value::Null);
                                continue;
                            }
                        },
                        None => true,
                    };
                    self.counter.set(value, called)?
                }
            };
            values.push(Value::BigInt(result));
        }
        Vector::from_values(LogicalType::BigInt, &values)
    }
}
