//! The first migrated scalar overloads. Remaining legacy families are owned by R06-R11/R19.
#![forbid(unsafe_code)]
use brew_common::{Error, LogicalType, Result, SqlState, Value};
use brew_expr::{FunctionDescriptor, FunctionRegistry, NullBehavior, ScalarFunction};
use brew_vector::Vector;
use std::sync::Arc;
#[derive(Debug)]
struct Abs;
impl ScalarFunction for Abs {
    fn evaluate(&self, arguments: &[&Vector], _rows: usize) -> Result<Vector> {
        let [input] = arguments else { return Err(Error::internal("abs expects one argument")) };
        brew_functions_common::checked_signed_unary(
            input,
            i32::checked_abs,
            i64::checked_abs,
            |value| {
                let pg = if matches!(value, Value::Integer(_)) {
                    "integer out of range"
                } else {
                    "bigint out of range"
                };
                Error::out_of_range(format!("Overflow on abs({value})"))
                    .state(SqlState::NUMERIC_VALUE_OUT_OF_RANGE)
                    .pg(pg)
                    .unplaced()
            },
        )
    }
    fn handles_strict_nulls(&self) -> bool {
        true
    }
    fn builtin_lowering(&self) -> Option<&'static str> {
        Some("abs")
    }
    fn supports_compiled_vcall(&self) -> bool {
        true
    }
}
/// Register the minimal migrated family. Existing overloads stay in the legacy table until R06.
pub fn register_all(registry: &mut FunctionRegistry) -> Result<()> {
    for ty in [LogicalType::Integer, LogicalType::BigInt] {
        let mut descriptor = FunctionDescriptor::scalar("abs", vec![ty.clone()], ty);
        descriptor.null_behavior = NullBehavior::Strict;
        registry.register_scalar(descriptor, Arc::new(Abs))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use brew_vector::{Data, Validity};
    #[test]
    fn abs_preserves_constants_flat_selection_dictionary_nulls_and_errors() {
        let mut registry = FunctionRegistry::default();
        register_all(&mut registry).unwrap();
        for ty in [LogicalType::Integer, LogicalType::BigInt] {
            let value = |n| {
                if ty == LogicalType::Integer { Value::Integer(n as i32) } else { Value::BigInt(n) }
            };
            let flat =
                Vector::from_values(ty.clone(), &[value(-7), value(3), Value::Null]).unwrap();
            let dictionary = Vector::dictionary(vec![2, 0, 1, 0], flat.clone()).unwrap();
            let selected = flat.gather(&[1, 0, 2]).unwrap();
            let constant = Vector::constant(ty.clone(), value(-7), 1024);
            let bound = registry.view().resolve("abs", std::slice::from_ref(&ty)).unwrap().unwrap();
            for input in [flat, dictionary, selected, constant] {
                let result = bound.evaluate(&[&input], input.len()).unwrap();
                for row in 0..input.len() {
                    let expected = match input.value_at(row) {
                        Value::Integer(n) => Value::Integer(n.abs()),
                        Value::BigInt(n) => Value::BigInt(n.abs()),
                        v => v,
                    };
                    assert_eq!(result.value_at(row), expected);
                }
                if input.constant_value().is_some() {
                    assert!(result.constant_value().is_some())
                }
            }
        }
        let input = Vector::flat(LogicalType::Integer, Data::Int32(vec![i32::MIN, -7].into()))
            .unwrap()
            .with_validity(Validity::from_run(&[false, true]));
        let function = registry.view().resolve("abs", &[LogicalType::Integer]).unwrap().unwrap();
        let answer = function.evaluate(&[&input], 2).unwrap();
        assert_eq!(answer.value_at(0), Value::Null);
        assert_eq!(answer.value_at(1), Value::Integer(7));
        let bad = Vector::constant(LogicalType::Integer, Value::Integer(i32::MIN), 1);
        let error = function.evaluate(&[&bad], 1).unwrap_err();
        assert_eq!(error.message(), "Overflow on abs(-2147483648)");
    }
}
