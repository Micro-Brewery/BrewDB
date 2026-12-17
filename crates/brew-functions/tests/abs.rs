use brew_common::{LogicalType, Value};
use brew_functions::common::FunctionRegistry;
use brew_functions::scalar::register_all;
use brew_vector::{Data, Validity, Vector};

#[test]
fn abs_preserves_constants_flat_selection_dictionary_nulls_and_errors() {
    let mut registry = FunctionRegistry::default();
    register_all(&mut registry).unwrap();
    for ty in [LogicalType::Integer, LogicalType::BigInt] {
        let value = |n| {
            if ty == LogicalType::Integer { Value::Integer(n as i32) } else { Value::BigInt(n) }
        };
        let flat = Vector::from_values(ty.clone(), &[value(-7), value(3), Value::Null]).unwrap();
        let dictionary = Vector::dictionary(vec![2, 0, 1, 0], flat.clone()).unwrap();
        let selected = flat.gather(&[1, 0, 2]).unwrap();
        let constant = Vector::constant(ty.clone(), value(-7), 1024);
        let bound = registry
            .view()
            .bind_scalar(
                "abs",
                &brew_expr::function::Signature {
                    arguments: vec![ty.clone()],
                    returns: ty.clone(),
                },
            )
            .unwrap()
            .unwrap();
        let evaluate = |input: &Vector| bound.evaluate(&[input], input.len()).unwrap();
        let values = |input: &Vector| evaluate(input).iter().collect::<Vec<_>>();
        assert_eq!(values(&flat), [value(7), value(3), Value::Null]);
        assert_eq!(values(&dictionary), [Value::Null, value(7), value(3), value(7)]);
        assert_eq!(values(&selected), [value(3), value(7), Value::Null]);

        let result = evaluate(&constant);
        assert_eq!(result.len(), constant.len());
        assert_eq!(result.constant_value(), Some(&value(7)));
        assert!(result.none_null());
    }
    let input = Vector::flat(LogicalType::Integer, Data::Int32(vec![i32::MIN, -7].into()))
        .unwrap()
        .with_validity(Validity::from_run(&[false, true]));
    let function = registry
        .view()
        .bind_scalar(
            "abs",
            &brew_expr::function::Signature {
                arguments: vec![LogicalType::Integer],
                returns: LogicalType::Integer,
            },
        )
        .unwrap()
        .unwrap();
    let answer = function.evaluate(&[&input], 2).unwrap();
    assert_eq!(answer.value_at(0), Value::Null);
    assert_eq!(answer.value_at(1), Value::Integer(7));
    let bad = Vector::constant(LogicalType::Integer, Value::Integer(i32::MIN), 1);
    let error = function.evaluate(&[&bad], 1).unwrap_err();
    assert_eq!(error.message(), "Overflow on abs(-2147483648)");
}
