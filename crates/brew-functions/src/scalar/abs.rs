#[cfg(test)]
mod tests {
    use crate::scalar::register_all;
    use brew_common::LogicalType;
    use brew_common::Value;
    use brew_expr::function::FunctionRegistry;
    use brew_vector::Vector;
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
}
