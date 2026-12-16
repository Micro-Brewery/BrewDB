//! Nested functions bound through the public registry.
use brew_common::{LogicalType as T, Session, Value, random::Generator};
use brew_expr::function::{Signature, Volatility};
use brew_functions::common::{FunctionRegistry, ScalarBindContext};
use brew_vector::Vector;
use std::sync::Arc;
fn view() -> brew_functions::common::FunctionView {
    let mut registry = FunctionRegistry::default();
    brew_functions::nested::register_all(&mut registry).unwrap();
    registry.view()
}
#[test]
fn aliases_retain_the_selected_implementation_without_the_registry() {
    let view = view();
    let signature = Signature { arguments: vec![T::list(T::Integer)], returns: T::BigInt };
    let first = view.bind_scalar("length", &signature).unwrap().unwrap();
    let alias = view.bind_scalar("len", &signature).unwrap().unwrap();
    assert_eq!(first.id(), alias.id());
    assert!(alias.descriptor().aliases.iter().any(|a| a == "len"));
    drop(view);
    let values = Vector::from_values(
        T::list(T::Integer),
        &[
            Value::List { element: T::Integer, values: vec![Value::Integer(1), Value::Null] },
            Value::Null,
            Value::List { element: T::Integer, values: vec![] },
        ],
    )
    .unwrap()
    .gather(&[2, 0, 1, 0])
    .unwrap();
    let result = alias.evaluate(&[&values], 4).unwrap();
    assert_eq!(
        (0..4).map(|i| result.value_at(i)).collect::<Vec<_>>(),
        [Value::BigInt(0), Value::BigInt(2), Value::Null, Value::BigInt(2)]
    );
}
#[test]
fn typed_templates_refuse_an_incorrect_return_type() {
    let view = view();
    assert!(
        view.bind_scalar(
            "length",
            &Signature { arguments: vec![T::list(T::Integer)], returns: T::Boolean }
        )
        .unwrap()
        .is_none()
    );
    assert!(
        view.bind_scalar(
            "map_keys",
            &Signature {
                arguments: vec![T::Map(Box::new(T::Varchar), Box::new(T::Integer))],
                returns: T::list(T::Integer),
            }
        )
        .unwrap()
        .is_none()
    );
    let signature =
        Signature { arguments: vec![T::list(T::Integer), T::BigInt], returns: T::list(T::Integer) };
    let repeat = view.bind_scalar("repeat", &signature).unwrap().unwrap();
    let list = Vector::constant(
        T::list(T::Integer),
        Value::List { element: T::Integer, values: vec![Value::Integer(3), Value::Null] },
        3,
    );
    let count = Vector::constant(T::BigInt, Value::BigInt(2), 3);
    let result = repeat.evaluate(&[&list, &count], 3).unwrap();
    assert_eq!(
        result.value_at(2),
        Value::List {
            element: T::Integer,
            values: vec![Value::Integer(3), Value::Null, Value::Integer(3), Value::Null],
        }
    );
}
#[test]
fn pg_sampling_captures_a_connection_and_refuses_compiled_replay() {
    let view = view();
    let signature =
        Signature { arguments: vec![T::list(T::Integer)], returns: T::list(T::Integer) };
    assert!(view.bind_scalar("__brew_pgproc_array_shuffle", &signature).unwrap().is_none());
    let mut session = Session::default();
    session.set_random(Arc::new(Generator::default()));
    let context = ScalarBindContext { session: &session, sequence: None };
    let function = view
        .bind_scoped_scalar("__brew_pgproc_array_shuffle", &signature, context)
        .unwrap()
        .unwrap();
    assert_eq!(function.descriptor().volatility, Volatility::Volatile);
    assert!(!function.descriptor().retry_safe);
    assert!(!function.scalar().unwrap().supports_compiled_vcall());
    assert!(function.scalar().unwrap().builtin_lowering().is_none());
    assert!(
        view.bind_scoped_scalar(
            "__brew_pgproc_array_shuffle",
            &Signature { arguments: vec![T::Integer], returns: T::Integer },
            context
        )
        .unwrap()
        .is_none()
    );
    drop(session);
    drop(view);
    let list = Vector::constant(
        T::list(T::Integer),
        Value::List { element: T::Integer, values: (1..=10).map(Value::Integer).collect() },
        4,
    );
    let result = function.evaluate(&[&list], 4).unwrap();
    // Retain the original single draw for a constant batch, then replicate the same value.
    for row in 1..4 {
        assert_eq!(result.value_at(0), result.value_at(row));
    }
    let Value::List { mut values, .. } = result.value_at(0) else { panic!("list") };
    values.sort_by_key(|v| match v {
        Value::Integer(n) => *n,
        _ => 0,
    });
    assert_eq!(values, (1..=10).map(Value::Integer).collect::<Vec<_>>());
}
