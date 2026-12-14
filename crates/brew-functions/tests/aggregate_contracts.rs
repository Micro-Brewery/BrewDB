//! Contract execution, native admission and immutable selection must agree.
use brew_common::{LogicalType, StateKey, Value};
use brew_expr::function::Signature;
#[cfg(target_arch = "x86_64")]
use brew_functions::aggregate::Accumulator;
use brew_functions::aggregate::{builtin_functions, ordered_name};
use brew_functions::registry::FunctionRegistry;
use brew_vector::Vector;

#[test]
fn bound_states_merge_partial_totals_and_check_argument_types() {
    let view = builtin_functions().unwrap();
    let signature =
        Signature { arguments: vec![LogicalType::Integer], returns: LogicalType::Double };
    let selected = view
        .bind_aggregate(
            "avg",
            &signature,
            &brew_functions::aggregate::registration::native_options(
                "avg",
                signature.arguments.len(),
            )
            .unwrap(),
        )
        .unwrap()
        .unwrap();
    let definition = selected.aggregate().unwrap();
    assert_eq!(definition.builtin_lowering(), Some("avg"));
    let mut left = definition.create_state();
    let mut right = definition.create_state();
    let values =
        Vector::from_values(LogicalType::Integer, &[Value::Integer(2), Value::Null]).unwrap();
    left.update(&[&values], 2).unwrap();
    let more =
        Vector::from_values(LogicalType::Integer, &[Value::Integer(4), Value::Integer(9)]).unwrap();
    right.update(&[&more], 2).unwrap();
    left.merge(right.as_ref()).unwrap();
    assert_eq!(left.finalize().unwrap(), Value::Double(5.0));
    assert!(left.update(&[&values], 1).is_err());
    let count_signature =
        Signature { arguments: vec![LogicalType::Integer], returns: LogicalType::BigInt };
    let count = view
        .bind_aggregate(
            "count",
            &count_signature,
            &brew_functions::aggregate::registration::native_options(
                "count",
                count_signature.arguments.len(),
            )
            .unwrap(),
        )
        .unwrap()
        .unwrap();
    let incompatible = count.aggregate().unwrap().create_state();
    assert!(left.merge(incompatible.as_ref()).is_err());
}

#[test]
fn ordered_calls_keep_their_lowering_and_do_not_share_plain_state() {
    let view = builtin_functions().unwrap();
    let signature = Signature {
        arguments: vec![LogicalType::Integer],
        returns: LogicalType::list(LogicalType::Integer),
    };
    let ordered =
        ordered_name("list", 1, &[StateKey { column: 0, descending: true, nulls_first: false }]);
    let bound = view
        .bind_aggregate(
            "list",
            &signature,
            &brew_functions::aggregate::registration::native_options(
                &ordered,
                signature.arguments.len(),
            )
            .unwrap(),
        )
        .unwrap()
        .unwrap();
    let plain = view
        .bind_aggregate(
            "list",
            &signature,
            &brew_functions::aggregate::registration::native_options(
                "list",
                signature.arguments.len(),
            )
            .unwrap(),
        )
        .unwrap()
        .unwrap();
    assert_ne!(bound.id(), plain.id());
    assert_eq!(bound.aggregate().unwrap().builtin_lowering(), Some(ordered.as_str()));
    let mut state = bound.aggregate().unwrap().create_state();
    let values =
        Vector::from_values(LogicalType::Integer, &[Value::Integer(1), Value::Integer(3)]).unwrap();
    state.update(&[&values], 2).unwrap();
    assert_eq!(
        state.finalize().unwrap(),
        Value::List {
            element: LogicalType::Integer,
            values: vec![Value::Integer(3), Value::Integer(1)]
        }
    );
    assert!(
        view.bind_aggregate(
            "list",
            &signature,
            &brew_functions::registry::AggregateOptions {
                arguments: 99,
                order: vec![],
                export_state: false
            }
        )
        .is_err()
    );
}

#[test]
fn factory_aliases_and_snapshot_conflicts_retain_selected_identity() {
    let mut registry = FunctionRegistry::default();
    brew_functions::aggregate::register_all(&mut registry).unwrap();
    let view = registry.view();
    let signature =
        Signature { arguments: vec![LogicalType::Integer], returns: LogicalType::Double };
    let canonical = view
        .bind_aggregate(
            "avg",
            &signature,
            &brew_functions::aggregate::registration::native_options(
                "avg",
                signature.arguments.len(),
            )
            .unwrap(),
        )
        .unwrap()
        .unwrap();
    let alias = view
        .bind_aggregate(
            "mean",
            &signature,
            &brew_functions::aggregate::registration::native_options(
                "avg",
                signature.arguments.len(),
            )
            .unwrap(),
        )
        .unwrap()
        .unwrap();
    assert_eq!(canonical.id(), alias.id());
    assert!(brew_functions::aggregate::register_all(&mut registry).is_err());
    assert_eq!(
        view.bind_aggregate(
            "avg",
            &signature,
            &brew_functions::aggregate::registration::native_options(
                "avg",
                signature.arguments.len()
            )
            .unwrap()
        )
        .unwrap()
        .unwrap()
        .id(),
        canonical.id()
    );
}

#[test]
fn count_star_consumes_rows_without_arguments() {
    let view = builtin_functions().unwrap();
    let signature = Signature { arguments: vec![], returns: LogicalType::BigInt };
    let bound = view
        .bind_aggregate(
            "count_star",
            &signature,
            &brew_functions::aggregate::registration::native_options(
                "count_star",
                signature.arguments.len(),
            )
            .unwrap(),
        )
        .unwrap()
        .unwrap();
    let mut state = bound.aggregate().unwrap().create_state();
    assert_eq!(state.finalize().unwrap(), Value::BigInt(0));
    state.update(&[], 12).unwrap();
    assert_eq!(state.finalize().unwrap(), Value::BigInt(12));
}

#[test]
#[cfg(target_arch = "x86_64")]
fn native_state_retains_the_accepted_inline_abi() {
    assert_eq!(size_of::<Accumulator>(), 32);
    assert_eq!(align_of::<Accumulator>(), 16);
}
