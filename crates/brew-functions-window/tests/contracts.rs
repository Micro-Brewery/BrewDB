//! Definition leases and caller-selected frames are independent of an execution operator.
use brew_common::{FunctionRules, LogicalType, Value};
use brew_expr::function::{
    FunctionRegistry, Signature, WindowContext, WindowFrame, WindowPosition,
};
use brew_vector::Vector;

fn context(row: usize, length: usize) -> WindowContext<'static> {
    WindowContext {
        row,
        position: WindowPosition {
            row_number: row + 1,
            rank: row + 1,
            dense_rank: row + 1,
            peer_end: row + 1,
            length,
        },
        frame: WindowFrame::Range(0..length),
        ignore_nulls: false,
        rules: FunctionRules::Pin,
    }
}

#[test]
fn aliases_share_a_lease_and_old_views_keep_their_own_version() {
    let mut registry = FunctionRegistry::default();
    let before = registry.view();
    brew_functions_window::register_all(&mut registry).unwrap();
    let view = registry.view();
    assert!(!before.contains("dense_rank"));
    let signature = Signature { arguments: vec![], returns: LogicalType::BigInt };
    let canonical = view.bind_window("dense_rank", &signature).unwrap().unwrap();
    let alias = view.bind_window("RANK_DENSE", &signature).unwrap().unwrap();
    assert_eq!(canonical.id(), alias.id());
    assert_eq!(canonical.version(), alias.version());
    assert!(canonical.scalar().is_err());
    assert!(canonical.aggregate().is_err());
    let wrong = Signature { arguments: vec![], returns: LogicalType::Double };
    assert!(view.bind_window("rank", &wrong).unwrap().is_none());
    let version = view.version();
    assert!(brew_functions_window::register_all(&mut registry).is_err());
    assert_eq!(registry.view().version(), version);
    drop(registry);
    drop(view);
    let mut row = context(2, 4);
    row.position.dense_rank = 2;
    assert_eq!(canonical.window().unwrap().evaluate_frame(&[], &row).unwrap(), Value::BigInt(2));
}

#[test]
fn value_selection_obeys_the_supplied_order_exclusions_and_null_policy() {
    let view = brew_functions_window::builtin_functions().unwrap();
    let signature = Signature {
        arguments: vec![LogicalType::BigInt, LogicalType::BigInt],
        returns: LogicalType::BigInt,
    };
    let function = view.bind_window("nth_value", &signature).unwrap().unwrap();
    let values = Vector::from_values(
        LogicalType::BigInt,
        &[Value::BigInt(10), Value::Null, Value::BigInt(30), Value::BigInt(40)],
    )
    .unwrap();
    let counts = Vector::constant(LogicalType::BigInt, Value::BigInt(2), 4);
    let mut row = context(0, 4);
    row.frame = WindowFrame::Selected(&[3, 1, 2]);
    assert_eq!(
        function.window().unwrap().evaluate_frame(&[&values, &counts], &row).unwrap(),
        Value::Null
    );
    row.ignore_nulls = true;
    assert_eq!(
        function.window().unwrap().evaluate_frame(&[&values, &counts], &row).unwrap(),
        Value::BigInt(30)
    );
    let zero = Vector::constant(LogicalType::BigInt, Value::BigInt(0), 4);
    assert_eq!(
        function.window().unwrap().evaluate_frame(&[&values, &zero], &row).unwrap(),
        Value::Null
    );
    row.rules = FunctionRules::Postgres;
    assert_eq!(
        function.window().unwrap().evaluate_frame(&[&values, &zero], &row).unwrap_err().message(),
        "argument of nth_value must be greater than zero"
    );
    let wrong_type = Vector::constant(LogicalType::Integer, Value::Integer(2), 4);
    assert!(function.window().unwrap().evaluate_frame(&[&values, &wrong_type], &row).is_err());
}

#[test]
fn shifts_preserve_null_offsets_defaults_and_extreme_negative_offsets() {
    let view = brew_functions_window::builtin_functions().unwrap();
    let signature =
        Signature { arguments: vec![LogicalType::BigInt; 3], returns: LogicalType::BigInt };
    let function = view.bind_window("lag", &signature).unwrap().unwrap();
    let values = Vector::from_values(
        LogicalType::BigInt,
        &[Value::BigInt(10), Value::Null, Value::BigInt(30)],
    )
    .unwrap();
    let offsets = Vector::from_values(
        LogicalType::BigInt,
        &[Value::BigInt(-1), Value::Null, Value::BigInt(i64::MIN)],
    )
    .unwrap();
    let defaults = Vector::constant(LogicalType::BigInt, Value::BigInt(-1), 3);
    let mut row = context(0, 3);
    row.ignore_nulls = true;
    assert_eq!(
        function.window().unwrap().evaluate_frame(&[&values, &offsets, &defaults], &row).unwrap(),
        Value::BigInt(30)
    );
    row.row = 1;
    assert_eq!(
        function.window().unwrap().evaluate_frame(&[&values, &offsets, &defaults], &row).unwrap(),
        Value::Null
    );
    row.row = 2;
    assert_eq!(
        function.window().unwrap().evaluate_frame(&[&values, &offsets, &defaults], &row).unwrap(),
        Value::BigInt(-1)
    );
}

#[test]
fn partition_fill_retains_typed_interpolation_and_empty_partitions() {
    let view = brew_functions_window::builtin_functions().unwrap();
    let signature =
        Signature { arguments: vec![LogicalType::BigInt], returns: LogicalType::BigInt };
    let function = view.bind_window("fill", &signature).unwrap().unwrap();
    let values = Vector::from_values(
        LogicalType::BigInt,
        &[Value::BigInt(10), Value::Null, Value::BigInt(30)],
    )
    .unwrap();
    let keys = Vector::from_values(
        LogicalType::BigInt,
        &[Value::BigInt(0), Value::BigInt(1), Value::BigInt(2)],
    )
    .unwrap();
    let result = function.window().unwrap().evaluate_partition(&[&values], &keys).unwrap().unwrap();
    assert_eq!(result.value_at(1), Value::BigInt(20));
    let empty = Vector::from_values(LogicalType::BigInt, &[]).unwrap();
    assert_eq!(
        function.window().unwrap().evaluate_partition(&[&empty], &empty).unwrap().unwrap().len(),
        0
    );
}

#[test]
fn a_null_or_invalid_nth_count_is_answered_before_frame_ordering() {
    use brew_functions_window::{kind::Picks, value::picked};
    let order = || -> brew_common::Result<std::iter::Empty<usize>> {
        Err(brew_common::Error::internal("frame ordering must remain unevaluated"))
    };
    assert_eq!(
        picked(
            Picks::Nth,
            Some(&Value::Null),
            FunctionRules::Postgres,
            false,
            order,
            |_| false,
            |_| Value::Null,
        )
        .unwrap(),
        Value::Null
    );
    assert_eq!(
        picked(
            Picks::Nth,
            Some(&Value::BigInt(0)),
            FunctionRules::Postgres,
            false,
            order,
            |_| false,
            |_| Value::Null,
        )
        .unwrap_err()
        .message(),
        "argument of nth_value must be greater than zero"
    );
}
