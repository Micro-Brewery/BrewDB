use brew_common::{Field, LogicalType};
use brew_expr::{BoundSchema, ColumnBinding};

fn two() -> BoundSchema {
    BoundSchema::numbered(
        vec![Field::new("a", LogicalType::Integer), Field::new("b", LogicalType::Varchar)],
        7,
    )
}

#[test]
fn a_numbered_schema_binds_its_columns_in_order() {
    let schema = two();
    assert_eq!(schema.position_of(ColumnBinding::new(7, 0)), Some(0));
    assert_eq!(schema.position_of(ColumnBinding::new(7, 1)), Some(1));
    assert_eq!(schema.position_of(ColumnBinding::new(7, 2)), None);
    assert_eq!(schema.position_of(ColumnBinding::new(6, 0)), None);
}

#[test]
fn a_schema_reports_its_names_and_types_in_output_order() {
    let schema = two();
    assert_eq!(schema.names(), vec!["a".to_string(), "b".to_string()]);
    assert_eq!(schema.types(), vec![LogicalType::Integer, LogicalType::Varchar]);
    assert_eq!(schema.width(), 2);
}

/// Two tables that both number their columns from zero is the ordinary case, and it is the case
/// a join would get wrong if the position were the whole of the answer.
#[test]
fn concatenating_keeps_both_sides_distinguishable() {
    let left = BoundSchema::numbered(vec![Field::new("id", LogicalType::Integer)], 0);
    let right = BoundSchema::numbered(vec![Field::new("id", LogicalType::Integer)], 1);
    let joined = BoundSchema::concat(&left, &right);
    assert_eq!(joined.width(), 2);
    assert_eq!(joined.position_of(ColumnBinding::new(0, 0)), Some(0));
    assert_eq!(joined.position_of(ColumnBinding::new(1, 0)), Some(1));
}

#[test]
fn a_schema_whose_halves_disagree_is_caught() {
    let error = BoundSchema::new(vec![Field::new("a", LogicalType::Integer)], Vec::new())
        .expect_err("one field and no bindings");
    assert!(error.message().contains("1 fields and 0 bindings"), "{error}");
}
