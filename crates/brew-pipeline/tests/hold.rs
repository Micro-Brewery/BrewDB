use brew_common::{LogicalType, Value};
use brew_vector::{Chunk, Vector};

use super::Held;

fn coded(indices: Vec<u32>, values: &[i64]) -> Chunk {
    let values: Vec<Value> = values.iter().map(|value| Value::BigInt(*value)).collect();
    let dictionary = Vector::from_values(LogicalType::BigInt, &values).unwrap();
    Chunk::new(vec![Vector::dictionary(indices, dictionary).unwrap()]).unwrap()
}

/// Two selections over different stored columns share no layout, so they are flattened and
/// laid end to end, in the order they arrived.
#[test]
fn pieces_with_nothing_in_common_are_flattened_into_one() {
    let mut held = Held::default();
    let mut first = coded(vec![1, 0], &[7, 8]);
    let mut second = coded(vec![2], &[4, 5, 6]);
    assert!(Held::wants(&first));
    assert!(held.take(&mut first).unwrap().is_none());
    assert!(first.is_empty());
    assert!(held.take(&mut second).unwrap().is_none());

    let out = held.out().unwrap();
    assert!(held.is_empty());
    assert_eq!(out.len(), 1);
    let values: Vec<Value> = out[0].columns()[0].iter().collect();
    assert_eq!(values, vec![Value::BigInt(8), Value::BigInt(7), Value::BigInt(6)]);
}

/// The same constant in every piece stays one constant over all of their rows.
#[test]
fn a_constant_in_every_piece_stays_a_constant() {
    let mut held = Held::default();
    for rows in [3, 5] {
        let null = Vector::constant(LogicalType::BigInt, Value::Null, rows);
        let mut chunk = Chunk::new(vec![null]).unwrap();
        assert!(held.take(&mut chunk).unwrap().is_none());
    }
    let out = held.out().unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].len(), 8);
    assert_eq!(out[0].columns()[0].constant_value(), Some(&Value::Null));
}

/// Selections over different string columns are laid into one arena, nulls and long strings
/// kept where they were.
#[test]
fn string_pieces_are_laid_into_one_arena() {
    let long = "a string well past what fits inline in a view".to_string();
    let text = |values: &[Option<&str>]| {
        let values: Vec<Value> = values
            .iter()
            .map(|value| value.map_or(Value::Null, |text| Value::Varchar(text.into())))
            .collect();
        Vector::from_values(LogicalType::Varchar, &values).unwrap()
    };
    let mut held = Held::default();
    let first = text(&[Some("x"), Some(&long), None]);
    let second = text(&[None, Some("short")]);
    let mut a = Chunk::new(vec![Vector::dictionary(vec![1, 2, 0], first).unwrap()]).unwrap();
    let mut b = Chunk::new(vec![Vector::dictionary(vec![1, 0], second).unwrap()]).unwrap();
    assert!(held.take(&mut a).unwrap().is_none());
    assert!(held.take(&mut b).unwrap().is_none());

    let out = held.out().unwrap();
    assert_eq!(out.len(), 1);
    let values: Vec<Value> = out[0].columns()[0].iter().collect();
    assert_eq!(
        values,
        vec![
            Value::Varchar(long.clone()),
            Value::Null,
            Value::Varchar("x".into()),
            Value::Varchar("short".into()),
            Value::Null,
        ]
    );
}

#[test]
fn an_empty_chunk_is_not_held() {
    assert!(!Held::wants(&Chunk::empty(&[LogicalType::BigInt])));
}
