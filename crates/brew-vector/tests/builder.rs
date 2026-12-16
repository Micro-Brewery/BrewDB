//! Retained memory and completed prefixes of charged column builders.
use brew_common::{LogicalType, Value, memory::MemoryControl};
use brew_vector::{Builder, Data};

#[test]
fn failed_growth_keeps_the_column_and_reservation() {
    let memory = MemoryControl::new(Some(64), None);
    let mut held = memory.reservation();
    let mut column = Builder::new(LogicalType::Integer, 0);
    for i in 0..16 {
        column.push_reserved(&Value::Integer(i), &mut held).unwrap();
    }
    assert_eq!(held.bytes(), 64);
    assert!(column.push_reserved(&Value::Integer(16), &mut held).is_err());
    assert_eq!(column.len(), 16);
    assert_eq!(held.bytes(), 64);
    let (page, bytes) = column.prefix(16).unwrap();
    assert_eq!(page.value_at(15), Value::Integer(15));
    let snapshot = column.vector().unwrap();
    let (Some(Data::Int32(left)), Some(Data::Int32(right))) = (snapshot.data(), page.data()) else {
        panic!("expected two flat integer columns");
    };
    assert!(left.same_window(right));
    drop(snapshot);
    drop(page);
    memory.set_limit(None);
    column.push_reserved(&Value::Integer(16), &mut held).unwrap();
    assert_eq!(held.bytes(), 128);
    let (larger, retained) = column.prefix(17).unwrap();
    drop(column);
    assert_eq!(retained, larger.footprint());
    assert_eq!(retained - bytes, 64);
    assert_eq!(larger.value_at(16), Value::Integer(16));
}

#[test]
fn inline_strings_share_the_view_budget_and_long_strings_pay_for_the_arena() {
    let memory = MemoryControl::new(Some(256), None);
    let mut held = memory.reservation();
    let mut column = Builder::new(LogicalType::Varchar, 0);
    column.push_reserved(&Value::Varchar("a".repeat(12)), &mut held).unwrap();
    assert_eq!(held.bytes(), 256);
    let text = Value::Varchar("b".repeat(200));
    assert!(column.push_reserved(&text, &mut held).is_err());
    assert_eq!(column.len(), 1);
    memory.set_limit(None);
    column.push_reserved(&text, &mut held).unwrap();
    assert_eq!(held.bytes(), 456);
    column.push_reserved(&Value::Null, &mut held).unwrap();
    let (prefix, bytes) = column.prefix(2).unwrap();
    assert_eq!(prefix.len(), 2);
    assert_eq!(prefix.footprint(), bytes);
    assert_eq!(prefix.value_at(1), text);
    assert_eq!(column.value_at(2).unwrap(), Value::Null);
    let (full, retained) = column.prefix(3).unwrap();
    drop(column);
    assert_eq!(retained, full.footprint());
    assert_eq!(full.value_at(2), Value::Null);
}
