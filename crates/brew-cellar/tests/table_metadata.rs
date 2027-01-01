//! Versioned table definitions independent of SQL catalogs and storage backends.
use brew_cellar::{
    Column, ColumnId, PartitionField, PartitionSpec, PartitionTransform, SortField, SortOrder,
    TableId, TableMetadata, TableMetadataParts, TableSchema, TtlSpec,
};
use brew_common::{ErrorKind, Field, LogicalType, TimeUnit};

const KEY: ColumnId = ColumnId::new(1);
const CLOCK: ColumnId = ColumnId::new(2);

fn definition() -> TableMetadataParts {
    TableMetadataParts {
        table_id: TableId::new_v7(),
        format_version: 1,
        features: Default::default(),
        schemas: vec![TableSchema {
            id: 1,
            columns: vec![
                Column {
                    id: KEY,
                    field: Field::non_null("id", LogicalType::Int64),
                },
                Column {
                    id: CLOCK,
                    field: Field::non_null(
                        "ts",
                        LogicalType::Timestamp {
                            unit: TimeUnit::Millisecond,
                            timezone: None,
                        },
                    ),
                },
            ],
        }],
        current_schema_id: 1,
        last_column_id: CLOCK,
        primary_key: vec![KEY],
        partition_specs: vec![PartitionSpec {
            id: 1,
            fields: vec![PartitionField {
                source_id: CLOCK,
                transform: PartitionTransform::Day,
            }],
        }],
        default_partition_spec_id: 1,
        sort_orders: vec![SortOrder {
            id: 1,
            fields: vec![SortField {
                source_id: CLOCK,
                descending: false,
                nulls_first: false,
            }],
        }],
        default_sort_order_id: 1,
        ttl: Some(TtlSpec {
            timestamp_column_id: CLOCK,
            retention_ms: 1000,
        }),
        properties: Default::default(),
    }
}

fn reject(mutator: fn(&mut TableMetadataParts)) {
    let mut parts = definition();
    mutator(&mut parts);
    assert_eq!(
        TableMetadata::try_new(parts).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
}

#[test]
fn unsupported_requirements_are_checked_by_access_mode() {
    let mut parts = definition();
    TableMetadata::try_new(parts.clone())
        .unwrap()
        .validate_write()
        .unwrap();
    parts.features.writer.insert("future_writer".into());
    let table = TableMetadata::try_new(parts.clone()).unwrap();
    assert_eq!(
        table.validate_write().unwrap_err().kind(),
        ErrorKind::Unsupported
    );
    parts.features.reader.insert("future_reader".into());
    assert_eq!(
        TableMetadata::try_new(parts).unwrap_err().kind(),
        ErrorKind::Unsupported
    );
    let mut parts = definition();
    parts.format_version = 2;
    assert_eq!(
        TableMetadata::try_new(parts).unwrap_err().kind(),
        ErrorKind::Unsupported
    );
    reject(|p| {
        p.features.reader.insert(" ".into());
    });
}

#[test]
fn stable_ids_survive_reorder_and_rename_but_not_drop() {
    let mut parts = definition();
    let mut next = parts.schemas[0].clone();
    next.id = 2;
    next.columns.swap(0, 1);
    next.columns[1].field.name = "key".into();
    parts.schemas.push(next.clone());
    parts.current_schema_id = 2;
    let table = TableMetadata::try_new(parts.clone()).unwrap();
    assert_eq!(
        table.current_schema().column(KEY).unwrap().field.name,
        "key"
    );
    assert_eq!(
        table.schema(1).unwrap().column(KEY).unwrap().field.name,
        "id"
    );

    let dropped = next.columns.remove(0);
    next.id = 3;
    parts.schemas.push(next.clone());
    parts.current_schema_id = 3;
    parts.ttl = None;
    // Historical definitions still refer to ts. New files cannot use those defaults.
    assert!(TableMetadata::try_new(parts.clone()).is_err());
    parts.partition_specs.push(PartitionSpec {
        id: 2,
        fields: vec![],
    });
    parts.default_partition_spec_id = 2;
    parts.sort_orders.push(SortOrder {
        id: 2,
        fields: vec![],
    });
    parts.default_sort_order_id = 2;
    let table = TableMetadata::try_new(parts.clone()).unwrap();
    assert_eq!(table.partition_spec(1).unwrap().fields[0].source_id, CLOCK);
    assert!(table.current_schema().column(CLOCK).is_none());

    next.id = 4;
    next.columns.push(dropped);
    parts.schemas.push(next);
    parts.current_schema_id = 4;
    assert!(TableMetadata::try_new(parts.clone()).is_err());
    parts.schemas.last_mut().unwrap().columns[1].id = ColumnId::new(3);
    assert!(TableMetadata::try_new(parts.clone()).is_err());
    parts.last_column_id = ColumnId::new(3);
    TableMetadata::try_new(parts).unwrap();
}

#[test]
fn schema_and_key_constraints() {
    reject(|p| p.table_id = TableId::from_u128(0));
    reject(|p| p.current_schema_id = 8);
    reject(|p| p.schemas.push(p.schemas[0].clone()));
    reject(|p| p.schemas[0].columns[1].field.name = "id".into());
    reject(|p| p.schemas[0].columns[1].id = KEY);
    reject(|p| p.schemas[0].columns[0].field.nullable = true);
    reject(|p| p.primary_key.push(KEY));
    reject(|p| p.primary_key.push(ColumnId::new(8)));
    reject(|p| p.last_column_id = KEY);
    reject(|p| {
        let mut next = p.schemas[0].clone();
        next.id = 2;
        next.columns[0].field.logical_type = LogicalType::Int32;
        p.schemas.push(next);
        p.current_schema_id = 2;
    });
}

#[test]
fn partition_sort_and_ttl_must_resolve() {
    reject(|p| p.default_partition_spec_id = 8);
    reject(|p| p.default_sort_order_id = 8);
    reject(|p| p.partition_specs.push(p.partition_specs[0].clone()));
    reject(|p| p.sort_orders.push(p.sort_orders[0].clone()));
    reject(|p| p.partition_specs[0].fields[0].source_id = KEY);
    reject(|p| p.partition_specs[0].fields[0].transform = PartitionTransform::Bucket(0));
    reject(|p| p.sort_orders[0].fields[0].source_id = ColumnId::new(9));
    reject(|p| p.ttl.as_mut().unwrap().timestamp_column_id = KEY);
    reject(|p| p.ttl.as_mut().unwrap().retention_ms = 0);
    reject(|p| p.schemas[0].columns[1].field.nullable = true);
}

#[test]
fn evolution_requires_total_order_preserving_conversions() {
    use LogicalType::*;
    let evolve = |old, new| {
        let mut parts = definition();
        parts.primary_key.clear();
        parts.schemas[0].columns[0].field.logical_type = old;
        let mut next = parts.schemas[0].clone();
        next.id = 2;
        next.columns[0].field.logical_type = new;
        parts.current_schema_id = 2;
        parts.schemas.push(next);
        TableMetadata::try_new(parts)
    };
    let stamp = |unit| Timestamp {
        unit,
        timezone: None,
    };
    assert!(evolve(Int32, Int64).is_ok());
    assert!(evolve(Date32, stamp(TimeUnit::Nanosecond)).is_err());
    assert!(evolve(stamp(TimeUnit::Millisecond), stamp(TimeUnit::Nanosecond)).is_err());
    assert!(
        evolve(
            Int32,
            Decimal128 {
                precision: 12,
                scale: -1
            }
        )
        .is_err()
    );
    assert!(evolve(Int64, Float64).is_err());
    assert!(
        evolve(
            List(Box::new(stamp(TimeUnit::Second))),
            List(Box::new(stamp(TimeUnit::Nanosecond)))
        )
        .is_err()
    );
}

#[test]
fn table_id_roundtrip_and_ordering() {
    assert_eq!(size_of::<TableId>(), size_of::<u128>());
    assert_eq!(align_of::<TableId>(), align_of::<u128>());

    let nil = TableId::nil();
    assert!(nil.is_nil());
    assert_eq!(nil.as_u128(), 0);
    assert_eq!(nil.to_string(), "00000000-0000-0000-0000-000000000000");
    assert_eq!(nil.to_string().parse::<TableId>().unwrap(), nil);

    let id = TableId::new_v7();
    assert!(!id.is_nil());
    assert_eq!(id.version(), 7);
    assert_eq!(id.variant(), 0b10);
    assert!(id.timestamp_ms() > 1_700_000_000_000);

    let bytes = id.to_bytes();
    assert_eq!(TableId::from_bytes(bytes), id);
    assert_eq!(TableId::from_u128(id.as_u128()), id);

    let canonical = id.to_string();
    assert_eq!(canonical.len(), 36);
    assert_eq!(canonical.parse::<TableId>().unwrap(), id);
    assert_eq!(
        canonical.to_ascii_uppercase().parse::<TableId>().unwrap(),
        id
    );

    let compact = canonical.replace('-', "");
    assert_eq!(compact.len(), 32);
    assert_eq!(compact.parse::<TableId>().unwrap(), id);

    assert!("not-a-uuid".parse::<TableId>().is_err());
    assert!(
        "00000000_0000_0000_0000_000000000000"
            .parse::<TableId>()
            .is_err()
    );
    assert!(
        "zzzzzzzz-zzzz-zzzz-zzzz-zzzzzzzzzzzz"
            .parse::<TableId>()
            .is_err()
    );
    let mut seq_ids = Vec::with_capacity(512);
    for _ in 0..512 {
        seq_ids.push(TableId::new_v7());
    }
    for pair in seq_ids.windows(2) {
        assert!(
            pair[0] < pair[1],
            "sequential UUIDv7 TableIds must be strictly increasing"
        );
    }
}

#[test]
fn column_id_boundaries() {
    assert_eq!(size_of::<ColumnId>(), size_of::<u32>());
    let col = ColumnId::new(3);
    assert_eq!(col.next_checked(), Some(ColumnId::new(4)));
    assert_eq!(col.checked_add(10), Some(ColumnId::new(13)));
    assert_eq!(col.checked_sub(3), Some(ColumnId::ZERO));
    assert_eq!(col.checked_sub(4), None);
    assert_eq!(ColumnId::MAX.next_checked(), None);
    assert_eq!("3".parse::<ColumnId>().unwrap(), col);
}
