use brew_cellar::{
    Column, FileEntry, FileSeq, GenerationId, PartitionField, PartitionSpec, PartitionTransform,
    SortField, SortOrder, TableMetadata, TableMetadataParts, TableSchema,
};
use brew_common::{ColumnId, Field, LogicalType, SequenceNumber, TableId};
use std::num::NonZeroU64;

fn table() -> TableMetadata {
    // Replace a partition and sort source while retaining the old definitions.
    let schema = |id, name| TableSchema {
        id,
        columns: vec![Column {
            id: ColumnId::new(id),
            field: Field::new(name, LogicalType::Utf8, id == 2),
        }],
    };
    let spec = |id| PartitionSpec {
        id,
        fields: vec![PartitionField {
            source_id: ColumnId::new(id),
            transform: PartitionTransform::Identity,
        }],
    };
    let order = |id| SortOrder {
        id,
        fields: vec![SortField {
            source_id: ColumnId::new(id),
            descending: false,
            nulls_first: false,
        }],
    };
    TableMetadata::try_new(TableMetadataParts {
        table_id: TableId::new_v7(),
        format_version: 1,
        features: Default::default(),
        schemas: vec![schema(1, "region"), schema(2, "city")],
        current_schema_id: 2,
        last_column_id: ColumnId::new(2),
        primary_key: vec![],
        partition_specs: vec![spec(1), spec(2)],
        default_partition_spec_id: 2,
        sort_orders: vec![order(1), order(2)],
        default_sort_order_id: 2,
        ttl: None,
        properties: Default::default(),
    })
    .unwrap()
}

fn file() -> FileEntry {
    FileEntry {
        file_seq: FileSeq(NonZeroU64::MIN),
        generation_id: GenerationId(NonZeroU64::MIN),
        path: "data/file.vortex".into(),
        row_count: 1,
        byte_size: 1024,
        min_seq: SequenceNumber::new(3),
        max_seq: SequenceNumber::new(3),
        schema_id: 1,
        partition_spec_id: 1,
        sort_order_id: 1,
        partition: vec![Some(vec![])],
    }
}

#[test]
fn files_resolve_historical_layouts_and_preserve_null_tags() {
    let table = table();
    let mut entry = file();
    entry.validate(&table).unwrap();
    entry.partition.clear();
    assert!(entry.validate(&table).is_err());
    entry.partition.push(None);
    assert!(entry.validate(&table).is_err());
    entry.schema_id = 2;
    entry.partition_spec_id = 2;
    entry.sort_order_id = 2;
    entry.validate(&table).unwrap();
    // A known definition may still refer to a source absent from this file.
    for (schema, spec, order) in [
        (2, 1, 1),
        (1, 2, 1),
        (1, 1, 2),
        (99, 1, 1),
        (1, 99, 1),
        (1, 1, 99),
    ] {
        let mut bad = file();
        bad.schema_id = schema;
        bad.partition_spec_id = spec;
        bad.sort_order_id = order;
        assert!(bad.validate(&table).is_err(), "{bad:?}");
    }
}

#[test]
fn rejects_invalid_relative_keys_and_out_of_range_locators() {
    let table = table();
    for path in [
        "",
        "/f",
        "d/",
        "./f",
        "../f",
        "d/../f",
        "d//f",
        "d/.brew-fs/f",
        "a\0b",
        "s3://bucket/f",
        "C:\\file",
    ] {
        let mut bad = file();
        bad.path = path.into();
        assert!(bad.validate(&table).is_err(), "{path:?}");
    }
    let mut entry = file();
    entry.row_count = u64::from(u32::MAX) + 1;
    entry.validate(&table).unwrap();
    entry.row_count += 1;
    assert!(entry.validate(&table).is_err());
    entry.row_count = 0;
    assert!(entry.validate(&table).is_err());
    entry.row_count = 1;
    entry.byte_size = 0;
    assert!(entry.validate(&table).is_err());
    for min in [-1, 0, 4] {
        let mut bad = file();
        bad.min_seq = SequenceNumber::new(min);
        assert!(bad.validate(&table).is_err());
    }
}
