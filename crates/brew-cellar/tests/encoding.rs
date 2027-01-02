//! Cellar table metadata wire compatibility, independent of the encoder.
use brew_cellar::{
    Checkpoint, Column, ColumnId, CommitNumber, GenerationId, PartitionField, PartitionSpec,
    PartitionTransform, SortField, SortOrder, TableId, TableMetadata, TableMetadataParts,
    TableSchema, TableState, TtlSpec,
};
use brew_common::{
    ConfigMutability, ConfigOptions, ErrorKind, Field, LogicalType, StructField, TimeUnit,
    config_namespace,
};

use std::num::{NonZeroU64, NonZeroUsize};

// One Int64 primary key, no TTL. Pin UUID byte order, all section lengths,
// type codes and the Castagnoli checksum independently of the production codec.
#[rustfmt::skip]
const V1: &[u8] = &[
    b'C', b'L', b'L', b'R', 1, 1, 16, 0, 89, 0, 0, 0, 0xf4, 0x74, 0x1b, 0x1a,
    0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0x7c, 0xde, 0x8f, 0xab, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab,
    1,0,0,0, 2,0,0,0, 3,0,0,0, 4,0,0,0, 5,0,0,0,
    1,128,2,  0,0,
    2,128,15, 1,2,0,0,0,1,3,0,0,0,2,b'i',b'd',0,5,
    3,128,5,  1,3,0,0,0,
    4,128,6,  1,4,0,0,0,0,
    5,128,6,  1,5,0,0,0,0,
    7,128,1,  0,
];
const KEY: ColumnId = ColumnId::new(3);
const TS: ColumnId = ColumnId::new(4);

fn parts() -> TableMetadataParts {
    TableMetadataParts {
        table_id: TableId::from_u128(0x0123_4567_89ab_7cde_8fab_0123_4567_89ab),
        format_version: 1,
        features: Default::default(),
        schemas: vec![TableSchema {
            id: 2,
            columns: vec![Column {
                id: KEY,
                field: Field::non_null("id", LogicalType::Int64),
            }],
        }],
        current_schema_id: 2,
        last_column_id: KEY,
        primary_key: vec![KEY],
        partition_specs: vec![PartitionSpec {
            id: 4,
            fields: vec![],
        }],
        default_partition_spec_id: 4,
        sort_orders: vec![SortOrder {
            id: 5,
            fields: vec![],
        }],
        default_sort_order_id: 5,
        ttl: None,
        properties: Default::default(),
    }
}

// Recompute the envelope after intentional edits to reach the body parser.
fn edited(edit: impl FnOnce(&mut Vec<u8>)) -> Vec<u8> {
    let mut bytes = V1.to_vec();
    edit(&mut bytes);
    let len = u32::try_from(bytes.len() - 16).unwrap();
    bytes[8..12].copy_from_slice(&len.to_le_bytes());
    let mut crc = u32::MAX;
    for &byte in bytes[..12].iter().chain(&bytes[16..]) {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ if crc & 1 != 0 { 0x82f6_3b78 } else { 0 };
        }
    }
    bytes[12..16].copy_from_slice(&(!crc).to_le_bytes());
    bytes
}

fn genesis(table: TableMetadata) -> TableState {
    TableState::new(
        table.into(),
        GenerationId(NonZeroU64::MIN),
        NonZeroUsize::MIN,
    )
}

#[test]
fn golden_genesis_checkpoint() {
    let manifest = edited(|bytes| {
        bytes.truncate(32);
        bytes[4] = 3;
        bytes.extend([1, 0]); // capacity, leaf count
    });
    let expected = edited(|bytes| {
        bytes.truncate(32);
        bytes[4] = 4;
        bytes.extend([0; 16]); // commit and sequence high-water mark
        bytes.extend(1u64.to_le_bytes());
        for frame in [V1, &manifest] {
            bytes.extend((frame.len() as u32).to_le_bytes());
            bytes.extend(frame);
        }
        bytes.push(0); // UUID count
    });
    let state = genesis(TableMetadata::decode(V1).unwrap());
    let cp = state.encode_checkpoint().unwrap();
    assert_eq!(cp.root, expected);
    assert!(cp.leaves.is_empty());
    for end in 0..expected.len() {
        assert!(Checkpoint::leaf_refs(&expected[..end]).is_err());
    }
}

#[test]
fn golden_v1_and_envelope_integrity() {
    let table = TableMetadata::try_new(parts()).unwrap();
    assert_eq!(table.encode().unwrap(), V1);
    assert_eq!(TableMetadata::decode(V1).unwrap(), table);
    assert_eq!(edited(|_| {}), V1);
    for end in 0..V1.len() {
        assert!(TableMetadata::decode(&V1[..end]).is_err());
    }
    let mut bytes = V1.to_vec();
    for i in 0..bytes.len() {
        bytes[i] ^= 1;
        assert!(TableMetadata::decode(&bytes).is_err(), "byte {i}");
        bytes[i] ^= 1;
    }
    bytes.push(0);
    assert!(TableMetadata::decode(&bytes).is_err());
}

#[test]
fn valid_checksum_does_not_bypass_validation() {
    for (offset, value) in [
        (4, 255),  // wrong object
        (6, 8),    // short header
        (36, 9),   // missing current schema
        (40, 1),   // column high-water mark too low
        (44, 0),   // missing default spec
        (48, 0),   // missing default order
        (53, 0),   // stripped required flag
        (59, 16),  // extra schema payload byte
        (71, 255), // invalid UTF-8
        (73, 2),   // invalid boolean
        (74, 255), // unknown logical type
        (79, 9),   // primary key column missing
    ] {
        assert!(
            TableMetadata::decode(&edited(|v| v[offset] = value)).is_err(),
            "byte {offset}"
        );
    }
    for bytes in [
        edited(|v| v[16..32].fill(0)),
        edited(|v| v.extend_from_within(101..)), // duplicate section
        edited(|v| v[83..101].rotate_left(9)),   // out of order
        edited(|v| {
            v.drain(75..83);
        }), // missing primary key section
        edited(|v| {
            v.splice(54..55, [0x82, 0]);
        }), // overlong length
        edited(|v| {
            v.splice(54..55, [255, 255, 255, 255, 16]);
        }), // u32 overflow
        edited(|v| {
            v.splice(59..61, [19, 255, 255, 255, 255, 15]);
        }), // u32::MAX schemas
        edited(|v| {
            v.splice(59..61, [16, 0x81, 0]);
        }), // noncanonical count
        edited(|v| {
            v[59] += 64;
            v.splice(74..74, [22; 64]);
        }), // too many List levels
    ] {
        assert!(TableMetadata::decode(&bytes).is_err());
    }
}

#[test]
fn extensions_and_features_respect_read_write_boundaries() {
    for bytes in [
        edited(|v| v[5] = 2),                              // wire version
        edited(|v| v[32] = 2),                             // format version
        edited(|v| v.extend_from_slice(&[8, 128, 1, 42])), // unknown required section
        edited(|v| {
            v.splice(54..57, [4, 1, 1, b'x', 0]);
        }), // required reader feature
    ] {
        assert_eq!(
            TableMetadata::decode(&bytes).unwrap_err().kind(),
            ErrorKind::Unsupported
        );
    }
    for bytes in [
        edited(|v| v.extend_from_slice(&[8, 0, 1, 42])), // unknown optional section
        edited(|v| {
            v.splice(54..57, [4, 0, 1, 1, b'x']);
        }), // required writer feature
    ] {
        let table = TableMetadata::decode(&bytes).unwrap();
        assert_eq!(table.current_schema(), &parts().schemas[0]);
        assert_eq!(
            table.validate_write().unwrap_err().kind(),
            ErrorKind::Unsupported
        );
        assert_eq!(table.encode().unwrap_err().kind(), ErrorKind::Unsupported);
    }
}

config_namespace! {
    struct TestConfig,
    prefix = "cellar"
    {
        pub rows: usize,
            default = 1024,
            mutability = ConfigMutability::DynamicSystem,
            table_overridable = true,
            description = "Rows per group";
    }
}

#[test]
fn schema_history_nested_types_and_registered_properties_round_trip() {
    use LogicalType::*;
    use PartitionTransform::*;

    let mut parts = parts();
    let mut next = parts.schemas[0].clone();
    next.id = 9;
    next.columns[0].field.name = "编号".repeat(32);
    next.columns.push(Column {
        id: TS,
        field: Field::non_null(
            "time",
            Timestamp {
                unit: TimeUnit::Nanosecond,
                timezone: Some("Asia/Shanghai".into()),
            },
        ),
    });
    let fields = [
        Null,
        Bool,
        Int8,
        Int16,
        Int32,
        Int64,
        Int128,
        UInt8,
        UInt16,
        UInt32,
        UInt64,
        Float32,
        Float64,
        Decimal128 {
            precision: 38,
            scale: 7,
        },
        Date32,
        Time64(TimeUnit::Microsecond),
        Time64(TimeUnit::Second),
        Timestamp {
            unit: TimeUnit::Millisecond,
            timezone: None,
        },
        Interval,
        Uuid,
        Utf8,
        Binary,
        FixedSizeBinary(257),
    ]
    .into_iter()
    .enumerate()
    .map(|(i, ty)| StructField::new(format!("f{i}"), ty, i % 2 == 0))
    .collect();
    next.columns.push(Column {
        id: ColumnId::new(5),
        field: Field::new("nested", List(Box::new(Struct(fields))), true),
    });
    parts.schemas.push(next);
    parts.current_schema_id = 9;
    parts.last_column_id = ColumnId::new(5);
    parts.partition_specs.push(PartitionSpec {
        id: 10,
        fields: [
            (KEY, Identity),
            (TS, Year),
            (TS, Month),
            (TS, Day),
            (TS, Hour),
            (KEY, Bucket(300)),
            (KEY, Truncate(11)),
        ]
        .into_iter()
        .map(|(source_id, transform)| PartitionField {
            source_id,
            transform,
        })
        .collect(),
    });
    parts.default_partition_spec_id = 10;
    parts.sort_orders.push(SortOrder {
        id: 11,
        fields: vec![
            SortField {
                source_id: TS,
                descending: true,
                nulls_first: false,
            },
            SortField {
                source_id: KEY,
                descending: false,
                nulls_first: true,
            },
        ],
    });
    parts.default_sort_order_id = 11;
    parts.ttl = Some(TtlSpec {
        timestamp_column_id: TS,
        retention_ms: u64::MAX,
    });
    let mut baseline = ConfigOptions::new();
    baseline.register_extension(TestConfig::default()).unwrap();
    parts
        .properties
        .set(&baseline, "cellar.rows", "4096")
        .unwrap();
    let table = TableMetadata::try_new(parts).unwrap();
    let bytes = table.encode().unwrap();
    assert!(TableMetadata::decode(&bytes).is_err());
    let decoded = TableMetadata::decode_with_config(&bytes, &baseline).unwrap();
    assert_eq!(decoded, table);
    assert_eq!(decoded.encode().unwrap(), bytes);

    let state = genesis(decoded);
    let cp = state.encode_checkpoint().unwrap();
    assert!(Checkpoint::leaf_refs(&cp.root).is_err());
    assert!(
        Checkpoint::leaf_refs_with_config(&cp.root, &baseline)
            .unwrap()
            .is_empty()
    );
    let restored = cp
        .recover_with_config(
            table.table_id(),
            state.generation_id(),
            CommitNumber::ZERO,
            [],
            &baseline,
        )
        .unwrap();
    assert_eq!(restored.metadata(), &table);
}

#[test]
fn type_depth_limit_is_symmetric() {
    let mut parts = parts();
    let mut ty = LogicalType::Int64;
    for _ in 1..64 {
        ty = LogicalType::List(Box::new(ty));
    }
    parts.schemas[0].columns[0].field.logical_type = ty.clone();
    let table = TableMetadata::try_new(parts.clone()).unwrap();
    assert_eq!(
        TableMetadata::decode(&table.encode().unwrap()).unwrap(),
        table
    );
    parts.schemas[0].columns[0].field.logical_type = LogicalType::List(Box::new(ty));
    assert!(TableMetadata::try_new(parts).unwrap().encode().is_err());
}

#[test]
fn oversized_metadata_is_rejected_before_publication() {
    let mut parts = parts();
    parts.schemas[0].columns[0].field.name = "x".repeat(16 << 20);
    assert!(TableMetadata::try_new(parts).unwrap().encode().is_err());
}

#[test]
fn checkpoint_rejects_oversized_combined_root() {
    let mut p = parts();
    p.schemas[0].columns[0].field.name = "x".repeat((16 << 20) - 160);
    let state = genesis(TableMetadata::try_new(p).unwrap());
    assert!(state.metadata().encode().is_ok());
    assert!(state.manifest().encode().is_ok());
    assert!(state.encode_checkpoint().is_err());
}
