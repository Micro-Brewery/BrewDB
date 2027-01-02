//! Commit wire fixtures and structural checks independent of table state.
use brew_cellar::{
    Action, Commit, CommitNumber, DataFile, FileSeq, GenerationId, PartitionSpec, SequenceNumber,
    SortOrder, TableId, TableMetadata, TableMetadataParts, TableSchema, TxnId,
};
use brew_common::{
    Column, ColumnId, ConfigMutability, ConfigOptions, Field, LogicalType, config_namespace,
};
use std::{num::NonZeroU64, sync::Arc};

const TABLE: TableId = TableId::from_u128(0x0123_4567_89ab_7cde_8fab_0123_4567_89ab);
const TXN: TxnId = TxnId::from_u128(0xfedc_ba98_7654_7321_8abc_9876_5432_10ff);

// One append with NULL, empty and binary tags, followed by delta-coded removals.
#[rustfmt::skip]
const V1: &[u8] = &[
    b'C', b'L', b'L', b'R', 2,1,16,0,90,0,0,0,165,176,212,183,
    0x01,0x23,0x45,0x67,0x89,0xab,0x7c,0xde,0x8f,0xab,0x01,0x23,0x45,0x67,0x89,0xab,
    4,0,0,0,0,0,0,0,
    0xfe,0xdc,0xba,0x98,0x76,0x54,0x73,0x21,0x8a,0xbc,0x98,0x76,0x54,0x32,0x10,0xff,
    7,0,0,0,0,0,0,0, 2,0,0,0,
    2,0,1,0,17,0,0,0, 1,11,2,128,1,1,7,9,2,3,4,3,0,1,3,0,255,
    3,0,1,1,5,0,0,0, 3,3,127,129,1,
];

fn id(n: u64) -> FileSeq {
    FileSeq(NonZeroU64::new(n).unwrap())
}

fn file(n: u64) -> DataFile {
    DataFile {
        file_seq: id(n),
        generation_id: GenerationId(NonZeroU64::new(9).unwrap()),
        row_count: 2,
        byte_size: 128,
        min_seq: SequenceNumber::new(1),
        max_seq: SequenceNumber::new(7),
        schema_id: 2,
        partition_spec_id: 3,
        sort_order_id: 4,
        partition: vec![None, Some(vec![]), Some(vec![0, 255])],
    }
}

fn commit(actions: Vec<Action>) -> Commit {
    Commit {
        table_id: TABLE,
        number: CommitNumber::new(4),
        txn_id: TXN,
        seq_high_water: SequenceNumber::new(7),
        actions,
    }
}

fn round_trip(c: Commit) -> Vec<u8> {
    let bytes = c.encode().unwrap();
    let decoded = Commit::decode(&bytes).unwrap();
    assert_eq!(decoded, c);
    assert_eq!(decoded.encode().unwrap(), bytes);
    bytes
}

// Rebuild the outer frame only, so negative cases exercise the inner parser.
fn reframe(mut bytes: Vec<u8>) -> Vec<u8> {
    let len = u32::try_from(bytes.len() - 16).unwrap();
    bytes[8..12].copy_from_slice(&len.to_le_bytes());
    let mut crc = u32::MAX;
    for &b in bytes[..12].iter().chain(&bytes[16..]) {
        crc ^= u32::from(b);
        for _ in 0..8 {
            crc = (crc >> 1) ^ if crc & 1 != 0 { 0x82f6_3b78 } else { 0 };
        }
    }
    bytes[12..16].copy_from_slice(&(!crc).to_le_bytes());
    bytes
}

#[test]
fn commit_v1_golden_and_truncation() {
    let c = commit(vec![
        Action::AddFiles(vec![file(11)]),
        Action::RemoveFiles(vec![id(3), id(130), id(259)]),
    ]);
    assert_eq!(round_trip(c), V1);
    assert_eq!(reframe(V1.to_vec()), V1);
    for end in 0..V1.len() {
        assert!(Commit::decode(&V1[..end]).is_err());
        if end >= 16 {
            assert!(Commit::decode(&reframe(V1[..end].to_vec())).is_err());
        }
    }
    let mut damaged = V1.to_vec();
    damaged[92] ^= 1;
    assert!(Commit::decode(&damaged).is_err());
}

#[test]
fn valid_crc_cannot_hide_invalid_actions() {
    for (offset, b) in [
        (4, 1),    // different object kind
        (32, 0),   // zero commit
        (56, 6),   // appended maximum exceeds high-water mark
        (64, 1),   // trailing action
        (67, 255), // excessive action count
        (68, 99),
        (93, 99), // unknown action, including after valid prefix
        (70, 2),
        (71, 128), // unsupported version and flags
        (72, 16),
        (72, 18), // under/over-reported payload length
        (76, 0),
        (77, 0),
        (78, 0),  // empty files, zero file ID, zero rows
        (80, 0),  // nonminimal size varint
        (81, 8),  // inverted sequence bounds
        (83, 0),  // zero generation
        (90, 4),  // partition bytes run into next action
        (103, 0), // zero FileSeq delta
    ] {
        let mut bytes = V1.to_vec();
        bytes[offset] = b;
        assert!(Commit::decode(&reframe(bytes)).is_err(), "byte {offset}");
    }
    for start in [16, 40] {
        let mut bytes = V1.to_vec();
        bytes[start..start + 16].fill(0);
        assert!(Commit::decode(&reframe(bytes)).is_err());
    }
    // Absolute encoding of the ascending sequence 3, 127, 129 would be
    // valid numerically but violates the required delta representation.
    let mut bytes = V1.to_vec();
    bytes[96] = 0;
    assert!(Commit::decode(&reframe(bytes)).is_err());

    // A full-width FileSeq followed by +1 must not wrap. Also test an
    // overflowing tenth byte and a continuation without an eleventh byte.
    for last in [1, 2, 128] {
        let mut bytes = V1[..101].to_vec();
        bytes[97] = 12;
        bytes.push(2);
        bytes.extend([255; 9]);
        bytes.extend([last, 1]);
        assert!(Commit::decode(&reframe(bytes)).is_err());
    }
}

#[test]
fn ordered_and_permuted_batches_preserve_exact_values() {
    let ordered = round_trip(commit(vec![Action::AddFiles(
        (1..=1000).map(file).collect(),
    )]));
    assert_eq!(ordered[71], 0b1110);
    let mut last = file(u64::MAX);
    last.generation_id = GenerationId(NonZeroU64::MAX);
    last.schema_id = u32::MAX;
    last.sort_order_id = u32::MAX;
    last.partition_spec_id = u32::MAX;
    last.row_count = 1 << 32;
    last.byte_size = u64::MAX;
    last.max_seq = SequenceNumber::MAX;
    last.partition = vec![Some(vec![8; 128]), None];
    let mut first = file(1);
    let mut middle = file(8);
    first.generation_id = last.generation_id;
    middle.generation_id = last.generation_id;
    let mut c = commit(vec![
        Action::RemoveFiles(vec![id(700), id(20), id(21)]),
        Action::AddFiles(vec![last, first, middle]),
    ]);
    c.number = CommitNumber::MAX;
    c.seq_high_water = SequenceNumber::MAX;
    let encoded = round_trip(c);
    assert_eq!(encoded[71], 0);
    round_trip(commit(vec![Action::RemoveFiles(vec![id(1), id(u64::MAX)])]));
}

#[test]
fn rewrite_groups_remain_separate() {
    let mut distinct = file(45);
    distinct.partition[1] = None;
    let bytes = round_trip(commit(vec![
        Action::ReplaceFiles {
            removed: vec![id(3), id(4)],
            added: vec![file(44), distinct],
        },
        Action::ReplaceFiles {
            removed: vec![id(8)],
            added: vec![file(47), file(46)],
        },
    ]));
    assert_eq!(bytes[71], 0b0111);
}

config_namespace! {
    struct TestConfig,
    prefix = "cellar" {
        pub rows: usize,
            default = 1024,
            mutability = ConfigMutability::DynamicSystem,
            table_overridable = true,
            description = "Rows per group";
    }
}

#[test]
fn metadata_requires_registered_properties_and_its_own_checksum() {
    let mut baseline = ConfigOptions::new();
    baseline.register_extension(TestConfig::default()).unwrap();
    let mut parts = TableMetadataParts {
        table_id: TABLE,
        format_version: 1,
        features: Default::default(),
        schemas: vec![TableSchema {
            id: 2,
            columns: vec![Column {
                id: ColumnId::new(1),
                field: Field::non_null("id", LogicalType::Int64),
            }],
        }],
        current_schema_id: 2,
        last_column_id: ColumnId::new(1),
        primary_key: vec![],
        partition_specs: vec![PartitionSpec {
            id: 3,
            fields: vec![],
        }],
        default_partition_spec_id: 3,
        sort_orders: vec![SortOrder {
            id: 4,
            fields: vec![],
        }],
        default_sort_order_id: 4,
        ttl: None,
        properties: Default::default(),
    };
    parts
        .properties
        .set(&baseline, "cellar.rows", "4096")
        .unwrap();
    let metadata = Action::SetMetadata(Arc::new(TableMetadata::try_new(parts).unwrap()));
    let remove = Action::RemoveFiles(vec![id(8)]);
    assert!(
        commit(vec![remove.clone(), metadata.clone()])
            .encode()
            .is_err()
    );
    let c = commit(vec![metadata, remove]);
    let mut bytes = c.encode().unwrap();
    assert!(Commit::decode(&bytes).is_err());
    assert_eq!(Commit::decode_with_config(&bytes, &baseline).unwrap(), c);
    bytes[76 + 12] ^= 1;
    assert!(Commit::decode_with_config(&reframe(bytes), &baseline).is_err());
}

#[test]
fn expanded_partition_limit_is_shared_across_actions() {
    // Each group expands to just over 8 MiB but stores only one 16 KiB tag.
    let group = |first| {
        Action::AddFiles(
            (first..first + 512)
                .map(|n| {
                    let mut f = file(n);
                    f.partition = vec![Some(vec![7; 16 << 10])];
                    f
                })
                .collect(),
        )
    };
    let a = group(1);
    let b = group(513);
    let mut bytes = commit(vec![a.clone()]).encode().unwrap();
    let second = commit(vec![b.clone()]).encode().unwrap();
    assert!(Commit::decode(&bytes).is_ok());
    assert!(commit(vec![a, b]).encode().is_err());
    bytes[64] = 2;
    bytes.extend_from_slice(&second[68..]);
    assert!(bytes.len() < 48 << 10);
    assert!(Commit::decode(&reframe(bytes)).is_err());
}

#[test]
fn file_references_are_unique_and_bounded_across_groups() {
    let add = Action::AddFiles(vec![file(11)]);
    for actions in [
        vec![],
        vec![Action::RemoveFiles(vec![])],
        vec![add.clone(), add.clone()],
        vec![add.clone(), Action::RemoveFiles(vec![id(11)])],
        vec![
            add,
            Action::ReplaceFiles {
                removed: vec![id(2)],
                added: vec![file(3)],
            },
        ],
    ] {
        assert!(commit(actions).encode().is_err());
    }

    let mut at_limit = commit(vec![
        Action::RemoveFiles((1..=32_768).map(id).collect()),
        Action::RemoveFiles((32_769..=65_536).map(id).collect()),
    ]);
    let mut bytes = at_limit.encode().unwrap();
    assert_eq!(Commit::decode(&bytes).unwrap(), at_limit);
    let extra = Action::RemoveFiles(vec![id(65_537)]);
    at_limit.actions.push(extra.clone());
    assert!(at_limit.encode().is_err());
    bytes[64] = 3;
    bytes.extend_from_slice(&commit(vec![extra]).encode().unwrap()[68..]);
    assert!(Commit::decode(&reframe(bytes)).is_err());
}
