//! Comprehensive tests for all `brew-common` frozen M0.1 contracts.

use std::any::TypeId;
use std::collections::{BTreeSet, HashSet};
use std::mem::{align_of, size_of};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use brew_common::{
    AlignedBytesPin, ArcBytesPin, AttemptId, BlockId, BrewError, ByteSize, ColumnId, CommitNumber,
    ConfigScope, DEFAULT_HEAD_CONFIRM_TIMEOUT, DEFAULT_RETENTION_WINDOW, DEFAULT_VIEW_LAG,
    DatabaseId, DeleteKind, ErrorKind, ErrorStage, FileBasicStats, FileFormat, FileId, FileSeq,
    FileSource, LeaseGeneration, LogicalType, MemoryWatermarks, QueryId, Ratio, RawBufferPin,
    ReadView, SchemaId, SequenceNumber, StorageLocation, StorageOwnership, StructField, TableId,
    TableReadView, TimeUnit, TxnId, UserId, ViewLag, Visibility, WriteId,
    validate_vector_chunk_size,
};

#[test]
fn all_nine_uuid_v7_ids_layout_roundtrip_and_rfc_fields() {
    macro_rules! check_uuid_id {
        ($ty:ty) => {{
            assert_eq!(size_of::<$ty>(), size_of::<u128>());
            assert_eq!(align_of::<$ty>(), align_of::<u128>());

            let nil = <$ty>::nil();
            assert!(nil.is_nil());
            assert_eq!(nil.as_u128(), 0);
            assert_eq!(nil.to_string(), "00000000-0000-0000-0000-000000000000");
            assert_eq!(nil.to_string().parse::<$ty>().unwrap(), nil);

            let id = <$ty>::new_v7();
            assert!(!id.is_nil());
            assert_eq!(id.version(), 7, "{} version must be 7", stringify!($ty));
            assert_eq!(
                id.variant(),
                0b10,
                "{} variant must be RFC 0b10",
                stringify!($ty)
            );
            assert!(id.timestamp_ms() > 1_700_000_000_000);

            let bytes = id.to_bytes();
            assert_eq!(<$ty>::from_bytes(bytes), id);
            assert_eq!(<$ty>::from_u128(id.as_u128()), id);

            let canonical = id.to_string();
            assert_eq!(canonical.len(), 36);
            assert_eq!(canonical.parse::<$ty>().unwrap(), id);
            assert_eq!(canonical.to_ascii_uppercase().parse::<$ty>().unwrap(), id);

            let compact = canonical.replace('-', "");
            assert_eq!(compact.len(), 32);
            assert_eq!(compact.parse::<$ty>().unwrap(), id);

            assert!("not-a-uuid".parse::<$ty>().is_err());
            assert!(
                "00000000_0000_0000_0000_000000000000"
                    .parse::<$ty>()
                    .is_err()
            );
            assert!(
                "zzzzzzzz-zzzz-zzzz-zzzz-zzzzzzzzzzzz"
                    .parse::<$ty>()
                    .is_err()
            );
        }};
    }

    check_uuid_id!(DatabaseId);
    check_uuid_id!(SchemaId);
    check_uuid_id!(TableId);
    check_uuid_id!(UserId);
    check_uuid_id!(QueryId);
    check_uuid_id!(TxnId);
    check_uuid_id!(WriteId);
    check_uuid_id!(AttemptId);
    check_uuid_id!(FileId);
}

#[test]
fn uuid_v7_uniqueness_and_monotonicity_under_concurrency() {
    let mut seq_ids = Vec::with_capacity(512);
    for _ in 0..512 {
        seq_ids.push(TableId::new_v7());
    }
    for pair in seq_ids.windows(2) {
        assert!(
            pair[0] < pair[1],
            "sequential UUIDv7 TableIds should be strictly increasing"
        );
    }

    let handles: Vec<_> = (0..4)
        .map(|_| {
            thread::spawn(|| {
                (0..250)
                    .map(|_| WriteId::new_v7().as_u128())
                    .collect::<Vec<_>>()
            })
        })
        .collect();

    let mut all = HashSet::new();
    for h in handles {
        for raw in h.join().unwrap() {
            assert!(all.insert(raw), "duplicate UUIDv7 generated across threads");
        }
    }
    assert_eq!(all.len(), 1000);
}

#[test]
fn scalar_ids_and_commit_vs_sequence_strict_isolation() {
    assert_eq!(size_of::<FileSeq>(), size_of::<u64>());
    assert_eq!(size_of::<ColumnId>(), size_of::<u32>());
    assert_eq!(size_of::<CommitNumber>(), size_of::<u64>());
    assert_eq!(size_of::<SequenceNumber>(), size_of::<i64>());
    assert_eq!(size_of::<LeaseGeneration>(), size_of::<u64>());

    // Distinct concrete types (compile-time isolation: no From/Into or cross-compare exists).
    assert_ne!(TypeId::of::<CommitNumber>(), TypeId::of::<SequenceNumber>());

    let c0 = CommitNumber::ZERO;
    let c1 = c0.next_checked().unwrap();
    assert_eq!(c1.get(), 1);
    assert_eq!(c1.checked_sub(1), Some(CommitNumber::ZERO));
    assert_eq!(c0.checked_sub(1), None);
    assert_eq!(CommitNumber::new(u64::MAX).next_checked(), None);
    assert_eq!(
        CommitNumber::new(41).format_20_digits(),
        "00000000000000000041"
    );
    assert_eq!("42".parse::<CommitNumber>().unwrap(), CommitNumber::new(42));
    assert!("-1".parse::<CommitNumber>().is_err());

    let s_neg = SequenceNumber::new(-5);
    let s0 = SequenceNumber::ZERO;
    let s1 = s0.next_checked().unwrap();
    assert!(s_neg < s0 && s0 < s1);
    assert_eq!(SequenceNumber::new(i64::MAX).next_checked(), None);
    assert_eq!("-5".parse::<SequenceNumber>().unwrap(), s_neg);

    let f = FileSeq::new(7);
    assert_eq!(f.next_checked(), Some(FileSeq::new(8)));
    assert_eq!("7".parse::<FileSeq>().unwrap(), f);

    let col = ColumnId::new(3);
    assert_eq!(col.next_checked(), Some(ColumnId::new(4)));
    assert_eq!(ColumnId::new(u32::MAX).next_checked(), None);
    assert_eq!("3".parse::<ColumnId>().unwrap(), col);

    let lease = LeaseGeneration::new(12);
    assert_eq!(lease.next_checked(), Some(LeaseGeneration::new(13)));
    assert_eq!("12".parse::<LeaseGeneration>().unwrap(), lease);

    // BlockId composite identity distinguishes db, file, version_tag, and block_index.
    let db = DatabaseId::new_v7();
    let file = FileId::new_v7();
    let b1 = BlockId::new(db, file, 1, 0);
    let b2 = BlockId::new(db, file, 2, 0);
    let b3 = BlockId::new(db, file, 1, 1);
    assert_ne!(b1, b2);
    assert_ne!(b1, b3);
    assert!(b1.to_string().contains(":v1#0"));
}

#[test]
fn logical_type_validation_display_and_coercion() {
    let valid_types = [
        LogicalType::Null,
        LogicalType::Bool,
        LogicalType::Int8,
        LogicalType::Int16,
        LogicalType::Int32,
        LogicalType::Int64,
        LogicalType::Int128,
        LogicalType::UInt8,
        LogicalType::UInt16,
        LogicalType::UInt32,
        LogicalType::UInt64,
        LogicalType::Float32,
        LogicalType::Float64,
        LogicalType::Decimal128 {
            precision: 18,
            scale: 4,
        },
        LogicalType::Date32,
        LogicalType::Time64(TimeUnit::Microsecond),
        LogicalType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: Some("UTC".to_owned()),
        },
        LogicalType::Interval,
        LogicalType::Uuid,
        LogicalType::string(),
        LogicalType::Binary,
        LogicalType::FixedSizeBinary(16),
        LogicalType::List(Box::new(LogicalType::Int32)),
        LogicalType::Struct(vec![
            StructField::new("id", LogicalType::Int64, false),
            StructField::new("name", LogicalType::Utf8, true),
        ]),
    ];

    for ty in &valid_types {
        assert!(ty.validate().is_ok(), "type {ty} should be valid");
        assert!(!ty.to_string().is_empty());
        assert!(ty.is_orderable());
        assert!(ty.is_hashable());
    }

    // Invalid decimal precision / scale
    assert_eq!(
        LogicalType::Decimal128 {
            precision: 0,
            scale: 0
        }
        .validate()
        .unwrap_err()
        .kind(),
        ErrorKind::Type
    );
    assert_eq!(
        LogicalType::Decimal128 {
            precision: 39,
            scale: 2
        }
        .validate()
        .unwrap_err()
        .kind(),
        ErrorKind::Type
    );
    assert_eq!(
        LogicalType::Decimal128 {
            precision: 10,
            scale: 11
        }
        .validate()
        .unwrap_err()
        .kind(),
        ErrorKind::Type
    );
    assert_eq!(
        LogicalType::Decimal128 {
            precision: 10,
            scale: -1
        }
        .validate()
        .unwrap_err()
        .kind(),
        ErrorKind::Type
    );

    // Invalid FixedSizeBinary, Timestamp timezone, and Struct fields
    assert!(LogicalType::FixedSizeBinary(0).validate().is_err());
    assert!(
        LogicalType::Timestamp {
            unit: TimeUnit::Nanosecond,
            timezone: Some("   ".to_owned()),
        }
        .validate()
        .is_err()
    );
    assert!(
        LogicalType::Struct(vec![StructField::new("", LogicalType::Int32, false)])
            .validate()
            .is_err()
    );
    assert!(
        LogicalType::Struct(vec![
            StructField::new("dup", LogicalType::Int32, false),
            StructField::new("dup", LogicalType::Utf8, true),
        ])
        .validate()
        .is_err()
    );

    // Implicit casting and common supertype rules
    assert!(LogicalType::Null.can_implicitly_cast_to(&LogicalType::Utf8));
    assert!(LogicalType::Int32.can_implicitly_cast_to(&LogicalType::Int64));
    assert!(!LogicalType::Int64.can_implicitly_cast_to(&LogicalType::Int32));
    assert!(LogicalType::UInt32.can_implicitly_cast_to(&LogicalType::Int64));
    assert!(!LogicalType::UInt32.can_implicitly_cast_to(&LogicalType::Int32));
    assert!(LogicalType::Float32.can_implicitly_cast_to(&LogicalType::Float64));
    assert!(LogicalType::FixedSizeBinary(8).can_implicitly_cast_to(&LogicalType::Binary));
    assert!(
        LogicalType::Date32.can_implicitly_cast_to(&LogicalType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: None,
        })
    );

    assert_eq!(
        LogicalType::Int32.common_supertype(&LogicalType::UInt32),
        Some(LogicalType::Int64)
    );
    assert_eq!(
        LogicalType::Decimal128 {
            precision: 10,
            scale: 2
        }
        .common_supertype(&LogicalType::Decimal128 {
            precision: 12,
            scale: 4
        }),
        Some(LogicalType::Decimal128 {
            precision: 12,
            scale: 4
        })
    );
    assert_eq!(
        LogicalType::Utf8.common_supertype(&LogicalType::Int64),
        None
    );

    assert_eq!(
        LogicalType::Struct(vec![
            StructField::new("a", LogicalType::Int64, false),
            StructField::new("b", LogicalType::Utf8, true),
        ])
        .to_string(),
        "STRUCT<a: INT64, b: VARCHAR>"
    );
}

#[test]
fn error_kind_exhaustive_sqlstate_brewtap_and_semantics() {
    assert_eq!(size_of::<BrewError>(), size_of::<usize>());

    let mut seen_codes = BTreeSet::new();
    for &kind in ErrorKind::ALL {
        let sqlstate = kind.sqlstate();
        assert_eq!(
            sqlstate.len(),
            5,
            "SQLSTATE for {kind:?} must be 5 chars, got `{sqlstate}`"
        );
        assert!(
            sqlstate.bytes().all(|b| b.is_ascii_alphanumeric()),
            "SQLSTATE for {kind:?} must be ASCII alphanumeric"
        );

        let code = kind.brewtap_code();
        assert!(code > 0);
        assert!(
            seen_codes.insert(code),
            "duplicate BrewTap error code {code} for {kind:?}"
        );

        let err = BrewError::new(kind, "test failure");
        assert_eq!(err.kind(), kind);
        assert_eq!(err.sqlstate(), sqlstate);
        assert_eq!(err.brewtap_code(), code);
        assert_eq!(err.is_retryable(), kind.is_retryable());
    }

    // CommitOutcomeUnknown must NEVER be blindly retryable and carries txn/attempt metadata.
    let txn_id = TxnId::new_v7();
    let attempt_id = AttemptId::new_v7();
    let unknown = BrewError::commit_outcome_unknown(txn_id, Some(attempt_id), "head CAS timed out")
        .with_context("while committing orders table");
    assert_eq!(unknown.kind(), ErrorKind::CommitOutcomeUnknown);
    assert_eq!(unknown.sqlstate(), "40000");
    assert_eq!(unknown.brewtap_code(), 2004);
    assert!(!unknown.is_retryable());
    assert_eq!(unknown.metadata().txn_id, Some(txn_id));
    assert_eq!(unknown.metadata().attempt_id, Some(attempt_id));
    assert!(unknown.to_string().contains(&txn_id.to_string()));
    assert!(
        unknown
            .to_string()
            .contains("while committing orders table")
    );

    // Retryable kinds
    assert!(BrewError::write_conflict("i12 conflict").is_retryable());
    assert!(BrewError::lease_fenced("stale lease").is_retryable());
    assert!(BrewError::query_expired(TableId::new_v7(), "past T").is_retryable());

    // PreEngine vs Execution explicit transaction abort boundary
    let auth_err = BrewError::authentication("invalid token");
    assert_eq!(auth_err.stage(), ErrorStage::PreEngine);
    assert!(!auth_err.aborts_explicit_transaction());

    let exec_err = BrewError::memory_limit_exceeded("92% hard limit");
    assert_eq!(exec_err.stage(), ErrorStage::Execution);
    assert!(exec_err.aborts_explicit_transaction());
    assert_eq!(exec_err.sqlstate(), "53200");

    // SQLSTATE override
    let col_err = BrewError::binding("unknown column x").with_sqlstate("42703");
    assert_eq!(col_err.sqlstate(), "42703");

    // std::io::Error conversion
    let io_err: BrewError = std::io::Error::new(std::io::ErrorKind::NotFound, "missing").into();
    assert_eq!(io_err.kind(), ErrorKind::IoError);
}

#[test]
fn raw_buffer_pin_slices_and_alignment_guarantees() {
    let arc_pin: Arc<dyn RawBufferPin> = Arc::new(ArcBytesPin::from_slice(b"hello brewdb"));
    assert_eq!(arc_pin.as_bytes(), b"hello brewdb");
    assert_eq!(arc_pin.as_slice(), b"hello brewdb");
    assert_eq!(arc_pin.len(), 12);
    assert!(!arc_pin.is_empty());
    assert!(arc_pin.alignment().is_power_of_two());

    let empty_arc = ArcBytesPin::from_vec(Vec::new());
    assert!(empty_arc.is_empty());
    assert_eq!(empty_arc.len(), 0);

    // AlignedBytesPin: 64B and 4096B (O_DIRECT) alignment
    let payload: Vec<u8> = (0u8..=255).cycle().take(5000).collect();
    let aligned_4k = AlignedBytesPin::from_slice(&payload, 4096).unwrap();
    assert_eq!(aligned_4k.len(), 5000);
    assert_eq!(aligned_4k.alignment(), 4096);
    assert_eq!(aligned_4k.as_bytes().as_ptr() as usize % 4096, 0);
    assert_eq!(aligned_4k.as_slice(), payload.as_slice());

    let aligned_64: Arc<dyn RawBufferPin> =
        Arc::new(AlignedBytesPin::from_slice(&[1, 2, 3, 4], 64).unwrap());
    assert_eq!(aligned_64.alignment(), 64);
    assert_eq!(aligned_64.as_bytes().as_ptr() as usize % 64, 0);

    // Zero-length aligned pin must still be valid and aligned without heap alloc UB
    let aligned_empty = AlignedBytesPin::from_slice(&[], 4096).unwrap();
    assert!(aligned_empty.is_empty());
    assert_eq!(aligned_empty.alignment(), 4096);
    assert_eq!(aligned_empty.as_bytes().as_ptr() as usize % 4096, 0);

    // Non-power-of-two alignment rejected
    assert_eq!(
        AlignedBytesPin::from_slice(b"abc", 0).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        AlignedBytesPin::from_slice(b"abc", 3).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
}

#[test]
fn read_view_expiration_and_visibility_semantics() {
    assert_eq!(DEFAULT_VIEW_LAG, Duration::from_secs(1));
    assert_eq!(DEFAULT_HEAD_CONFIRM_TIMEOUT, Duration::from_secs(10));
    assert_eq!(DEFAULT_RETENTION_WINDOW, Duration::from_secs(3600));

    let t0 = Instant::now();
    let table_id = TableId::new_v7();
    let view = TableReadView::new(
        table_id,
        CommitNumber::new(10),
        SequenceNumber::new(100),
        ViewLag::default(),
        t0,
    );

    // T - max(S=1s, G=10s) = 3590s
    assert_eq!(view.effective_retention(), Duration::from_secs(3590));
    assert!(!view.is_expired_at(t0));
    assert!(!view.is_expired_at(t0 + Duration::from_secs(3590)));
    assert!(
        view.check_not_expired(t0 + Duration::from_secs(3590))
            .is_ok()
    );

    let expired_at = t0 + Duration::from_secs(3591);
    assert!(view.is_expired_at(expired_at));
    let err = view.check_not_expired(expired_at).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::QueryExpired);
    assert_eq!(err.metadata().table_ids, vec![table_id]);

    // When S > G, effective retention uses S.
    let large_s_view = TableReadView::new(
        table_id,
        CommitNumber::new(11),
        SequenceNumber::new(105),
        ViewLag::Bounded(Duration::from_secs(30)),
        t0,
    );
    assert_eq!(
        large_s_view.effective_retention(),
        Duration::from_secs(3570)
    );

    // Linearizable view lag == 0
    assert!(ViewLag::Linearizable.is_linearizable());
    assert_eq!(ViewLag::Linearizable.as_duration(), Duration::ZERO);

    // Sequence visibility
    assert!(view.is_seq_visible(SequenceNumber::new(1)));
    assert!(view.is_seq_visible(SequenceNumber::new(100)));
    assert!(!view.is_seq_visible(SequenceNumber::new(101)));

    // Key deletion vector semantics (Invariant I9: hides row_seq < del_seq)
    assert!(!view.is_row_visible(
        SequenceNumber::new(50),
        Some((SequenceNumber::new(60), DeleteKind::Key))
    ));
    // Re-inserted after an earlier delete (row_seq > del_seq) remains visible
    assert!(view.is_row_visible(
        SequenceNumber::new(61),
        Some((SequenceNumber::new(60), DeleteKind::Key))
    ));
    // Future delete (> seq_high_water) does NOT hide the row in this snapshot
    assert!(view.is_row_visible(
        SequenceNumber::new(50),
        Some((SequenceNumber::new(101), DeleteKind::Key))
    ));
    // Position deletion hides row_seq <= del_seq
    assert!(!view.is_row_visible(
        SequenceNumber::new(60),
        Some((SequenceNumber::new(60), DeleteKind::Position))
    ));

    // Batch visibility filtering
    let seqs = [
        SequenceNumber::new(10),
        SequenceNumber::new(100),
        SequenceNumber::new(101),
    ];
    let mut visible = [false; 3];
    view.filter_visible_seqs(&seqs, &mut visible);
    assert_eq!(visible, [true, true, false]);

    // Multi-table ReadView container
    let mut rv = ReadView::new();
    assert!(rv.is_empty());
    rv.insert(view);
    assert_eq!(rv.len(), 1);
    assert!(rv.contains(table_id));
    assert!(
        rv.check_all_not_expired(t0 + Duration::from_secs(100))
            .is_ok()
    );
    assert_eq!(
        rv.check_all_not_expired(expired_at).unwrap_err().kind(),
        ErrorKind::QueryExpired
    );
}

#[test]
fn file_format_and_storage_ownership_cache_routing() {
    assert_eq!(
        FileFormat::from_extension(".vortex"),
        Some(FileFormat::Vortex)
    );
    assert_eq!(
        FileFormat::from_extension("PARQUET"),
        Some(FileFormat::Parquet)
    );
    assert_eq!(FileFormat::from_extension("csv"), Some(FileFormat::Csv));
    assert_eq!(FileFormat::from_extension("json"), Some(FileFormat::Json));
    assert_eq!(
        FileFormat::from_extension("jsonl"),
        Some(FileFormat::Ndjson)
    );
    assert_eq!(
        FileFormat::from_extension("arrow"),
        Some(FileFormat::ArrowIpc)
    );
    assert_eq!(FileFormat::from_extension("unknown"), None);

    // Cache routing is governed strictly by StorageOwnership, NOT FileFormat!
    let managed_vortex =
        FileSource::cellar_managed("data/tbl/01.vortex", FileFormat::Vortex).with_byte_size(4096);
    let raw_vortex = FileSource::external_raw("/tmp/ext.vortex", FileFormat::Vortex);
    let raw_parquet =
        FileSource::external_raw("s3://bucket/a.parquet", FileFormat::Parquet).with_etag("etag-1");

    assert!(StorageOwnership::CellarManaged.uses_shared_buffer_cache());
    assert!(!StorageOwnership::ExternalRaw.uses_shared_buffer_cache());
    assert!(managed_vortex.uses_shared_buffer_cache());
    assert!(!raw_vortex.uses_shared_buffer_cache());
    assert!(!raw_parquet.uses_shared_buffer_cache());

    let stats = FileBasicStats {
        row_count: 122_880,
        uncompressed_bytes: Some(1_048_576),
        compressed_bytes: 131_072,
        exact: true,
    };
    assert!(stats.exact);
    assert_eq!(stats.row_count, 122_880);
}

#[test]
fn config_primitives_and_validation() {
    let s3: StorageLocation = "s3://my-bucket/cellar".parse().unwrap();
    assert!(s3.is_object_store());
    assert_eq!(s3.scheme(), "s3");

    let file: StorageLocation = "file:///var/lib/brewdb".parse().unwrap();
    assert!(file.is_local_file());

    let mem: StorageLocation = "mem://".parse().unwrap();
    assert!(mem.is_in_memory());

    assert!("http://example.com".parse::<StorageLocation>().is_err());
    assert!("s3://".parse::<StorageLocation>().is_err());
    assert!("/no/scheme".parse::<StorageLocation>().is_err());

    assert_eq!("512KiB".parse::<ByteSize>().unwrap().as_u64(), 512 * 1024);
    assert_eq!("16MiB".parse::<ByteSize>().unwrap().to_string(), "16MiB");
    assert_eq!("4096".parse::<ByteSize>().unwrap().as_u64(), 4096);
    assert!("".parse::<ByteSize>().is_err());
    assert!("10XB".parse::<ByteSize>().is_err());

    assert_eq!(Ratio::new(0.75).unwrap().get(), 0.75);
    assert!(Ratio::new(-0.01).is_err());
    assert!(Ratio::new(1.01).is_err());
    assert!(Ratio::new(f64::NAN).is_err());
    assert!(Ratio::new(f64::INFINITY).is_err());

    let wm = MemoryWatermarks::default();
    assert_eq!(wm.soft().get(), 0.75);
    assert_eq!(wm.spill().get(), 0.85);
    assert_eq!(wm.hard().get(), 0.92);
    assert!((wm.reserved_headroom_ratio() - 0.08).abs() < 1e-12);

    assert!(MemoryWatermarks::new(0.40, 0.80, 0.90).is_err()); // soft < 0.50
    assert!(MemoryWatermarks::new(0.75, 0.85, 0.96).is_err()); // hard > 0.95
    assert!(MemoryWatermarks::new(0.85, 0.80, 0.92).is_err()); // soft >= spill

    assert_eq!(validate_vector_chunk_size(8192).unwrap(), 8192);
    assert_eq!(validate_vector_chunk_size(1024).unwrap(), 1024);
    assert_eq!(validate_vector_chunk_size(65536).unwrap(), 65536);
    assert!(validate_vector_chunk_size(0).is_err());
    assert!(validate_vector_chunk_size(512).is_err());
    assert!(validate_vector_chunk_size(2000).is_err());
    assert!(validate_vector_chunk_size(131072).is_err());

    assert_ne!(ConfigScope::StartupFrozen, ConfigScope::DynamicSystem);
    assert_ne!(ConfigScope::DynamicSystem, ConfigScope::Session);
}
