//! Comprehensive contract tests for `brew-common` (IDs, LogicalType, BrewError, dotted Config).

use std::any::TypeId;
use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeSet, HashSet};
use std::error::Error as _;
use std::hash::{Hash, Hasher};
use std::mem::{align_of, size_of};
use std::thread;
use std::time::Duration;

use brew_common::{
    AttemptId, BrewError, ByteSize, ColumnId, CommitNumber, ConfigEntry, ConfigMutability,
    ConfigOptions, ConfigSource, ConfigStore, DatabaseId, ErrorKind, ErrorStage, Field,
    LogicalType, QueryId, Ratio, Schema, SchemaId, SequenceNumber, SessionConfigOverrides,
    StorageLocation, StructField, TableConfigOverrides, TableId, TimeUnit, TxnId, UserId,
    config_namespace, dotted_key_to_env_var, env_var_to_dotted_key, is_valid_sqlstate,
};

fn hash_of<T: Hash>(value: &T) -> u64 {
    let mut h = DefaultHasher::new();
    value.hash(&mut h);
    h.finish()
}

#[test]
fn retained_seven_uuid_v7_ids_layout_roundtrip_and_rfc_fields() {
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
    check_uuid_id!(AttemptId);
}

#[test]
fn lock_free_uuid_v7_uniqueness_and_monotonicity_under_concurrency() {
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

    let handles: Vec<_> = (0..8)
        .map(|_| {
            thread::spawn(|| {
                (0..250)
                    .map(|_| QueryId::new_v7().as_u128())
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
    assert_eq!(all.len(), 2000);
}

#[test]
fn scalar_ids_arithmetic_guards_and_commit_vs_sequence_isolation() {
    assert_eq!(size_of::<ColumnId>(), size_of::<u32>());
    assert_eq!(size_of::<CommitNumber>(), size_of::<u64>());
    assert_eq!(size_of::<SequenceNumber>(), size_of::<i64>());
    assert_ne!(TypeId::of::<CommitNumber>(), TypeId::of::<SequenceNumber>());

    let col = ColumnId::new(3);
    assert_eq!(col.next_checked(), Some(ColumnId::new(4)));
    assert_eq!(col.checked_add(10), Some(ColumnId::new(13)));
    assert_eq!(col.checked_sub(3), Some(ColumnId::ZERO));
    assert_eq!(col.checked_sub(4), None);
    assert_eq!(ColumnId::MAX.next_checked(), None);
    assert_eq!("3".parse::<ColumnId>().unwrap(), col);

    let c0 = CommitNumber::ZERO;
    let c1 = c0.next_checked().unwrap();
    assert_eq!(c1.get(), 1);
    assert_eq!(c1.checked_add(9), Some(CommitNumber::new(10)));
    assert_eq!(c1.checked_sub(1), Some(CommitNumber::ZERO));
    assert_eq!(c0.checked_sub(1), None);
    assert_eq!(CommitNumber::MAX.next_checked(), None);
    assert_eq!("42".parse::<CommitNumber>().unwrap(), CommitNumber::new(42));
    assert!("-1".parse::<CommitNumber>().is_err());

    let s_neg = SequenceNumber::new(-5);
    let s0 = SequenceNumber::ZERO;
    let s1 = s0.next_checked().unwrap();
    assert!(s_neg < s0 && s0 < s1);
    assert!(!s_neg.is_valid_row_seq());
    assert!(!s_neg.is_valid_high_water());
    assert!(!s0.is_valid_row_seq());
    assert!(s0.is_valid_high_water());
    assert!(s1.is_valid_row_seq());
    assert!(s1.is_valid_high_water());
    assert_eq!(s1.checked_add(9), Some(SequenceNumber::new(10)));
    assert_eq!(s1.checked_sub(1), Some(SequenceNumber::ZERO));
    assert_eq!(SequenceNumber::MAX.next_checked(), None);
    assert_eq!(SequenceNumber::MIN.checked_sub(1), None);
    assert_eq!("-5".parse::<SequenceNumber>().unwrap(), s_neg);
}

#[test]
fn error_kind_unified_fenced_source_chain_display_and_sqlstate_validation() {
    assert_eq!(size_of::<BrewError>(), size_of::<usize>());

    // Exhaustive check of all 22 variants and unique BrewTap codes
    let mut seen_codes = BTreeSet::new();
    for &kind in ErrorKind::ALL {
        let sqlstate = kind.sqlstate();
        assert!(
            is_valid_sqlstate(sqlstate),
            "SQLSTATE for {kind:?} must be 5 ASCII alphanumeric chars, got `{sqlstate}`"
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
    assert_eq!(ErrorKind::ALL.len(), 22);

    // Unified Fenced naming and semantics (no LeaseFenced / WRITER_FENCED drift)
    let fenced = BrewError::fenced("lease superseded");
    assert_eq!(fenced.kind(), ErrorKind::Fenced);
    assert_eq!(fenced.kind().name(), "FENCED");
    assert_eq!(fenced.brewtap_code(), 2003);
    assert_eq!(fenced.sqlstate(), "40001");
    assert!(fenced.is_retryable());

    // Binding vs NotFound distinct SQLSTATEs
    assert_eq!(ErrorKind::Binding.sqlstate(), "42P01");
    assert_eq!(ErrorKind::NotFound.sqlstate(), "42704");

    // Display includes query_id, txn_id, attempt_id, table_ids, object_key, and context
    let qid = QueryId::new_v7();
    let txn_id = TxnId::new_v7();
    let attempt_id = AttemptId::new_v7();
    let t1 = TableId::new_v7();
    let t2 = TableId::new_v7();
    let unknown = BrewError::commit_outcome_unknown(txn_id, Some(attempt_id), "head CAS timed out")
        .with_query_id(qid)
        .with_table_id(t1)
        .with_table_id(t2)
        .with_object_key("tables/orders/head")
        .with_context("while committing orders");
    assert!(!unknown.is_retryable());
    let rendered = unknown.to_string();
    assert!(rendered.contains(&format!("query_id={qid}")));
    assert!(rendered.contains(&format!("txn_id={txn_id}")));
    assert!(rendered.contains(&format!("attempt_id={attempt_id}")));
    assert!(rendered.contains(&format!("tables={t1},{t2}")));
    assert!(rendered.contains("object=tables/orders/head"));
    assert!(rendered.contains("while committing orders"));

    // with_sqlstate strict validation
    let valid_override = BrewError::binding("missing col")
        .with_sqlstate("42703")
        .unwrap();
    assert_eq!(valid_override.sqlstate(), "42703");
    assert_eq!(
        BrewError::binding("bad")
            .with_sqlstate("")
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        BrewError::binding("bad")
            .with_sqlstate("4270")
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        BrewError::binding("bad")
            .with_sqlstate("427031")
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(
        BrewError::binding("bad")
            .with_sqlstate("42-03")
            .unwrap_err()
            .kind(),
        ErrorKind::InvalidInput
    );

    // std::io::Error conversion preserves io_error_kind and Error::source() chain
    let io_timeout: BrewError =
        std::io::Error::new(std::io::ErrorKind::TimedOut, "socket timed out").into();
    assert_eq!(io_timeout.kind(), ErrorKind::Timeout);
    assert_eq!(
        io_timeout.io_error_kind(),
        Some(std::io::ErrorKind::TimedOut)
    );
    assert!(io_timeout.source().is_some());
    assert!(
        io_timeout
            .source()
            .unwrap()
            .to_string()
            .contains("socket timed out")
    );

    let io_perm: BrewError =
        std::io::Error::new(std::io::ErrorKind::PermissionDenied, "eacces").into();
    assert_eq!(io_perm.kind(), ErrorKind::PermissionDenied);
    assert_eq!(
        io_perm.io_error_kind(),
        Some(std::io::ErrorKind::PermissionDenied)
    );

    let io_other: BrewError =
        std::io::Error::new(std::io::ErrorKind::NotFound, "missing file").into();
    assert_eq!(io_other.kind(), ErrorKind::IoError);
    assert_eq!(io_other.io_error_kind(), Some(std::io::ErrorKind::NotFound));
    assert!(io_other.source().is_some());

    // PreEngine vs Execution
    let auth_err = BrewError::authentication("bad token");
    assert_eq!(auth_err.stage(), ErrorStage::PreEngine);
    assert!(!auth_err.aborts_explicit_transaction());
    let mem_err = BrewError::memory_limit_exceeded("92% hard limit");
    assert_eq!(mem_err.stage(), ErrorStage::Execution);
    assert!(mem_err.aborts_explicit_transaction());
    assert_eq!(mem_err.sqlstate(), "53200");
}

#[test]
fn logical_type_fixes_and_common_supertype_properties() {
    // Real is_orderable / is_hashable (Interval and nested Intervals return false)
    assert!(!LogicalType::Interval.is_orderable());
    assert!(!LogicalType::Interval.is_hashable());
    assert!(!LogicalType::List(Box::new(LogicalType::Interval)).is_orderable());
    assert!(!LogicalType::List(Box::new(LogicalType::Interval)).is_hashable());
    assert!(
        !LogicalType::Struct(vec![
            StructField::new("id", LogicalType::Int64, false),
            StructField::new("dur", LogicalType::Interval, true),
        ])
        .is_orderable()
    );
    assert!(LogicalType::Int64.is_orderable());
    assert!(LogicalType::Float64.is_orderable());
    assert!(LogicalType::Float64.is_hashable());

    // Int128 -> Decimal128(38, 0) must be rejected (i128::MAX is 39 digits)
    assert!(
        !LogicalType::Int128.can_implicitly_cast_to(&LogicalType::Decimal128 {
            precision: 38,
            scale: 0,
        })
    );
    // Lossless Int64 -> Decimal128(19, 0) and UInt64 -> Decimal128(20, 0) allowed
    assert!(
        LogicalType::Int64.can_implicitly_cast_to(&LogicalType::Decimal128 {
            precision: 19,
            scale: 0,
        })
    );
    assert!(
        !LogicalType::UInt64.can_implicitly_cast_to(&LogicalType::Decimal128 {
            precision: 19,
            scale: 0,
        })
    );
    assert!(
        LogicalType::UInt64.can_implicitly_cast_to(&LogicalType::Decimal128 {
            precision: 20,
            scale: 0,
        })
    );

    // Lossy numeric -> Float64 implicit casts strictly rejected
    assert!(!LogicalType::Int64.can_implicitly_cast_to(&LogicalType::Float64));
    assert!(!LogicalType::UInt64.can_implicitly_cast_to(&LogicalType::Float64));
    assert!(!LogicalType::Int128.can_implicitly_cast_to(&LogicalType::Float64));
    assert!(
        !LogicalType::Decimal128 {
            precision: 18,
            scale: 4,
        }
        .can_implicitly_cast_to(&LogicalType::Float64)
    );
    // Lossless <= 32-bit int -> Float64 and <= 16-bit int -> Float32 allowed
    assert!(LogicalType::Int16.can_implicitly_cast_to(&LogicalType::Float32));
    assert!(LogicalType::Int32.can_implicitly_cast_to(&LogicalType::Float64));
    assert!(LogicalType::UInt32.can_implicitly_cast_to(&LogicalType::Float64));

    // Date32 -> TIMESTAMP (naive) allowed; Date32 -> TIMESTAMPTZ rejected
    assert!(
        LogicalType::Date32.can_implicitly_cast_to(&LogicalType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: None,
        })
    );
    assert!(
        !LogicalType::Date32.can_implicitly_cast_to(&LogicalType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: Some("UTC".to_owned()),
        })
    );

    // Struct nullable check and common_supertype Struct branch
    let s_non_null = LogicalType::Struct(vec![
        StructField::new("a", LogicalType::Int32, false),
        StructField::new("b", LogicalType::Utf8, false),
    ]);
    let s_nullable = LogicalType::Struct(vec![
        StructField::new("a", LogicalType::Int64, true),
        StructField::new("b", LogicalType::Utf8, false),
    ]);
    assert!(s_non_null.can_implicitly_cast_to(&s_nullable));
    assert!(!s_nullable.can_implicitly_cast_to(&s_non_null));

    let s_left = LogicalType::Struct(vec![
        StructField::new("k", LogicalType::Int32, false),
        StructField::new("v", LogicalType::UInt32, true),
    ]);
    let s_right = LogicalType::Struct(vec![
        StructField::new("k", LogicalType::UInt16, true),
        StructField::new("v", LogicalType::Int32, false),
    ]);
    assert_eq!(
        s_left.common_supertype(&s_right),
        Some(LogicalType::Struct(vec![
            StructField::new("k", LogicalType::Int32, true),
            StructField::new("v", LogicalType::Int64, true),
        ]))
    );

    // Exhaustive commutativity and lossless cast soundness across representative types
    let sample_types = vec![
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
            precision: 10,
            scale: 2,
        },
        LogicalType::Decimal128 {
            precision: 25,
            scale: 15,
        },
        LogicalType::Date32,
        LogicalType::Time64(TimeUnit::Millisecond),
        LogicalType::Time64(TimeUnit::Microsecond),
        LogicalType::Timestamp {
            unit: TimeUnit::Millisecond,
            timezone: None,
        },
        LogicalType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: Some("UTC".to_owned()),
        },
        LogicalType::Interval,
        LogicalType::Uuid,
        LogicalType::Utf8,
        LogicalType::Binary,
        LogicalType::FixedSizeBinary(8),
        LogicalType::FixedSizeBinary(16),
        LogicalType::List(Box::new(LogicalType::Int32)),
        LogicalType::List(Box::new(LogicalType::UInt32)),
        s_left,
        s_right,
    ];

    for a in &sample_types {
        for b in &sample_types {
            let ab = a.common_supertype(b);
            let ba = b.common_supertype(a);
            assert_eq!(
                ab, ba,
                "common_supertype must be commutative for ({a}, {b})"
            );
            if let Some(c) = ab {
                assert!(
                    a.can_implicitly_cast_to(&c) && b.can_implicitly_cast_to(&c),
                    "common_supertype({a}, {b}) = {c} must accept lossless implicit casts from both sides"
                );
            }
        }
    }
}

#[test]
fn leaf_value_primitives_storage_location_byte_size_and_ratio() {
    // StorageLocation normalization, Eq/Hash consistency, and strict rejection
    let s3_a: StorageLocation = "s3://my-bucket/cellar/v1".parse().unwrap();
    let s3_b: StorageLocation = "S3://my-bucket/cellar/v1///".parse().unwrap();
    assert_eq!(s3_a, s3_b);
    assert_eq!(hash_of(&s3_a), hash_of(&s3_b));
    assert_eq!(s3_a.bucket(), Some("my-bucket"));
    assert_eq!(s3_a.prefix(), Some("cellar/v1"));
    assert_eq!(s3_a.to_string(), "s3://my-bucket/cellar/v1");
    assert_eq!(s3_a.to_string().parse::<StorageLocation>().unwrap(), s3_a);
    assert_eq!(
        s3_a.join_relative("/tables/orders/").unwrap().to_string(),
        "s3://my-bucket/cellar/v1/tables/orders"
    );

    let file_a: StorageLocation = "file:///var/lib/brewdb/".parse().unwrap();
    let file_b: StorageLocation = "file:///var/lib/brewdb".parse().unwrap();
    assert_eq!(file_a, file_b);
    assert_eq!(file_a.path(), Some("/var/lib/brewdb"));
    assert_eq!(
        "file:///".parse::<StorageLocation>().unwrap().path(),
        Some("/")
    );

    let mem_a: StorageLocation = "mem://".parse().unwrap();
    assert!(mem_a.is_in_memory());
    assert_eq!(mem_a.namespace(), Some(""));
    assert_eq!(mem_a.to_string(), "mem://");

    // Reject empty bucket, whitespace, and control chars
    assert!("s3://".parse::<StorageLocation>().is_err());
    assert!("s3://   ".parse::<StorageLocation>().is_err());
    assert!("s3:///foo".parse::<StorageLocation>().is_err());
    assert!("s3://my bucket/foo".parse::<StorageLocation>().is_err());
    assert!("s3://bucket/foo bar".parse::<StorageLocation>().is_err());
    assert!("s3://bucket/foo\nbar".parse::<StorageLocation>().is_err());
    assert!("file://   ".parse::<StorageLocation>().is_err());
    assert!("http://example.com".parse::<StorageLocation>().is_err());

    // ByteSize: explicit SI vs IEC semantics, TiB Display, and from_tib
    assert_eq!("1KB".parse::<ByteSize>().unwrap().as_u64(), 1_000);
    assert_eq!("1KiB".parse::<ByteSize>().unwrap().as_u64(), 1_024);
    assert_eq!("1MB".parse::<ByteSize>().unwrap().as_u64(), 1_000_000);
    assert_eq!("1MiB".parse::<ByteSize>().unwrap().as_u64(), 1_048_576);
    assert_eq!("1GB".parse::<ByteSize>().unwrap().as_u64(), 1_000_000_000);
    assert_eq!(
        "1GiB".parse::<ByteSize>().unwrap().as_u64(),
        1024 * 1024 * 1024
    );
    assert_eq!(
        "1TB".parse::<ByteSize>().unwrap().as_u64(),
        1_000_000_000_000
    );
    let tib = ByteSize::from_tib(2).unwrap();
    assert_eq!(tib.to_string(), "2TiB");
    assert_eq!("2TiB".parse::<ByteSize>().unwrap(), tib);
    assert_eq!(ByteSize::from_tib(u64::MAX), None);
    assert!("999999999999999999999TiB".parse::<ByteSize>().is_err());

    // Ratio: -0.0 normalized to +0.0 with Eq, Ord, Hash, Display, FromStr
    let neg_zero = Ratio::new(-0.0).unwrap();
    let pos_zero = Ratio::new(0.0).unwrap();
    assert_eq!(neg_zero, pos_zero);
    assert_eq!(hash_of(&neg_zero), hash_of(&pos_zero));
    assert_eq!(neg_zero.to_string(), "0");
    assert!(pos_zero < Ratio::new(0.75).unwrap());
    assert_eq!("0.85".parse::<Ratio>().unwrap(), Ratio::new(0.85).unwrap());
    assert!("-0.0".parse::<Ratio>().unwrap() == Ratio::ZERO);
    assert!(Ratio::new(-0.01).is_err());
    assert!(Ratio::new(1.01).is_err());
    assert!(Ratio::new(f64::NAN).is_err());
    assert!(Ratio::new(f64::INFINITY).is_err());
}

config_namespace! {
    struct TestWorkerOptions,
    prefix = "runtime.worker",
    validate = TestWorkerOptions::validate_inner
    {
        pub threads: usize,
            default = 4,
            mutability = ConfigMutability::StartupFrozen,
            description = "Synchronous compute worker OS threads";
    }
}

impl TestWorkerOptions {
    fn validate_inner(&self) -> Result<(), BrewError> {
        if self.threads == 0 {
            return Err(BrewError::invalid_input(
                "runtime.worker.threads must be >= 1",
            ));
        }
        Ok(())
    }
}

config_namespace! {
    struct TestMemoryOptions,
    prefix = "runtime.memory",
    validate = TestMemoryOptions::validate_inner
    {
        pub soft_limit_ratio: Ratio,
            default = Ratio::new(0.75).unwrap(),
            mutability = ConfigMutability::DynamicSystem,
            description = "Soft memory watermark ratio";
        pub spill_limit_ratio: Ratio,
            default = Ratio::new(0.85).unwrap(),
            mutability = ConfigMutability::DynamicSystem,
            description = "Spill memory watermark ratio";
        pub hard_limit_ratio: Ratio,
            default = Ratio::new(0.92).unwrap(),
            mutability = ConfigMutability::DynamicSystem,
            description = "Hard memory watermark ratio";
    }
}

impl TestMemoryOptions {
    fn validate_inner(&self) -> Result<(), BrewError> {
        // V1: 0.50 <= soft < spill < hard <= 0.95
        if self.soft_limit_ratio.get() < 0.50
            || self.hard_limit_ratio.get() > 0.95
            || !(self.soft_limit_ratio < self.spill_limit_ratio
                && self.spill_limit_ratio < self.hard_limit_ratio)
        {
            return Err(BrewError::invalid_input(
                "V1 violated: 0.50 <= soft < spill < hard <= 0.95",
            ));
        }
        Ok(())
    }
}

config_namespace! {
    struct TestBufferOptions,
    prefix = "runtime.buffer",
    validate = TestBufferOptions::validate_inner
    {
        pub shards: usize,
            default = 64,
            mutability = ConfigMutability::StartupFrozen,
            description = "BufferManager shard count (power of two)";
    }
}

impl TestBufferOptions {
    fn validate_inner(&self) -> Result<(), BrewError> {
        // V6: power of two
        if !self.shards.is_power_of_two() {
            return Err(BrewError::invalid_input(
                "V6 violated: runtime.buffer.shards must be a power of two",
            ));
        }
        Ok(())
    }
}

config_namespace! {
    /// Test server & session namespace exercising sensitive redaction, ceilings (V5), and TLS (V4).
    struct TestServerConfig,
    prefix = "server",
    validate = TestServerConfig::validate_inner
    {
        pub location: StorageLocation,
            default = StorageLocation::parse("mem://default").unwrap(),
            mutability = ConfigMutability::StartupFrozen,
            description = "Root object-native storage location";
        pub listen_addr: String,
            default = "127.0.0.1:5433".to_owned(),
            mutability = ConfigMutability::StartupFrozen,
            description = "BrewTap listen address";
        pub require_tls_non_loopback: bool,
            default = true,
            mutability = ConfigMutability::StartupFrozen,
            description = "Require TLS for non-loopback listeners";
        pub tls_key_secret: Option<String>,
            default = None,
            mutability = ConfigMutability::StartupFrozen,
            sensitive = true,
            description = "TLS private key path or secret";
        pub max_sessions: usize,
            default = 1024,
            mutability = ConfigMutability::DynamicSystem,
            description = "Maximum authenticated sessions";
        pub max_query_timeout_ms: u64,
            default = 600_000,
            mutability = ConfigMutability::DynamicSystem,
            description = "System ceiling for per-query timeout";
        pub max_query_memory_limit_bytes: ByteSize,
            default = ByteSize::from_gib(2).unwrap(),
            mutability = ConfigMutability::DynamicSystem,
            description = "System ceiling for per-query memory";
        pub brewtap_max_frame_bytes: ByteSize,
            default = ByteSize::from_mib(16).unwrap(),
            mutability = ConfigMutability::StartupFrozen,
            description = "BrewTap V1 maximum frame payload bytes";
        pub brewtap_max_chunk_bytes: ByteSize,
            default = ByteSize::from_mib(4).unwrap(),
            mutability = ConfigMutability::DynamicSystem,
            description = "BrewTap V1 maximum DataBatch chunk bytes";
    }
}

impl TestServerConfig {
    fn validate_inner(&self) -> Result<(), BrewError> {
        // V4: non-loopback requires TLS when require_tls_non_loopback is true
        let is_loopback =
            self.listen_addr.starts_with("127.0.0.1:") || self.listen_addr.starts_with("[::1]:");
        if !is_loopback && self.require_tls_non_loopback && self.tls_key_secret.is_none() {
            return Err(BrewError::invalid_input(
                "V4 violated: non-loopback listener requires server.tls_key_secret",
            ));
        }
        // V7: chunk <= frame
        if self.brewtap_max_chunk_bytes > self.brewtap_max_frame_bytes {
            return Err(BrewError::invalid_input(
                "V7 violated: brewtap_max_chunk_bytes must be <= brewtap_max_frame_bytes",
            ));
        }
        Ok(())
    }
}

config_namespace! {
    /// Test session namespace with ceiling_key (V5) and view_lag (V2).
    struct TestSessionConfig,
    prefix = "session"
    {
        pub view_lag_ms: Duration,
            default = Duration::from_secs(1),
            mutability = ConfigMutability::DynamicSystemWithSessionOverride,
            description = "Replica read freshness bound S";
        pub query_timeout_ms: u64,
            default = 300_000,
            mutability = ConfigMutability::DynamicSystemWithSessionOverride,
            ceiling_key = "server.max_query_timeout_ms",
            description = "Per-query timeout in milliseconds";
        pub query_memory_limit_bytes: ByteSize,
            default = ByteSize::from_mib(512).unwrap(),
            mutability = ConfigMutability::DynamicSystemWithSessionOverride,
            ceiling_key = "server.max_query_memory_limit_bytes",
            description = "Per-query memory limit";
        pub search_path: Vec<String>,
            default = vec!["main".to_owned()],
            mutability = ConfigMutability::SessionOnly,
            description = "Unqualified schema search path";
    }
}

config_namespace! {
    /// Test Cellar/Vortex namespace with table_overridable fields and V3 cross-validation.
    struct TestCellarConfig,
    prefix = "cellar"
    {
        pub vortex_part_rows: usize,
            default = 8192,
            mutability = ConfigMutability::DynamicSystem,
            table_overridable = true,
            description = "Rows per aligned Vortex part";
        pub vortex_row_group_rows: usize,
            default = 122_880,
            mutability = ConfigMutability::DynamicSystem,
            table_overridable = true,
            description = "Rows per Vortex row group";
        pub compaction_interval_ms: u64,
            default = 30_000,
            mutability = ConfigMutability::DynamicSystem,
            description = "Background compaction interval";
    }
}

fn build_full_config_options() -> ConfigOptions {
    let mut opts = ConfigOptions::new();
    opts.register_extension(TestWorkerOptions::default())
        .unwrap();
    opts.register_extension(TestBufferOptions::default())
        .unwrap();
    opts.register_extension(TestMemoryOptions::default())
        .unwrap();
    opts.register_extension(TestServerConfig::default())
        .unwrap();
    opts.register_extension(TestSessionConfig::default())
        .unwrap();
    opts.register_extension(TestCellarConfig::default())
        .unwrap();

    // Cross-extension validator enforcing V2 (S < T=1h) and V3 (row_group >= part, multiple of 1024).
    opts.add_cross_validator(|cfg| {
        let session = cfg.extension::<TestSessionConfig>().unwrap();
        // V2: S < T (3600s)
        if session.view_lag_ms >= Duration::from_secs(3600) {
            return Err(BrewError::invalid_input(
                "V2 violated: session.view_lag_ms must be strictly < T (3600s)",
            ));
        }
        let cellar = cfg.extension::<TestCellarConfig>().unwrap();
        // V3: FastLanes 1024 multiple and row_group_rows >= part_rows
        if cellar.vortex_part_rows == 0 || !cellar.vortex_part_rows.is_multiple_of(1024) {
            return Err(BrewError::invalid_input(
                "V3 violated: cellar.vortex_part_rows must be a positive multiple of 1024",
            ));
        }
        if cellar.vortex_row_group_rows < cellar.vortex_part_rows {
            return Err(BrewError::invalid_input(
                "V3 violated: cellar.vortex_row_group_rows must be >= cellar.vortex_part_rows",
            ));
        }
        Ok(())
    });

    opts
}

#[test]
fn dotted_config_six_level_precedence_env_mapping_reset_and_redaction() {
    assert_eq!(
        env_var_to_dotted_key("BREWDB_RUNTIME__MEMORY__SOFT_LIMIT_RATIO"),
        Some("runtime.memory.soft_limit_ratio".to_owned())
    );
    assert_eq!(
        dotted_key_to_env_var("server.max_sessions"),
        "BREWDB_SERVER__MAX_SESSIONS"
    );
    assert_eq!(env_var_to_dotted_key("OTHER_VAR"), None);
    assert_eq!(env_var_to_dotted_key("BREWDB_SINGLE"), None);

    let mut opts = build_full_config_options();

    // 1. Default
    assert_eq!(
        opts.extension::<TestServerConfig>().unwrap().max_sessions,
        1024
    );
    assert_eq!(
        opts.effective_source("server.max_sessions"),
        ConfigSource::Default
    );
    assert!(!opts.is_overridden("server.max_sessions"));

    // 2. ConfigFile (TOML)
    opts.apply_from_source(
        ConfigSource::ConfigFile,
        &[
            ("server.max_sessions", "2048"),
            ("server.tls_key_secret", "super-secret-pem-key"),
        ],
    )
    .unwrap();
    assert_eq!(
        opts.extension::<TestServerConfig>().unwrap().max_sessions,
        2048
    );
    assert_eq!(
        opts.effective_source("server.max_sessions"),
        ConfigSource::ConfigFile
    );

    // Sensitive redaction on SHOW / entry() / entries()
    let secret_entry = opts.entry("server.tls_key_secret").unwrap();
    assert!(secret_entry.sensitive);
    assert_eq!(
        secret_entry.value.as_deref(),
        Some(ConfigEntry::REDACTED_VALUE)
    );
    assert_eq!(secret_entry.display_value(), "<redacted>");
    assert!(
        opts.entries()
            .iter()
            .any(|e| e.key == "server.tls_key_secret" && e.display_value() == "<redacted>")
    );

    // 3. Env (BREWDB_*) outranks ConfigFile
    opts.apply_env_vars([
        ("BREWDB_SERVER__MAX_SESSIONS", "3072"),
        ("UNRELATED_ENV", "ignored"),
    ])
    .unwrap();
    assert_eq!(
        opts.extension::<TestServerConfig>().unwrap().max_sessions,
        3072
    );
    assert_eq!(
        opts.effective_source("server.max_sessions"),
        ConfigSource::Env
    );

    // 4. DynamicSystem (ALTER SYSTEM) outranks Env
    opts.apply_from_source(
        ConfigSource::DynamicSystem,
        &[("server.max_sessions", "4096")],
    )
    .unwrap();
    assert_eq!(
        opts.extension::<TestServerConfig>().unwrap().max_sessions,
        4096
    );
    assert_eq!(
        opts.effective_source("server.max_sessions"),
        ConfigSource::DynamicSystem
    );

    // 5. Cli outranks DynamicSystem (restart emergency override)
    opts.apply_from_source(ConfigSource::Cli, &[("server.max_sessions", "5120")])
        .unwrap();
    assert_eq!(
        opts.extension::<TestServerConfig>().unwrap().max_sessions,
        5120
    );
    assert_eq!(
        opts.effective_source("server.max_sessions"),
        ConfigSource::Cli
    );

    // Lower-priority ConfigFile update cannot overwrite higher-priority Cli
    opts.apply_from_source(ConfigSource::ConfigFile, &[("server.max_sessions", "999")])
        .unwrap();
    assert_eq!(
        opts.extension::<TestServerConfig>().unwrap().max_sessions,
        5120
    );

    // Resetting Cli falls back to DynamicSystem (4096), then ALTER SYSTEM RESET falls back to Env (3072)
    opts.reset_source_key(ConfigSource::Cli, "server.max_sessions")
        .unwrap();
    assert_eq!(
        opts.extension::<TestServerConfig>().unwrap().max_sessions,
        4096
    );
    assert_eq!(
        opts.effective_source("server.max_sessions"),
        ConfigSource::DynamicSystem
    );

    opts.reset_source_key(ConfigSource::DynamicSystem, "server.max_sessions")
        .unwrap();
    assert_eq!(
        opts.extension::<TestServerConfig>().unwrap().max_sessions,
        3072
    );
    assert_eq!(
        opts.effective_source("server.max_sessions"),
        ConfigSource::Env
    );
}

#[test]
fn atomic_config_store_cross_validation_and_zero_side_effects_on_rollback() {
    let opts = build_full_config_options();
    let store = ConfigStore::new(opts).unwrap();

    // Valid atomic multi-field dynamic update (V1 watermarks shifted together)
    let snap1 = store
        .apply_dynamic_system(&[
            ("runtime.memory.soft_limit_ratio", "0.70"),
            ("runtime.memory.spill_limit_ratio", "0.82"),
            ("runtime.memory.hard_limit_ratio", "0.90"),
        ])
        .unwrap();
    assert_eq!(
        snap1
            .extension::<TestMemoryOptions>()
            .unwrap()
            .hard_limit_ratio,
        Ratio::new(0.90).unwrap()
    );

    // Batch where first key is valid (max_sessions) and second key violates V1 -> ZERO side effects!
    let err = store
        .apply_dynamic_system(&[
            ("server.max_sessions", "9999"),
            ("runtime.memory.hard_limit_ratio", "0.97"),
        ])
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
    let unchanged = store.snapshot();
    assert_eq!(
        unchanged
            .extension::<TestServerConfig>()
            .unwrap()
            .max_sessions,
        1024
    );
    assert_eq!(
        unchanged
            .extension::<TestMemoryOptions>()
            .unwrap()
            .hard_limit_ratio,
        Ratio::new(0.90).unwrap()
    );

    // StartupFrozen and SessionOnly rejected by ALTER SYSTEM
    assert!(
        store
            .apply_dynamic_system(&[("runtime.worker.threads", "16")])
            .is_err()
    );
    assert!(
        store
            .apply_dynamic_system(&[("session.search_path", "public")])
            .is_err()
    );

    // V2 violation (S >= T) rejected atomically
    assert!(
        store
            .apply_dynamic_system(&[("session.view_lag_ms", "3600s")])
            .is_err()
    );

    // V7 violation (chunk > frame) rejected atomically
    assert!(
        store
            .apply_dynamic_system(&[("server.brewtap_max_chunk_bytes", "32MiB")])
            .is_err()
    );

    // V4 violation at boot (non-loopback without TLS secret)
    let mut boot_opts = build_full_config_options();
    assert!(
        boot_opts
            .apply_from_source(ConfigSource::Cli, &[("server.listen_addr", "0.0.0.0:5433")])
            .is_err()
    );
    // V6 violation at boot (non-power-of-two shards)
    assert!(
        boot_opts
            .apply_from_source(ConfigSource::Cli, &[("runtime.buffer.shards", "100")])
            .is_err()
    );
}

#[test]
fn four_layer_runtime_snapshots_session_ceilings_and_table_overrides() {
    let store = ConfigStore::new(build_full_config_options()).unwrap();
    let system_snap = store.snapshot();

    // Layer 3: SessionConfigOverrides validates mutability and ceiling_key (V5)
    let mut session = SessionConfigOverrides::new();
    assert!(
        session
            .set(&system_snap, "runtime.worker.threads", "16")
            .is_err()
    );
    assert!(
        session
            .set(&system_snap, "server.max_sessions", "2048")
            .is_err()
    );
    // Exceeds server.max_query_timeout_ms (600_000)
    assert!(
        session
            .set(&system_snap, "session.query_timeout_ms", "900000")
            .is_err()
    );
    // Exceeds server.max_query_memory_limit_bytes (2GiB)
    assert!(
        session
            .set(&system_snap, "session.query_memory_limit_bytes", "4GiB")
            .is_err()
    );

    // Valid session overrides within ceilings
    session
        .set(&system_snap, "session.query_timeout_ms", "120000")
        .unwrap();
    session
        .set(&system_snap, "session.query_memory_limit_bytes", "1GiB")
        .unwrap();
    session
        .set(&system_snap, "session.search_path", "analytics, public")
        .unwrap();
    assert_eq!(session.len(), 3);

    // Layer 4: QueryConfig immutable snapshot with O(1) extension::<T>()
    let query_cfg = session.materialize(&system_snap).unwrap();
    let sess_ext = query_cfg.extension::<TestSessionConfig>().unwrap();
    assert_eq!(sess_ext.query_timeout_ms, 120_000);
    assert_eq!(
        sess_ext.query_memory_limit_bytes,
        ByteSize::from_gib(1).unwrap()
    );
    assert_eq!(sess_ext.search_path, vec!["analytics", "public"]);

    // Session RESET falls back cleanly
    assert!(session.reset("session.query_timeout_ms"));
    let query_cfg2 = session.materialize(&system_snap).unwrap();
    assert_eq!(
        query_cfg2
            .extension::<TestSessionConfig>()
            .unwrap()
            .query_timeout_ms,
        300_000
    );

    // Table-level sparse overrides (Cellar SetConfig Action)
    let mut table_overrides = TableConfigOverrides::new();
    // Non-table-overridable field rejected
    assert!(
        table_overrides
            .set(&system_snap, "cellar.compaction_interval_ms", "5000")
            .is_err()
    );
    assert!(
        table_overrides
            .set(&system_snap, "runtime.worker.threads", "8")
            .is_err()
    );
    // V3 invariant enforced on table override (not multiple of 1024)
    assert!(
        table_overrides
            .set(&system_snap, "cellar.vortex_part_rows", "5000")
            .is_err()
    );
    // Valid table_overridable fields accepted and materialized
    table_overrides
        .set(&system_snap, "cellar.vortex_part_rows", "16384")
        .unwrap();
    table_overrides
        .set(&system_snap, "cellar.vortex_row_group_rows", "262144")
        .unwrap();
    let table_cfg = table_overrides.apply_to(&system_snap).unwrap();
    let cellar_ext = table_cfg.extension::<TestCellarConfig>().unwrap();
    assert_eq!(cellar_ext.vortex_part_rows, 16_384);
    assert_eq!(cellar_ext.vortex_row_group_rows, 262_144);
    // Baseline system snapshot remains untouched
    assert_eq!(
        system_snap
            .extension::<TestCellarConfig>()
            .unwrap()
            .vortex_part_rows,
        8192
    );
}

#[test]
fn pure_logical_schema_permits_duplicates_and_derived_expressions() {
    // Empty schema
    let empty = Schema::empty();
    assert!(empty.is_empty());
    assert_eq!(empty.len(), 0);
    assert_eq!(empty.to_string(), "()");
    assert!(empty.validate().is_ok());

    // Self-join duplicate column names (SELECT e.id, m.id) and derived expression without ColumnId
    let schema = Schema::new(vec![
        Field::non_null("id", LogicalType::Int64),
        Field::nullable("id", LogicalType::Int64),
        Field::nullable("a + 1", LogicalType::Int64),
        Field::nullable("", LogicalType::Utf8),
    ]);
    assert!(schema.validate().is_ok());
    assert_eq!(schema.len(), 4);
    assert!(!schema.is_empty());
    assert_eq!(schema.index_of_first("id"), Some(0));
    assert_eq!(schema.indices_of("id"), vec![0, 1]);
    assert_eq!(schema.indices_of("missing"), Vec::<usize>::new());
    assert_eq!(
        schema.types().cloned().collect::<Vec<_>>(),
        vec![
            LogicalType::Int64,
            LogicalType::Int64,
            LogicalType::Int64,
            LogicalType::Utf8,
        ]
    );
    assert_eq!(
        schema.names().collect::<Vec<_>>(),
        vec!["id", "id", "a + 1", ""]
    );
    assert_eq!(
        schema.to_string(),
        "(id: INT64 NOT NULL, id: INT64, a + 1: INT64, : VARCHAR)"
    );

    // Duplicate projection (SELECT a, a)
    let dup_proj = schema.project(&[0, 0, 2]).unwrap();
    assert_eq!(dup_proj.len(), 3);
    assert_eq!(dup_proj.field(0), dup_proj.field(1));
    assert_eq!(dup_proj.indices_of("id"), vec![0, 1]);
    assert_eq!(
        schema.project(&[99]).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );

    // Eq / Hash / IntoIterator round-trip
    let rebuilt: Schema = dup_proj.clone().into_iter().collect();
    assert_eq!(rebuilt, dup_proj);
    assert_eq!(hash_of(&rebuilt), hash_of(&dup_proj));

    // Propagates invalid LogicalType validation errors
    let bad_schema = Schema::new(vec![Field::nullable(
        "bad_dec",
        LogicalType::Decimal128 {
            precision: 0,
            scale: 0,
        },
    )]);
    assert_eq!(bad_schema.validate().unwrap_err().kind(), ErrorKind::Type);
}

#[test]
fn nested_namespace_dispatch_and_reset_preserve_source_precedence() {
    config_namespace! {
        struct InvalidPrefix, prefix = "runtime..worker" {
            pub threads: usize, default = 1, mutability = ConfigMutability::StartupFrozen, description = "threads";
        }
    }
    config_namespace! {
        struct DuplicateWorker, prefix = "runtime.worker" {
            pub threads: usize, default = 1, mutability = ConfigMutability::StartupFrozen, description = "threads";
        }
    }
    let mut opts = build_full_config_options();
    assert!(opts.register_extension(InvalidPrefix::default()).is_err());
    assert!(opts.register_extension(DuplicateWorker::default()).is_err());
    for key in [
        "runtime..worker.threads",
        "runtime.worker.",
        ".worker.threads",
        "runtime.worker__threads",
        "runtime.worker.threads.extra",
    ] {
        assert!(opts.entry(key).is_err());
    }
    assert_eq!(
        env_var_to_dotted_key("BREWDB_RUNTIME___WORKER__THREADS"),
        None
    );
    let key = "runtime.memory.soft_limit_ratio";
    let env = dotted_key_to_env_var(key);
    assert_eq!(env, "BREWDB_RUNTIME__MEMORY__SOFT_LIMIT_RATIO");
    opts.apply_env_vars([
        (env.as_str(), "0.65"),
        ("BREWDB_RUNTIME__WORKER__THREADS", "3"),
    ])
    .unwrap();
    opts.apply_from_source(ConfigSource::Cli, &[(key, "0.70")])
        .unwrap();
    assert_eq!(
        opts.extension::<TestMemoryOptions>()
            .unwrap()
            .soft_limit_ratio
            .get(),
        0.70
    );
    opts.reset_source_key(ConfigSource::Cli, key).unwrap();
    assert_eq!(
        opts.extension::<TestMemoryOptions>()
            .unwrap()
            .soft_limit_ratio
            .get(),
        0.65
    );
    opts.reset_source_key(ConfigSource::Env, key).unwrap();
    assert_eq!(
        opts.extension::<TestMemoryOptions>()
            .unwrap()
            .soft_limit_ratio
            .get(),
        0.75
    );
    assert_eq!(opts.extension::<TestWorkerOptions>().unwrap().threads, 3);
}

#[test]
fn nested_keys_enforce_session_ceilings_and_redact_entries() {
    config_namespace! {
        struct ClientOptions, prefix = "client.session" {
            pub parallelism: usize, default = 1,
                mutability = ConfigMutability::DynamicSystemWithSessionOverride,
                ceiling_key = "runtime.worker.threads",
                description = "Session concurrency";
            pub secret: String, default = String::new(),
                mutability = ConfigMutability::SessionOnly,
                sensitive = true,
                description = "Secret value";
        }
    }
    let mut opts = build_full_config_options();
    opts.register_extension(ClientOptions::default()).unwrap();
    let key = "client.session.parallelism";
    let err = opts.set(key, "invalid").unwrap_err();
    assert!(err.to_string().contains(key));
    opts.apply_from_source(
        ConfigSource::Session,
        &[(key, "3"), ("client.session.secret", "sensitive")],
    )
    .unwrap();
    assert!(opts.set("runtime.worker.threads", "2").is_err());
    assert_eq!(opts.extension::<TestWorkerOptions>().unwrap().threads, 4);
    assert!(
        opts.apply_from_source(ConfigSource::Session, &[(key, "5")])
            .is_err()
    );
    assert_eq!(opts.extension::<ClientOptions>().unwrap().parallelism, 3);
    assert!(
        !opts
            .entry("client.session.secret")
            .unwrap()
            .display_value()
            .contains("sensitive")
    );
}
