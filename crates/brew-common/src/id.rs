//! Strongly-typed stable identifiers for BrewDB (15 types total).
//!
//! Design invariants (from `docs/zh/design/workspace.md` Section 4.1):
//! - Global entities and immutable objects use 128-bit RFC 9562 UUIDv7
//!   `#[repr(transparent)]` newtypes requiring zero central ID coordination.
//! - **`TxnId` intentionally does NOT implement `PartialOrd` or `Ord`** so it
//!   can never be mistakenly compared for MVCC / row visibility ordering.
//! - **`CommitNumber` (`u64`, dense per-Head-Log) and `SequenceNumber` (`i64`,
//!   sparse per-table) are strictly isolated types** with no implicit
//!   conversions or cross-type comparisons.

use std::collections::hash_map::RandomState;
use std::fmt;
use std::hash::{BuildHasher, Hasher};
use std::str::FromStr;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::error::BrewError;

/// Internal monotonic generator state for RFC 9562 UUIDv7.
struct UuidV7Generator {
    last_ms: u64,
    /// 12-bit monotonic sub-millisecond counter (`rand_a` field, 0..=4095).
    seq: u16,
    rng_state: u64,
}

impl UuidV7Generator {
    fn seed_if_needed(&mut self) {
        if self.rng_state == 0 {
            let mut h = RandomState::new().build_hasher();
            h.write_u64(
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_or(0, |d| d.as_nanos() as u64),
            );
            h.write_u32(std::process::id());
            let mut seed = h.finish();
            if seed == 0 {
                seed = 0x9E37_79B9_7F4A_7C15;
            }
            self.rng_state = seed;
        }
    }

    fn next_rand_u64(&mut self) -> u64 {
        // SplitMix64 mixing + fresh OS RandomState entropy perturbation.
        let extra = RandomState::new().build_hasher().finish();
        self.rng_state = self.rng_state.wrapping_add(0x9E37_79B9_7F4A_7C15) ^ extra;
        let mut z = self.rng_state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn generate(&mut self) -> u128 {
        self.seed_if_needed();

        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64)
            & 0x0000_FFFF_FFFF_FFFF;

        let rand_bits = self.next_rand_u64();

        let (ts_ms, seq) = if now_ms > self.last_ms {
            // Start sub-millisecond counter in lower half to leave headroom for bursts.
            let initial_seq = (rand_bits as u16) & 0x07FF;
            self.last_ms = now_ms;
            self.seq = initial_seq;
            (now_ms, initial_seq)
        } else {
            // Same millisecond or backward clock drift: advance monotonically.
            if self.seq < 0x0FFF {
                self.seq += 1;
            } else {
                self.last_ms = self.last_ms.wrapping_add(1) & 0x0000_FFFF_FFFF_FFFF;
                self.seq = 0;
            }
            (self.last_ms, self.seq)
        };

        let rand_b = self.next_rand_u64() & 0x3FFF_FFFF_FFFF_FFFF; // 62 bits

        // RFC 9562 UUIDv7 bit layout:
        // bits 127..80 (48 bits): unix_ts_ms
        // bits  79..76 ( 4 bits): version = 0b0111 (7)
        // bits  75..64 (12 bits): rand_a (monotonic counter)
        // bits  63..62 ( 2 bits): variant = 0b10
        // bits  61..0  (62 bits): rand_b
        ((ts_ms as u128) << 80)
            | (0x7u128 << 76)
            | ((seq as u128) << 64)
            | (0b10u128 << 62)
            | (rand_b as u128)
    }
}

static UUID_V7_GEN: Mutex<UuidV7Generator> = Mutex::new(UuidV7Generator {
    last_ms: 0,
    seq: 0,
    rng_state: 0,
});

fn generate_uuid_v7_u128() -> u128 {
    let mut guard = UUID_V7_GEN
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    guard.generate()
}

fn format_uuid(value: u128, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let bytes = value.to_be_bytes();
    write!(
        f,
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15],
    )
}

fn parse_uuid(s: &str, type_name: &str) -> Result<u128, BrewError> {
    let bytes = s.as_bytes();
    let hex_only = match bytes.len() {
        36 => {
            if bytes[8] != b'-' || bytes[13] != b'-' || bytes[18] != b'-' || bytes[23] != b'-' {
                return Err(BrewError::invalid_input(format!(
                    "invalid {type_name} UUID format: `{s}`"
                )));
            }
            let mut buf = [0u8; 32];
            buf[0..8].copy_from_slice(&bytes[0..8]);
            buf[8..12].copy_from_slice(&bytes[9..13]);
            buf[12..16].copy_from_slice(&bytes[14..18]);
            buf[16..20].copy_from_slice(&bytes[19..23]);
            buf[20..32].copy_from_slice(&bytes[24..36]);
            buf
        }
        32 => {
            let mut buf = [0u8; 32];
            buf.copy_from_slice(bytes);
            buf
        }
        _ => {
            return Err(BrewError::invalid_input(format!(
                "invalid {type_name} UUID length (expected 32 or 36 chars): `{s}`"
            )));
        }
    };

    let mut out: u128 = 0;
    for &b in &hex_only {
        let nibble = match b {
            b'0'..=b'9' => (b - b'0') as u128,
            b'a'..=b'f' => (b - b'a' + 10) as u128,
            b'A'..=b'F' => (b - b'A' + 10) as u128,
            _ => {
                return Err(BrewError::invalid_input(format!(
                    "invalid hex character in {type_name} UUID: `{s}`"
                )));
            }
        };
        out = (out << 4) | nibble;
    }
    Ok(out)
}

macro_rules! define_uuid_v7_id {
    ($(#[$meta:meta])* $name:ident, ordered = true) => {
        $(#[$meta])*
        #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        #[repr(transparent)]
        pub struct $name(u128);

        define_uuid_v7_id!(@impl_common $name);
    };
    ($(#[$meta:meta])* $name:ident, ordered = false) => {
        $(#[$meta])*
        #[derive(Clone, Copy, PartialEq, Eq, Hash)]
        #[repr(transparent)]
        pub struct $name(u128);

        define_uuid_v7_id!(@impl_common $name);
    };
    (@impl_common $name:ident) => {
        impl $name {
            /// Generates a new globally unique RFC 9562 UUIDv7 identifier.
            #[inline]
            pub fn new_v7() -> Self {
                Self(generate_uuid_v7_u128())
            }

            /// Returns the all-zero nil sentinel identifier.
            #[inline]
            pub const fn nil() -> Self {
                Self(0)
            }

            /// Constructs an identifier from its raw 128-bit representation.
            #[inline]
            pub const fn from_u128(raw: u128) -> Self {
                Self(raw)
            }

            /// Returns the raw 128-bit representation.
            #[inline]
            pub const fn as_u128(self) -> u128 {
                self.0
            }

            /// Constructs an identifier from big-endian bytes.
            #[inline]
            pub const fn from_bytes(bytes: [u8; 16]) -> Self {
                Self(u128::from_be_bytes(bytes))
            }

            /// Encodes the identifier into big-endian bytes.
            #[inline]
            pub const fn to_bytes(self) -> [u8; 16] {
                self.0.to_be_bytes()
            }

            /// Returns `true` if this identifier is the all-zero nil sentinel.
            #[inline]
            pub const fn is_nil(self) -> bool {
                self.0 == 0
            }

            /// Extracts the 48-bit Unix millisecond timestamp from a UUIDv7 value.
            #[inline]
            pub const fn timestamp_ms(self) -> u64 {
                (self.0 >> 80) as u64
            }

            /// Extracts the 4-bit UUID version nibble (expected `7` for UUIDv7).
            #[inline]
            pub const fn version(self) -> u8 {
                ((self.0 >> 76) & 0x0F) as u8
            }

            /// Extracts the 2-bit RFC 4122/9562 variant field (expected `0b10` = 2).
            #[inline]
            pub const fn variant(self) -> u8 {
                ((self.0 >> 62) & 0x03) as u8
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                format_uuid(self.0, f)
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}(", stringify!($name))?;
                format_uuid(self.0, f)?;
                write!(f, ")")
            }
        }

        impl FromStr for $name {
            type Err = BrewError;

            fn from_str(s: &str) -> Result<Self, Self::Err> {
                parse_uuid(s, stringify!($name)).map(Self)
            }
        }
    };
}

define_uuid_v7_id!(
    /// Globally unique stable database identifier (UUIDv7).
    DatabaseId,
    ordered = true
);

define_uuid_v7_id!(
    /// Globally unique stable schema identifier (UUIDv7).
    SchemaId,
    ordered = true
);

define_uuid_v7_id!(
    /// Globally unique stable table or view identifier (UUIDv7).
    TableId,
    ordered = true
);

define_uuid_v7_id!(
    /// Globally unique stable user account identifier (UUIDv7).
    UserId,
    ordered = true
);

define_uuid_v7_id!(
    /// Globally unique query identifier (UUIDv7, OpenTelemetry TraceID compatible).
    QueryId,
    ordered = true
);

define_uuid_v7_id!(
    /// Globally unique transaction identity for 2PC paths and idempotency (UUIDv7).
    ///
    /// Intentionally does **not** implement `PartialOrd` or `Ord`: `TxnId` must
    /// never be compared to determine visibility order. Use [`SequenceNumber`]
    /// for row visibility and [`CommitNumber`] for Head Log ordering.
    ///
    /// ```compile_fail
    /// use brew_common::TxnId;
    /// let a = TxnId::new_v7();
    /// let b = TxnId::new_v7();
    /// let _ = a < b;
    /// ```
    TxnId,
    ordered = false
);

define_uuid_v7_id!(
    /// Globally unique write batch identifier naming terminal `.vortex` keys (UUIDv7).
    WriteId,
    ordered = true
);

define_uuid_v7_id!(
    /// Globally unique Head CAS attempt identifier for overflow keys and uncertain-write resolution (UUIDv7).
    AttemptId,
    ordered = true
);

define_uuid_v7_id!(
    /// Globally unique immutable file/object identifier for DVs, PK LSM-SSTs, and Blobs (UUIDv7).
    FileId,
    ordered = true
);

/// Compact per-table file sequence number assigned when a file enters committed `TableState`.
///
/// Used by 4 KiB PK LSM-SST locators `(FileSeq, RowIdx, seq)` and `FileSeq <-> relative_path` maps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct FileSeq(u64);

impl FileSeq {
    /// Zero sentinel file sequence.
    pub const ZERO: Self = Self(0);

    #[inline]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    #[inline]
    pub const fn get(self) -> u64 {
        self.0
    }

    #[inline]
    pub const fn next_checked(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(v) => Some(Self(v)),
            None => None,
        }
    }
}

impl fmt::Display for FileSeq {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for FileSeq {
    type Err = BrewError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        s.parse::<u64>()
            .map(Self)
            .map_err(|e| BrewError::invalid_input(format!("invalid FileSeq `{s}`: {e}")))
    }
}

/// Stable per-table column identifier (aligned with Iceberg Field ID).
///
/// Preserved across column renames and reorders; never reused after drop.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct ColumnId(u32);

impl ColumnId {
    /// Zero sentinel column identifier.
    pub const ZERO: Self = Self(0);

    #[inline]
    pub const fn new(value: u32) -> Self {
        Self(value)
    }

    #[inline]
    pub const fn get(self) -> u32 {
        self.0
    }

    #[inline]
    pub const fn next_checked(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(v) => Some(Self(v)),
            None => None,
        }
    }
}

impl fmt::Display for ColumnId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for ColumnId {
    type Err = BrewError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        s.parse::<u32>()
            .map(Self)
            .map_err(|e| BrewError::invalid_input(format!("invalid ColumnId `{s}`: {e}")))
    }
}

/// Dense, strictly monotonic per-Head-Log commit number (`commit`).
///
/// Increments by exactly `+1` on every accepted Head CAS. Strictly isolated from
/// [`SequenceNumber`] (`seq`): neither implicit conversion nor comparison between
/// `CommitNumber` and `SequenceNumber` is permitted.
///
/// ```compile_fail
/// use brew_common::{CommitNumber, SequenceNumber};
/// let c = CommitNumber::new(1);
/// let s = SequenceNumber::new(1);
/// let _ = c == s;
/// ```
///
/// ```compile_fail
/// use brew_common::{CommitNumber, SequenceNumber};
/// let c = CommitNumber::new(1);
/// let _s: SequenceNumber = c.into();
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct CommitNumber(u64);

impl CommitNumber {
    /// Initial commit number before any record is committed.
    pub const ZERO: Self = Self(0);

    #[inline]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    #[inline]
    pub const fn get(self) -> u64 {
        self.0
    }

    #[inline]
    pub const fn next_checked(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(v) => Some(Self(v)),
            None => None,
        }
    }

    #[inline]
    pub const fn checked_sub(self, rhs: u64) -> Option<Self> {
        match self.0.checked_sub(rhs) {
            Some(v) => Some(Self(v)),
            None => None,
        }
    }

    /// Formats the commit number as a 20-digit zero-padded decimal string for
    /// lexicographically ordered object keys (`wal/<first_commit>`, `checkpoints/<commit>`).
    #[inline]
    pub fn format_20_digits(self) -> String {
        format!("{:020}", self.0)
    }
}

impl fmt::Display for CommitNumber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for CommitNumber {
    type Err = BrewError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        s.parse::<u64>()
            .map(Self)
            .map_err(|e| BrewError::invalid_input(format!("invalid CommitNumber `{s}`: {e}")))
    }
}

/// Sparse, strictly monotonic per-table logical sequence number (`seq`).
///
/// Allocated during write buffering for row visibility, deletion vectors, and
/// compaction/bake cutoffs; background maintenance never allocates a new `seq`.
/// Strictly isolated from [`CommitNumber`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct SequenceNumber(i64);

impl SequenceNumber {
    /// Zero sequence number (initial empty table high-water mark).
    pub const ZERO: Self = Self(0);
    /// Minimum representable sequence number.
    pub const MIN: Self = Self(i64::MIN);

    #[inline]
    pub const fn new(value: i64) -> Self {
        Self(value)
    }

    #[inline]
    pub const fn get(self) -> i64 {
        self.0
    }

    #[inline]
    pub const fn next_checked(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(v) => Some(Self(v)),
            None => None,
        }
    }

    #[inline]
    pub const fn checked_sub(self, rhs: i64) -> Option<Self> {
        match self.0.checked_sub(rhs) {
            Some(v) => Some(Self(v)),
            None => None,
        }
    }
}

impl fmt::Display for SequenceNumber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for SequenceNumber {
    type Err = BrewError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        s.parse::<i64>()
            .map(Self)
            .map_err(|e| BrewError::invalid_input(format!("invalid SequenceNumber `{s}`: {e}")))
    }
}

/// Monotonic fencing generation for write-unit and maintenance-unit leases.
///
/// Persisted in `head.lease` (and per-unit tables inside `TableState`) as the
/// sole safety fencing authority (Protocol Invariant I3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct LeaseGeneration(u64);

impl LeaseGeneration {
    /// Initial generation before any lease is acquired.
    pub const ZERO: Self = Self(0);

    #[inline]
    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    #[inline]
    pub const fn get(self) -> u64 {
        self.0
    }

    #[inline]
    pub const fn next_checked(self) -> Option<Self> {
        match self.0.checked_add(1) {
            Some(v) => Some(Self(v)),
            None => None,
        }
    }
}

impl fmt::Display for LeaseGeneration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for LeaseGeneration {
    type Err = BrewError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        s.parse::<u64>()
            .map(Self)
            .map_err(|e| BrewError::invalid_input(format!("invalid LeaseGeneration `{s}`: {e}")))
    }
}

/// Globally unique shared block-cache key (aligned with `workspace.md` §4.1 and `runtime.md` §5.1).
///
/// Combines database identity, file identity, physical version tag (guarding against
/// path reuse), and intra-file block index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct BlockId {
    pub database_id: DatabaseId,
    pub file_id: FileId,
    pub version_tag: u64,
    pub block_index: u32,
}

impl BlockId {
    #[inline]
    pub const fn new(
        database_id: DatabaseId,
        file_id: FileId,
        version_tag: u64,
        block_index: u32,
    ) -> Self {
        Self {
            database_id,
            file_id,
            version_tag,
            block_index,
        }
    }
}

impl fmt::Display for BlockId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}:{}:v{}#{}",
            self.database_id, self.file_id, self.version_tag, self.block_index
        )
    }
}
