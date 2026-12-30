//! Configuration primitives and static validation helpers.
//!
//! Covers storage location URIs (`s3://`/`gs://`/`az://`/`file://`/`mem://`),
//! three-tier config scopes (`server.md` §7.1), byte-size parsing, bounded ratios,
//! memory watermark invariants, and `vector_chunk_size` alignment checks.

use std::fmt;
use std::str::FromStr;

use crate::error::BrewError;

/// Configuration mutability scope (aligned with `docs/zh/design/server.md` §7.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ConfigScope {
    /// Frozen at Engine startup; runtime changes are rejected.
    StartupFrozen,
    /// Persisted dynamically via `ALTER SYSTEM` into `catalog/` Head Log.
    DynamicSystem,
    /// Session-scoped override via `SET`, bounded by system ceilings.
    Session,
}

/// Unified object-native storage location URI.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum StorageLocation {
    S3(String),
    Gcs(String),
    Azure(String),
    File(String),
    Mem(String),
}

impl StorageLocation {
    /// Parses and validates a location URI (`s3://`, `gs://`, `az://`, `file://`, `mem://`).
    pub fn parse(raw: &str) -> Result<Self, BrewError> {
        let trimmed = raw.trim();
        let Some((scheme, rest)) = trimmed.split_once("://") else {
            return Err(BrewError::invalid_input(format!(
                "storage location must include a scheme (`s3://`, `gs://`, `az://`, `file://`, or `mem://`): `{raw}`"
            )));
        };

        let scheme_lower = scheme.to_ascii_lowercase();
        if scheme_lower != "mem" && rest.is_empty() {
            return Err(BrewError::invalid_input(format!(
                "storage location `{raw}` must specify a non-empty path or bucket"
            )));
        }

        let canonical = format!("{scheme_lower}://{rest}");
        match scheme_lower.as_str() {
            "s3" => Ok(Self::S3(canonical)),
            "gs" => Ok(Self::Gcs(canonical)),
            "az" => Ok(Self::Azure(canonical)),
            "file" => Ok(Self::File(canonical)),
            "mem" => Ok(Self::Mem(canonical)),
            _ => Err(BrewError::invalid_input(format!(
                "unsupported storage location scheme `{scheme}` in `{raw}`"
            ))),
        }
    }

    #[inline]
    pub fn scheme(&self) -> &'static str {
        match self {
            Self::S3(_) => "s3",
            Self::Gcs(_) => "gs",
            Self::Azure(_) => "az",
            Self::File(_) => "file",
            Self::Mem(_) => "mem",
        }
    }

    #[inline]
    pub fn as_str(&self) -> &str {
        match self {
            Self::S3(s) | Self::Gcs(s) | Self::Azure(s) | Self::File(s) | Self::Mem(s) => s,
        }
    }

    #[inline]
    pub const fn is_object_store(&self) -> bool {
        matches!(self, Self::S3(_) | Self::Gcs(_) | Self::Azure(_))
    }

    #[inline]
    pub const fn is_local_file(&self) -> bool {
        matches!(self, Self::File(_))
    }

    #[inline]
    pub const fn is_in_memory(&self) -> bool {
        matches!(self, Self::Mem(_))
    }
}

impl fmt::Display for StorageLocation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for StorageLocation {
    type Err = BrewError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

/// Strongly-typed byte-size configuration value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct ByteSize(u64);

impl ByteSize {
    pub const ZERO: Self = Self(0);
    pub const KIB: u64 = 1024;
    pub const MIB: u64 = 1024 * Self::KIB;
    pub const GIB: u64 = 1024 * Self::MIB;
    pub const TIB: u64 = 1024 * Self::GIB;

    #[inline]
    pub const fn from_bytes(bytes: u64) -> Self {
        Self(bytes)
    }

    #[inline]
    pub const fn from_kib(kib: u64) -> Option<Self> {
        match kib.checked_mul(Self::KIB) {
            Some(v) => Some(Self(v)),
            None => None,
        }
    }

    #[inline]
    pub const fn from_mib(mib: u64) -> Option<Self> {
        match mib.checked_mul(Self::MIB) {
            Some(v) => Some(Self(v)),
            None => None,
        }
    }

    #[inline]
    pub const fn from_gib(gib: u64) -> Option<Self> {
        match gib.checked_mul(Self::GIB) {
            Some(v) => Some(Self(v)),
            None => None,
        }
    }

    #[inline]
    pub const fn as_u64(self) -> u64 {
        self.0
    }

    #[inline]
    pub fn as_usize(self) -> Result<usize, BrewError> {
        usize::try_from(self.0).map_err(|_| {
            BrewError::invalid_input(format!("ByteSize {} exceeds platform usize::MAX", self.0))
        })
    }
}

impl fmt::Display for ByteSize {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0 > 0 && self.0.is_multiple_of(Self::GIB) {
            write!(f, "{}GiB", self.0 / Self::GIB)
        } else if self.0 > 0 && self.0.is_multiple_of(Self::MIB) {
            write!(f, "{}MiB", self.0 / Self::MIB)
        } else if self.0 > 0 && self.0.is_multiple_of(Self::KIB) {
            write!(f, "{}KiB", self.0 / Self::KIB)
        } else {
            write!(f, "{}B", self.0)
        }
    }
}

impl FromStr for ByteSize {
    type Err = BrewError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let trimmed = s.trim();
        if trimmed.is_empty() {
            return Err(BrewError::invalid_input("empty ByteSize string"));
        }

        let split_idx = trimmed
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(trimmed.len());
        let (num_str, unit_str) = trimmed.split_at(split_idx);
        if num_str.is_empty() {
            return Err(BrewError::invalid_input(format!(
                "missing numeric value in ByteSize `{s}`"
            )));
        }

        let base: u64 = num_str
            .parse()
            .map_err(|e| BrewError::invalid_input(format!("invalid ByteSize `{s}`: {e}")))?;

        let mult: u64 = match unit_str.trim().to_ascii_lowercase().as_str() {
            "" | "b" => 1,
            "k" | "kb" | "kib" => Self::KIB,
            "m" | "mb" | "mib" => Self::MIB,
            "g" | "gb" | "gib" => Self::GIB,
            "t" | "tb" | "tib" => Self::TIB,
            other => {
                return Err(BrewError::invalid_input(format!(
                    "unknown ByteSize unit `{other}` in `{s}`"
                )));
            }
        };

        base.checked_mul(mult)
            .map(Self)
            .ok_or_else(|| BrewError::invalid_input(format!("ByteSize overflow in `{s}`")))
    }
}

/// Validated ratio strictly within `[0.0, 1.0]` (finite, non-NaN).
#[derive(Debug, Clone, Copy, PartialEq, PartialOrd)]
#[repr(transparent)]
pub struct Ratio(f64);

impl Ratio {
    pub fn new(value: f64) -> Result<Self, BrewError> {
        if !value.is_finite() || !(0.0..=1.0).contains(&value) {
            return Err(BrewError::invalid_input(format!(
                "ratio must be finite and within [0.0, 1.0], got {value}"
            )));
        }
        Ok(Self(value))
    }

    #[inline]
    pub const fn get(self) -> f64 {
        self.0
    }
}

/// Four-band memory watermark configuration (`0.50 <= soft < spill < hard <= 0.95`).
///
/// Guarantees at least 5%–8% `ReservedHeadroom` for `CriticalCommit` allocations
/// (`docs/zh/design/runtime.md` §4.4 and `docs/zh/design/server.md` §7.1).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MemoryWatermarks {
    soft: Ratio,
    spill: Ratio,
    hard: Ratio,
}

impl MemoryWatermarks {
    pub const MIN_SOFT_RATIO: f64 = 0.50;
    pub const MAX_HARD_RATIO: f64 = 0.95;

    pub fn new(soft: f64, spill: f64, hard: f64) -> Result<Self, BrewError> {
        let soft = Ratio::new(soft)?;
        let spill = Ratio::new(spill)?;
        let hard = Ratio::new(hard)?;

        if soft.get() < Self::MIN_SOFT_RATIO {
            return Err(BrewError::invalid_input(format!(
                "memory_soft_limit_ratio ({}) must be >= {}",
                soft.get(),
                Self::MIN_SOFT_RATIO
            )));
        }
        if hard.get() > Self::MAX_HARD_RATIO {
            return Err(BrewError::invalid_input(format!(
                "memory_hard_limit_ratio ({}) must be <= {} to protect ReservedHeadroom",
                hard.get(),
                Self::MAX_HARD_RATIO
            )));
        }
        if !(soft.get() < spill.get() && spill.get() < hard.get()) {
            return Err(BrewError::invalid_input(format!(
                "memory watermarks must satisfy soft ({}) < spill ({}) < hard ({})",
                soft.get(),
                spill.get(),
                hard.get()
            )));
        }

        Ok(Self { soft, spill, hard })
    }

    #[inline]
    pub const fn soft(&self) -> Ratio {
        self.soft
    }

    #[inline]
    pub const fn spill(&self) -> Ratio {
        self.spill
    }

    #[inline]
    pub const fn hard(&self) -> Ratio {
        self.hard
    }

    /// Fraction of `EngineBudget` reserved exclusively for `CriticalCommit` operations.
    #[inline]
    pub fn reserved_headroom_ratio(&self) -> f64 {
        1.0 - self.hard.get()
    }
}

impl Default for MemoryWatermarks {
    fn default() -> Self {
        Self {
            soft: Ratio(0.75),
            spill: Ratio(0.85),
            hard: Ratio(0.92),
        }
    }
}

/// Validates `vector_chunk_size` (must be a multiple of FastLanes 1024 in `1024..=65536`).
pub fn validate_vector_chunk_size(size: usize) -> Result<usize, BrewError> {
    if !(1024..=65536).contains(&size) || !size.is_multiple_of(1024) {
        return Err(BrewError::invalid_input(format!(
            "vector_chunk_size must be a multiple of 1024 in 1024..=65536, got {size}"
        )));
    }
    Ok(size)
}
