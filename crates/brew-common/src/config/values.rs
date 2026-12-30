//! General, domain-agnostic leaf value primitives for configuration.
//!
//! - [`StorageLocation`]: structured, validated, and canonicalized storage URI.
//! - [`ByteSize`]: explicit SI (`KB`/`MB`/`GB`/`TB`) vs IEC (`KiB`/`MiB`/`GiB`/`TiB`) byte sizes.
//! - [`Ratio`]: finite `[0.0, 1.0]` ratio with `-0.0` normalized to `+0.0`, `Eq`, `Ord`, and `Hash`.

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::str::FromStr;

use crate::error::BrewError;

/// Structured, normalized object-native storage location URI.
///
/// Guarantees:
/// - Rejects control characters, empty buckets/containers, and whitespace in authority components.
/// - Strips redundant trailing slashes so `"s3://bucket/prefix"` and `"s3://bucket/prefix/"`
///   produce identical `Eq`, `Hash`, and `Display` representations.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum StorageLocation {
    S3 { bucket: String, prefix: String },
    Gcs { bucket: String, prefix: String },
    Azure { container: String, prefix: String },
    File { path: String },
    Mem { namespace: String },
}

impl StorageLocation {
    /// Parses, validates, and canonicalizes a storage location URI
    /// (`s3://`, `gs://`, `az://`, `file://`, or `mem://`).
    pub fn parse(raw: &str) -> Result<Self, BrewError> {
        if raw.chars().any(char::is_control) {
            return Err(BrewError::invalid_input(format!(
                "storage location must not contain control characters: `{raw}`"
            )));
        }
        let trimmed = raw.trim();
        let Some((scheme, rest)) = trimmed.split_once("://") else {
            return Err(BrewError::invalid_input(format!(
                "storage location must include a scheme (`s3://`, `gs://`, `az://`, `file://`, or `mem://`): `{raw}`"
            )));
        };

        let scheme_lower = scheme.to_ascii_lowercase();
        match scheme_lower.as_str() {
            "s3" | "gs" | "az" => {
                let (bucket, prefix) = parse_bucket_and_prefix(rest, &scheme_lower, raw)?;
                match scheme_lower.as_str() {
                    "s3" => Ok(Self::S3 { bucket, prefix }),
                    "gs" => Ok(Self::Gcs { bucket, prefix }),
                    "az" => Ok(Self::Azure {
                        container: bucket,
                        prefix,
                    }),
                    _ => unreachable!(),
                }
            }
            "file" => {
                if rest.trim().is_empty() {
                    return Err(BrewError::invalid_input(format!(
                        "file:// storage location must specify a non-empty path: `{raw}`"
                    )));
                }
                let path = normalize_file_path(rest);
                Ok(Self::File { path })
            }
            "mem" => {
                if rest.chars().any(char::is_whitespace) {
                    return Err(BrewError::invalid_input(format!(
                        "mem:// namespace must not contain whitespace: `{raw}`"
                    )));
                }
                let namespace = normalize_prefix(rest);
                Ok(Self::Mem { namespace })
            }
            _ => Err(BrewError::invalid_input(format!(
                "unsupported storage location scheme `{scheme}` in `{raw}`"
            ))),
        }
    }

    #[inline]
    pub const fn scheme(&self) -> &'static str {
        match self {
            Self::S3 { .. } => "s3",
            Self::Gcs { .. } => "gs",
            Self::Azure { .. } => "az",
            Self::File { .. } => "file",
            Self::Mem { .. } => "mem",
        }
    }

    /// Returns the bucket or container name for object-store locations (`S3`, `Gcs`, `Azure`).
    #[inline]
    pub fn bucket(&self) -> Option<&str> {
        match self {
            Self::S3 { bucket, .. } | Self::Gcs { bucket, .. } => Some(bucket),
            Self::Azure { container, .. } => Some(container),
            Self::File { .. } | Self::Mem { .. } => None,
        }
    }

    /// Returns the normalized prefix (without leading or trailing `/`) for object-store locations.
    #[inline]
    pub fn prefix(&self) -> Option<&str> {
        match self {
            Self::S3 { prefix, .. } | Self::Gcs { prefix, .. } | Self::Azure { prefix, .. } => {
                Some(prefix)
            }
            Self::File { .. } | Self::Mem { .. } => None,
        }
    }

    /// Returns the normalized local path for `file://` locations.
    #[inline]
    pub fn path(&self) -> Option<&str> {
        match self {
            Self::File { path } => Some(path),
            _ => None,
        }
    }

    /// Returns the normalized namespace for `mem://` locations.
    #[inline]
    pub fn namespace(&self) -> Option<&str> {
        match self {
            Self::Mem { namespace } => Some(namespace),
            _ => None,
        }
    }

    #[inline]
    pub const fn is_object_store(&self) -> bool {
        matches!(
            self,
            Self::S3 { .. } | Self::Gcs { .. } | Self::Azure { .. }
        )
    }

    #[inline]
    pub const fn is_local_file(&self) -> bool {
        matches!(self, Self::File { .. })
    }

    #[inline]
    pub const fn is_in_memory(&self) -> bool {
        matches!(self, Self::Mem { .. })
    }

    /// Appends a relative subpath cleanly, preserving canonical slash normalization.
    pub fn join_relative(&self, rel: &str) -> Result<Self, BrewError> {
        if rel.chars().any(char::is_control) {
            return Err(BrewError::invalid_input(format!(
                "relative path must not contain control characters: `{rel}`"
            )));
        }
        let cleaned = normalize_prefix(rel);
        if cleaned.is_empty() {
            return Ok(self.clone());
        }
        let join = |base: &str| {
            if base.is_empty() {
                cleaned.clone()
            } else if base == "/" {
                format!("/{cleaned}")
            } else {
                format!("{base}/{cleaned}")
            }
        };
        Ok(match self {
            Self::S3 { bucket, prefix } => Self::S3 {
                bucket: bucket.clone(),
                prefix: join(prefix),
            },
            Self::Gcs { bucket, prefix } => Self::Gcs {
                bucket: bucket.clone(),
                prefix: join(prefix),
            },
            Self::Azure { container, prefix } => Self::Azure {
                container: container.clone(),
                prefix: join(prefix),
            },
            Self::File { path } => Self::File { path: join(path) },
            Self::Mem { namespace } => Self::Mem {
                namespace: join(namespace),
            },
        })
    }
}

fn parse_bucket_and_prefix(
    rest: &str,
    scheme: &str,
    raw: &str,
) -> Result<(String, String), BrewError> {
    if rest.is_empty() || rest.starts_with('/') {
        return Err(BrewError::invalid_input(format!(
            "{scheme}:// storage location must specify a non-empty bucket/container: `{raw}`"
        )));
    }
    let (bucket, prefix_raw) = match rest.split_once('/') {
        Some((b, p)) => (b, p),
        None => (rest, ""),
    };
    if bucket.is_empty()
        || bucket.chars().any(char::is_whitespace)
        || bucket.contains('\\')
        || bucket.contains('?')
        || bucket.contains('#')
    {
        return Err(BrewError::invalid_input(format!(
            "invalid {scheme}:// bucket/container `{bucket}` in `{raw}`"
        )));
    }
    if prefix_raw.chars().any(char::is_whitespace) {
        return Err(BrewError::invalid_input(format!(
            "{scheme}:// prefix must not contain whitespace: `{raw}`"
        )));
    }
    Ok((bucket.to_owned(), normalize_prefix(prefix_raw)))
}

fn normalize_prefix(raw: &str) -> String {
    raw.split('/')
        .filter(|seg| !seg.is_empty())
        .collect::<Vec<_>>()
        .join("/")
}

fn normalize_file_path(raw: &str) -> String {
    let mut path = raw.to_owned();
    while path.len() > 1 && path.ends_with('/') {
        path.pop();
    }
    path
}

impl fmt::Display for StorageLocation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::S3 { bucket, prefix } => {
                if prefix.is_empty() {
                    write!(f, "s3://{bucket}")
                } else {
                    write!(f, "s3://{bucket}/{prefix}")
                }
            }
            Self::Gcs { bucket, prefix } => {
                if prefix.is_empty() {
                    write!(f, "gs://{bucket}")
                } else {
                    write!(f, "gs://{bucket}/{prefix}")
                }
            }
            Self::Azure { container, prefix } => {
                if prefix.is_empty() {
                    write!(f, "az://{container}")
                } else {
                    write!(f, "az://{container}/{prefix}")
                }
            }
            Self::File { path } => write!(f, "file://{path}"),
            Self::Mem { namespace } => write!(f, "mem://{namespace}"),
        }
    }
}

impl FromStr for StorageLocation {
    type Err = BrewError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

/// Strongly-typed byte-size configuration value with explicit SI vs IEC unit semantics.
///
/// Parsing rules (`FromStr`, case-insensitive):
/// - Raw bytes: `""`, `B` (× 1)
/// - IEC binary units: `K`/`KiB` (× 1024), `M`/`MiB` (× 1024²), `G`/`GiB` (× 1024³), `T`/`TiB` (× 1024⁴)
/// - SI decimal units: `KB` (× 1000), `MB` (× 1000²), `GB` (× 1000³), `TB` (× 1000⁴)
///
/// Formatting (`Display`) emits the largest exact IEC unit (`TiB`, `GiB`, `MiB`, `KiB`, or `B`),
/// guaranteeing idempotent `Display -> FromStr -> Display` round-trips.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct ByteSize(u64);

impl ByteSize {
    pub const ZERO: Self = Self(0);

    // SI decimal units (base 1000)
    pub const KB: u64 = 1_000;
    pub const MB: u64 = 1_000 * Self::KB;
    pub const GB: u64 = 1_000 * Self::MB;
    pub const TB: u64 = 1_000 * Self::GB;

    // IEC binary units (base 1024)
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
    pub const fn from_tib(tib: u64) -> Option<Self> {
        match tib.checked_mul(Self::TIB) {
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
        if self.0 > 0 && self.0.is_multiple_of(Self::TIB) {
            write!(f, "{}TiB", self.0 / Self::TIB)
        } else if self.0 > 0 && self.0.is_multiple_of(Self::GIB) {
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
            "k" | "kib" => Self::KIB,
            "kb" => Self::KB,
            "m" | "mib" => Self::MIB,
            "mb" => Self::MB,
            "g" | "gib" => Self::GIB,
            "gb" => Self::GB,
            "t" | "tib" => Self::TIB,
            "tb" => Self::TB,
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

/// Validated finite ratio strictly within `[0.0, 1.0]`.
///
/// Negative zero (`-0.0`) is canonicalized to `+0.0`, guaranteeing consistent
/// `Eq`, `Ord`, `Hash`, and `Display` semantics.
#[derive(Debug, Clone, Copy)]
#[repr(transparent)]
pub struct Ratio(f64);

impl Ratio {
    pub const ZERO: Self = Self(0.0);
    pub const ONE: Self = Self(1.0);

    pub fn new(value: f64) -> Result<Self, BrewError> {
        if !value.is_finite() || !(0.0..=1.0).contains(&value) {
            return Err(BrewError::invalid_input(format!(
                "ratio must be finite and within [0.0, 1.0], got {value}"
            )));
        }
        // Canonicalize -0.0 -> +0.0 so Eq/Ord/Hash/Display agree on bit representation.
        let normalized = if value == 0.0 { 0.0 } else { value };
        Ok(Self(normalized))
    }

    #[inline]
    pub const fn get(self) -> f64 {
        self.0
    }
}

impl Default for Ratio {
    fn default() -> Self {
        Self::ZERO
    }
}

impl PartialEq for Ratio {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.0.to_bits() == other.0.to_bits()
    }
}

impl Eq for Ratio {}

impl PartialOrd for Ratio {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Ratio {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.total_cmp(&other.0)
    }
}

impl Hash for Ratio {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.to_bits().hash(state);
    }
}

impl fmt::Display for Ratio {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl FromStr for Ratio {
    type Err = BrewError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let trimmed = s.trim();
        let val: f64 = trimmed
            .parse()
            .map_err(|e| BrewError::invalid_input(format!("invalid Ratio `{s}`: {e}")))?;
        Self::new(val)
    }
}
