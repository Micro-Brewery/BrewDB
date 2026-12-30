//! External file format registry, structured [`FileSource`], and [`ExternalFileStats`]
//! owned by `brew-formats` (Layer 3).

use std::fmt;
use std::str::FromStr;

use brew_common::{BrewError, StorageLocation};
use brew_runtime::CachePolicy;

/// Supported external and interchange file formats.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FileFormat {
    Vortex,
    Parquet,
    Csv,
    Json,
    Ndjson,
    ArrowIpc,
}

impl FileFormat {
    /// Canonical lowercase format name.
    #[inline]
    pub const fn name(self) -> &'static str {
        match self {
            Self::Vortex => "vortex",
            Self::Parquet => "parquet",
            Self::Csv => "csv",
            Self::Json => "json",
            Self::Ndjson => "ndjson",
            Self::ArrowIpc => "arrow_ipc",
        }
    }

    /// Default file extension (without leading dot).
    #[inline]
    pub const fn default_extension(self) -> &'static str {
        match self {
            Self::Vortex => "vortex",
            Self::Parquet => "parquet",
            Self::Csv => "csv",
            Self::Json => "json",
            Self::Ndjson => "ndjson",
            Self::ArrowIpc => "arrow",
        }
    }

    /// Infers a [`FileFormat`] from a file extension (case-insensitive, with or without leading `.`).
    pub fn from_extension(ext: &str) -> Option<Self> {
        let trimmed = ext.trim().trim_start_matches('.').to_ascii_lowercase();
        match trimmed.as_str() {
            "vortex" => Some(Self::Vortex),
            "parquet" | "pq" => Some(Self::Parquet),
            "csv" => Some(Self::Csv),
            "json" => Some(Self::Json),
            "ndjson" | "jsonl" => Some(Self::Ndjson),
            "arrow" | "ipc" | "feather" => Some(Self::ArrowIpc),
            _ => None,
        }
    }
}

impl fmt::Display for FileFormat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl FromStr for FileFormat {
    type Err = BrewError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let normalized = s.trim().to_ascii_lowercase();
        match normalized.as_str() {
            "vortex" => Ok(Self::Vortex),
            "parquet" | "pq" => Ok(Self::Parquet),
            "csv" => Ok(Self::Csv),
            "json" => Ok(Self::Json),
            "ndjson" | "jsonl" => Ok(Self::Ndjson),
            "arrow_ipc" | "arrow" | "ipc" | "feather" => Ok(Self::ArrowIpc),
            _ => Err(BrewError::invalid_input(format!(
                "unsupported file format `{s}`"
            ))),
        }
    }
}

/// Structured descriptor for a readable or writable external data file source.
///
/// Uses validated [`StorageLocation`] (rather than raw `String`) and runtime
/// [`CachePolicy`] (eliminating L0 reverse naming).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FileSource {
    pub location: StorageLocation,
    pub format: FileFormat,
    pub cache_policy: CachePolicy,
    pub byte_size: Option<u64>,
    pub etag: Option<String>,
}

impl FileSource {
    pub fn new(location: StorageLocation, format: FileFormat, cache_policy: CachePolicy) -> Self {
        Self {
            location,
            format,
            cache_policy,
            byte_size: None,
            etag: None,
        }
    }

    /// Creates an external raw file source (strictly bypassing shared `BufferManager`).
    pub fn external_raw(location: StorageLocation, format: FileFormat) -> Self {
        Self::new(location, format, CachePolicy::BypassCache)
    }

    pub fn with_byte_size(mut self, byte_size: u64) -> Self {
        self.byte_size = Some(byte_size);
        self
    }

    pub fn with_etag(mut self, etag: impl Into<String>) -> Self {
        self.etag = Some(etag.into());
        self
    }

    /// Cache routing depends strictly on [`CachePolicy`], never on [`FileFormat`].
    #[inline]
    pub const fn uses_shared_buffer_cache(&self) -> bool {
        self.cache_policy.uses_shared_buffer_cache()
    }
}

/// Physical summary statistics for an external unmanaged file (no Cellar DV `exact` semantics).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct ExternalFileStats {
    /// Physical row count when declared by file metadata (e.g. Parquet/Arrow IPC); `None` for CSV/JSON.
    pub row_count: Option<u64>,
    /// Optional logical uncompressed byte size.
    pub uncompressed_bytes: Option<u64>,
    /// Physical on-disk byte size of the file.
    pub on_disk_bytes: u64,
}
