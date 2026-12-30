//! Unified file format, storage ownership, file source, and basic statistics metadata.
//!
//! Aligned with `docs/zh/design/workspace.md` §3.2 #5 & §4.4:
//! - Vortex, Parquet, CSV, JSON/NDJSON, and Arrow IPC share a unified
//!   [`FileFormat`] / [`FileSource`] abstraction.
//! - Whether reads pass through the shared `BufferManager` block cache depends
//!   strictly on [`StorageOwnership`] (`CellarManaged` => cached, `ExternalRaw`
//!   => bypassed), **never** on the file format variant.

use std::fmt;

/// Supported columnar and row-oriented file formats.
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
        let trimmed = ext.trim_start_matches('.').to_ascii_lowercase();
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

/// Ownership classification governing shared block-cache routing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StorageOwnership {
    /// Immutable Cellar-managed table data, DV, PK LSM-SST, or metadata blob:
    /// reads route through the shared S3-FIFO `BufferManager`.
    CellarManaged,
    /// Unmanaged external raw file (including external raw `.vortex`, Parquet, CSV, JSON, Arrow IPC):
    /// reads strictly bypass the shared `BufferManager` and run under `QueryBudget`.
    ExternalRaw,
}

impl StorageOwnership {
    /// Returns `true` iff reads for files with this ownership should route through
    /// the shared `BufferManager` block cache.
    #[inline]
    pub const fn uses_shared_buffer_cache(self) -> bool {
        match self {
            Self::CellarManaged => true,
            Self::ExternalRaw => false,
        }
    }
}

/// Descriptor for a readable or writable data file source.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FileSource {
    pub location: String,
    pub format: FileFormat,
    pub ownership: StorageOwnership,
    pub byte_size: Option<u64>,
    pub etag: Option<String>,
}

impl FileSource {
    pub fn new(
        location: impl Into<String>,
        format: FileFormat,
        ownership: StorageOwnership,
    ) -> Self {
        Self {
            location: location.into(),
            format,
            ownership,
            byte_size: None,
            etag: None,
        }
    }

    pub fn cellar_managed(location: impl Into<String>, format: FileFormat) -> Self {
        Self::new(location, format, StorageOwnership::CellarManaged)
    }

    pub fn external_raw(location: impl Into<String>, format: FileFormat) -> Self {
        Self::new(location, format, StorageOwnership::ExternalRaw)
    }

    pub fn with_byte_size(mut self, byte_size: u64) -> Self {
        self.byte_size = Some(byte_size);
        self
    }

    pub fn with_etag(mut self, etag: impl Into<String>) -> Self {
        self.etag = Some(etag.into());
        self
    }

    /// Cache routing depends strictly on [`StorageOwnership`], never on [`FileFormat`].
    #[inline]
    pub const fn uses_shared_buffer_cache(&self) -> bool {
        self.ownership.uses_shared_buffer_cache()
    }
}

/// File-level summary statistics shared between storage and query planning.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct FileBasicStats {
    pub row_count: u64,
    pub uncompressed_bytes: Option<u64>,
    pub compressed_bytes: u64,
    /// `true` iff `row_count` reflects exact live rows (no unapplied deletes or approximations).
    pub exact: bool,
}
