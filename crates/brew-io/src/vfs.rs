//! URI-oriented virtual filesystem contracts ready for local, simulated, and object-store I/O.
//!
//! Unlike [`crate::Filesystem`], which models POSIX paths and random-access files, this module
//! addresses resources by URI ([`Location`]), exposes single-round-trip metadata and glob listing
//! ([`FileMetadata`], [`FileEntry`]), distinguishes sequential object writers
//! ([`SequentialWriter`]) from random-access [`File`] handles, and routes requests across
//! registered backends via [`VirtualFileSystem`].

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};

use brew_common::{Cancel, Error, Result};

use crate::{File, Filesystem, OpenMode};

/// An object or file address that preserves URI schemes such as `s3://`, `http://`, or `file://`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Location(String);

impl Location {
    /// Constructs a location from a path or URI string.
    #[must_use]
    pub fn new(raw: impl Into<String>) -> Self {
        Self(raw.into())
    }

    /// Returns the raw URI or path string.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Returns the URI scheme before `://`, if present.
    #[must_use]
    pub fn scheme(&self) -> Option<&str> {
        let (scheme, _) = self.0.split_once("://")?;
        if scheme.is_empty()
            || !scheme.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
        {
            return None;
        }
        Some(scheme)
    }

    /// Interprets a bare path or `file://` URI as a local filesystem path.
    #[must_use]
    pub fn local_path(&self) -> Option<PathBuf> {
        match self.scheme() {
            None => Some(PathBuf::from(&self.0)),
            Some(scheme) if scheme.eq_ignore_ascii_case("file") => {
                self.0.split_once("://").map(|(_, rest)| PathBuf::from(rest))
            }
            Some(_) => None,
        }
    }
}

impl From<&str> for Location {
    fn from(value: &str) -> Self {
        Self::new(value)
    }
}

impl From<String> for Location {
    fn from(value: String) -> Self {
        Self::new(value)
    }
}

impl From<&Path> for Location {
    fn from(value: &Path) -> Self {
        Self::new(value.to_string_lossy().into_owned())
    }
}

impl From<PathBuf> for Location {
    fn from(value: PathBuf) -> Self {
        Self::new(value.to_string_lossy().into_owned())
    }
}

/// Capabilities reported by a filesystem backend so scanners and writers can tune I/O strategies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileCapabilities {
    /// True for high-latency remote backends such as S3, GCS, or HTTP.
    pub is_remote: bool,
    /// True if read-only memory mapping is supported.
    pub supports_mmap: bool,
    /// True if random-offset `write_at` and `truncate` are supported.
    pub supports_random_write: bool,
    /// True if atomic rename is supported.
    pub supports_atomic_rename: bool,
    /// Maximum gap in bytes worth coalescing between two nearby range reads.
    pub coalesce_gap: usize,
    /// Preferred minimum range read size in bytes.
    pub preferred_read_size: usize,
}

impl FileCapabilities {
    /// Defaults suitable for local POSIX filesystems.
    #[must_use]
    pub const fn local() -> Self {
        Self {
            is_remote: false,
            supports_mmap: true,
            supports_random_write: true,
            supports_atomic_rename: true,
            coalesce_gap: 64 * 1024,
            preferred_read_size: 256 * 1024,
        }
    }

    /// Defaults suitable for remote object stores such as S3 or HTTPFS.
    #[must_use]
    pub const fn object_store() -> Self {
        Self {
            is_remote: true,
            supports_mmap: false,
            supports_random_write: false,
            supports_atomic_rename: false,
            coalesce_gap: 1024 * 1024,
            preferred_read_size: 4 * 1024 * 1024,
        }
    }
}

/// Metadata associated with a file or object, avoiding extra round-trip `HEAD` requests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileMetadata {
    /// File or object size in bytes.
    pub size: u64,
    /// Whether the entry is a directory prefix.
    pub is_dir: bool,
    /// Entity tag or content version token for cache validation.
    pub etag: Option<String>,
    /// Last modification timestamp in Unix milliseconds, if known.
    pub last_modified_unix_ms: Option<i64>,
}

/// One entry returned by [`FileSystem::glob`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileEntry {
    /// Resolved location of the entry.
    pub location: Location,
    /// Entry metadata discovered during listing.
    pub metadata: FileMetadata,
}

/// Per-request context carrying cancellation and backend-specific credentials or tuning options.
#[derive(Debug, Clone, Default)]
pub struct IoContext {
    /// Cooperative cancellation handle checked before issuing or retrying I/O.
    pub cancel: Option<Cancel>,
    /// Backend properties (for example S3 region, endpoint, or resolved secret attributes).
    pub properties: BTreeMap<String, String>,
}

impl IoContext {
    /// Attaches a cancellation token to this I/O context.
    #[must_use]
    pub fn with_cancel(mut self, cancel: Cancel) -> Self {
        self.cancel = Some(cancel);
        self
    }

    /// Inserts a named backend property.
    #[must_use]
    pub fn with_property(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.properties.insert(key.into(), value.into());
        self
    }
}

/// Options for opening a [`File`] or [`SequentialWriter`].
#[derive(Debug, Clone)]
pub struct OpenOptions {
    /// Requested open mode.
    pub mode: OpenMode,
    /// Per-request cancellation and credential context.
    pub context: IoContext,
}

impl OpenOptions {
    /// Creates open options for the given [`OpenMode`] with a default context.
    #[must_use]
    pub fn new(mode: OpenMode) -> Self {
        Self { mode, context: IoContext::default() }
    }

    /// Replaces the I/O context.
    #[must_use]
    pub fn with_context(mut self, context: IoContext) -> Self {
        self.context = context;
        self
    }
}

/// A sequential streaming writer suitable for both local files and object-store multipart uploads.
pub trait SequentialWriter: Debug + Send {
    /// Appends bytes to the stream.
    ///
    /// # Errors
    /// Returns an I/O error if writing or uploading a part fails.
    fn write(&mut self, data: &[u8]) -> Result<()>;

    /// Finalizes and commits the written object or file durably.
    ///
    /// # Errors
    /// Returns an I/O error if syncing or completing the upload fails.
    fn finish(self: Box<Self>) -> Result<()>;

    /// Aborts an uncommitted stream, cleaning up temporary files or multipart uploads.
    ///
    /// # Errors
    /// Returns an I/O error if cleanup fails.
    fn abort(self: Box<Self>) -> Result<()>;
}

/// A pluggable filesystem or object-store backend registered in a [`VirtualFileSystem`].
pub trait FileSystem: Debug + Send + Sync {
    /// Human-readable backend name (for example `"local"`, `"sim"`, `"s3"`).
    fn name(&self) -> &'static str;

    /// Returns `true` if this backend handles the given [`Location`].
    fn can_handle(&self, location: &Location) -> bool;

    /// Static I/O capabilities of this backend.
    fn capabilities(&self) -> FileCapabilities;

    /// Opens a random-access or range-readable file handle.
    ///
    /// # Errors
    /// Returns an error if the location cannot be opened in the requested mode.
    fn open(&self, location: &Location, options: &OpenOptions) -> Result<Box<dyn File>>;

    /// Opens a sequential streaming writer for creating or replacing an object or file.
    ///
    /// # Errors
    /// Returns an error if the backend cannot write to this location.
    fn open_writer(
        &self,
        location: &Location,
        context: &IoContext,
    ) -> Result<Box<dyn SequentialWriter>>;

    /// Returns metadata for a single location.
    ///
    /// # Errors
    /// Returns an error if the location does not exist or cannot be inspected.
    fn stat(&self, location: &Location, context: &IoContext) -> Result<FileMetadata>;

    /// Expands a literal path or glob pattern and returns matching entries with metadata.
    ///
    /// # Errors
    /// Returns an error if listing fails.
    fn glob(&self, pattern: &Location, context: &IoContext) -> Result<Vec<FileEntry>>;

    /// Returns `true` if the location exists.
    fn exists(&self, location: &Location, context: &IoContext) -> bool {
        self.stat(location, context).is_ok()
    }

    /// Removes a file or object.
    ///
    /// # Errors
    /// Returns an error if deletion fails.
    fn remove(&self, location: &Location, context: &IoContext) -> Result<()>;

    /// Atomically renames a file when supported by the backend.
    ///
    /// # Errors
    /// Returns an error if rename is unsupported or fails.
    fn rename(&self, from: &Location, to: &Location, context: &IoContext) -> Result<()>;

    /// Creates a directory and missing parents when applicable.
    ///
    /// # Errors
    /// Returns an error if directory creation fails.
    fn create_dir_all(&self, location: &Location, context: &IoContext) -> Result<()>;

    /// Syncs a directory entry when supported by the backend.
    ///
    /// # Errors
    /// Returns an error if syncing fails.
    fn sync_dir(&self, location: &Location, context: &IoContext) -> Result<()>;
}

/// Scheme-routing virtual filesystem registry (aligned with DuckDB's `VirtualFileSystem`).
#[derive(Debug, Default)]
pub struct VirtualFileSystem {
    backends: RwLock<Vec<Arc<dyn FileSystem>>>,
}

impl VirtualFileSystem {
    /// Creates an empty virtual filesystem with no registered backends.
    #[must_use]
    pub fn empty() -> Self {
        Self::default()
    }

    /// Creates a virtual filesystem backed by a default local filesystem adapter.
    #[must_use]
    pub fn with_local(fs: Arc<dyn Filesystem>) -> Self {
        let vfs = Self::empty();
        vfs.register(Arc::new(LocalFileSystem::new(fs)));
        vfs
    }

    /// Registers a backend. Most recently registered backends take precedence on matching locations.
    ///
    /// # Panics
    /// Panics if the internal registry lock is poisoned.
    pub fn register(&self, backend: Arc<dyn FileSystem>) {
        let mut guard = self.backends.write().expect("vfs lock poisoned");
        guard.push(backend);
    }

    /// Resolves the backend responsible for `location`.
    ///
    /// # Errors
    /// Returns an unsupported error if no registered backend handles `location`.
    ///
    /// # Panics
    /// Panics if the internal registry lock is poisoned.
    pub fn resolve(&self, location: &Location) -> Result<Arc<dyn FileSystem>> {
        let guard = self.backends.read().expect("vfs lock poisoned");
        guard.iter().rev().find(|fs| fs.can_handle(location)).cloned().ok_or_else(|| {
            Error::io(format!("no filesystem registered for location `{}`", location.as_str()))
        })
    }

    /// Opens a file through the matching backend.
    ///
    /// # Errors
    /// Returns an error if resolution or open fails.
    pub fn open(&self, location: &Location, options: &OpenOptions) -> Result<Box<dyn File>> {
        self.resolve(location)?.open(location, options)
    }

    /// Opens a sequential writer through the matching backend.
    ///
    /// # Errors
    /// Returns an error if resolution or writer creation fails.
    pub fn open_writer(
        &self,
        location: &Location,
        context: &IoContext,
    ) -> Result<Box<dyn SequentialWriter>> {
        self.resolve(location)?.open_writer(location, context)
    }

    /// Queries metadata through the matching backend.
    ///
    /// # Errors
    /// Returns an error if resolution or stat fails.
    pub fn stat(&self, location: &Location, context: &IoContext) -> Result<FileMetadata> {
        self.resolve(location)?.stat(location, context)
    }

    /// Expands a glob pattern through the matching backend.
    ///
    /// # Errors
    /// Returns an error if resolution or glob listing fails.
    pub fn glob(&self, pattern: &Location, context: &IoContext) -> Result<Vec<FileEntry>> {
        self.resolve(pattern)?.glob(pattern, context)
    }
}

/// Adapter exposing any legacy [`Filesystem`] (`RealFilesystem` or `SimFilesystem`) as a VFS backend.
#[derive(Debug, Clone)]
pub struct LocalFileSystem {
    inner: Arc<dyn Filesystem>,
}

impl LocalFileSystem {
    /// Wraps an existing [`Filesystem`].
    #[must_use]
    pub fn new(inner: Arc<dyn Filesystem>) -> Self {
        Self { inner }
    }

    fn require_local_path(location: &Location) -> Result<PathBuf> {
        location.local_path().ok_or_else(|| {
            Error::io(format!("local filesystem cannot handle URI `{}`", location.as_str()))
        })
    }
}

#[derive(Debug)]
struct LocalSequentialWriter {
    file: Box<dyn File>,
    offset: u64,
}

impl SequentialWriter for LocalSequentialWriter {
    fn write(&mut self, data: &[u8]) -> Result<()> {
        self.file.write_at(self.offset, data)?;
        self.offset = self.offset.saturating_add(data.len() as u64);
        Ok(())
    }

    fn finish(self: Box<Self>) -> Result<()> {
        self.file.sync()
    }

    fn abort(self: Box<Self>) -> Result<()> {
        Ok(())
    }
}

impl FileSystem for LocalFileSystem {
    fn name(&self) -> &'static str {
        "local"
    }

    fn can_handle(&self, location: &Location) -> bool {
        location.local_path().is_some()
    }

    fn capabilities(&self) -> FileCapabilities {
        FileCapabilities::local()
    }

    fn open(&self, location: &Location, options: &OpenOptions) -> Result<Box<dyn File>> {
        let path = Self::require_local_path(location)?;
        self.inner.open(&path, options.mode)
    }

    fn open_writer(
        &self,
        location: &Location,
        _context: &IoContext,
    ) -> Result<Box<dyn SequentialWriter>> {
        let path = Self::require_local_path(location)?;
        let file = self.inner.open(&path, OpenMode::Create)?;
        file.truncate(0)?;
        Ok(Box::new(LocalSequentialWriter { file, offset: 0 }))
    }

    fn stat(&self, location: &Location, _context: &IoContext) -> Result<FileMetadata> {
        let path = Self::require_local_path(location)?;
        if !self.inner.exists(&path) {
            return Err(Error::io(format!("path does not exist: {}", location.as_str())));
        }
        let is_dir = self.inner.is_dir(&path);
        let size = if is_dir {
            0
        } else {
            let file = self.inner.open(&path, OpenMode::Read)?;
            file.len()?
        };
        Ok(FileMetadata { size, is_dir, etag: None, last_modified_unix_ms: None })
    }

    fn glob(&self, pattern: &Location, context: &IoContext) -> Result<Vec<FileEntry>> {
        let path = Self::require_local_path(pattern)?;
        let pattern_str = path.to_string_lossy();
        let expanded = crate::glob::expand(self.inner.as_ref(), &pattern_str)?;
        let mut entries = Vec::with_capacity(expanded.len());
        for item in expanded {
            let loc = Location::from(item);
            let metadata = self.stat(&loc, context)?;
            entries.push(FileEntry { location: loc, metadata });
        }
        Ok(entries)
    }

    fn exists(&self, location: &Location, _context: &IoContext) -> bool {
        location.local_path().is_some_and(|p| self.inner.exists(&p))
    }

    fn remove(&self, location: &Location, _context: &IoContext) -> Result<()> {
        let path = Self::require_local_path(location)?;
        self.inner.remove(&path)
    }

    fn rename(&self, from: &Location, to: &Location, _context: &IoContext) -> Result<()> {
        let from_path = Self::require_local_path(from)?;
        let to_path = Self::require_local_path(to)?;
        self.inner.rename(&from_path, &to_path)
    }

    fn create_dir_all(&self, location: &Location, _context: &IoContext) -> Result<()> {
        let path = Self::require_local_path(location)?;
        self.inner.create_dir_all(&path)
    }

    fn sync_dir(&self, location: &Location, _context: &IoContext) -> Result<()> {
        let path = Self::require_local_path(location)?;
        self.inner.sync_dir(&path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SimFilesystem;

    #[test]
    fn location_preserves_s3_uri_scheme() {
        let loc = Location::new("s3://my-bucket/prefix//file.parquet");
        assert_eq!(loc.scheme(), Some("s3"));
        assert_eq!(loc.as_str(), "s3://my-bucket/prefix//file.parquet");
        assert!(loc.local_path().is_none());
    }

    #[test]
    fn vfs_routes_local_and_rejects_unregistered_s3() {
        let sim = Arc::new(SimFilesystem::new());
        let vfs = VirtualFileSystem::with_local(sim);
        let ctx = IoContext::default();

        let local = Location::new("/data/test.bin");
        let mut writer = vfs.open_writer(&local, &ctx).expect("open local writer");
        writer.write(b"hello brew").expect("write");
        writer.finish().expect("finish");

        let meta = vfs.stat(&local, &ctx).expect("stat");
        assert_eq!(meta.size, 10);
        assert!(!meta.is_dir);

        let s3 = Location::new("s3://bucket/test.parquet");
        assert!(vfs.resolve(&s3).is_err());
    }
}
