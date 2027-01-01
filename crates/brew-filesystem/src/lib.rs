//! Unified filesystem access, physical file identity binding, and `O_DIRECT` probing.
//!
//! Aligned with `docs/zh/design/workspace.md` §4.1 and `docs/zh/design/runtime.md` §6.1, §6.3, §8 (#7).
//!
//! Design invariants:
//! - [`FileId`] is a strongly-typed RFC 9562 UUIDv7 local physical file identifier.
//! - [`LocalFileSystem::open`] validates backend [`FsCapabilities`] **before** performing any
//!   `create`, `truncate`, or `write` side effect.
//! - [`FileHandle`] binds its [`FileIdentity`] (`FileId`, `file_version`) and
//!   underlying OS descriptor at open time, isolating in-flight I/O from path replacements.
//! - On Linux, `O_DIRECT` is probed at open time (and monitored at I/O time); unsupported
//!   filesystems such as `tmpfs` (`/dev/shm`) or `OverlayFS` (`EINVAL`) automatically degrade
//!   to Buffered I/O with recorded metrics and structured fallback diagnostics, plus
//!   `posix_fadvise(POSIX_FADV_DONTNEED)` support to curb OS Page Cache growth.

use brew_common::BrewError;
use std::{
    fmt,
    io::{Error, ErrorKind},
    ops::Range,
    sync::Arc,
    time::SystemTime,
};

pub const MIN_IO_ALIGN_BYTES: usize = 4096;
pub const MAX_IO_ALIGN_BYTES: usize = 65536;

/// Local filesystem defaults supplied by the host at startup.
#[derive(Debug, Clone, Copy)]
pub struct FileSystemConfig {
    pub direct_enabled: bool,
    pub align_bytes: usize,
}
impl FileSystemConfig {
    pub const DEFAULT_DIRECT: bool = cfg!(target_os = "linux");
    pub const DEFAULT_ALIGN: usize = 4096;
}
impl Default for FileSystemConfig {
    fn default() -> Self {
        Self {
            direct_enabled: Self::DEFAULT_DIRECT,
            align_bytes: Self::DEFAULT_ALIGN,
        }
    }
}
brew_common::define_uuid_v7_id!(
    /// Globally unique immutable physical file identifier (RFC 9562 UUIDv7).
    FileId,
    ordered = true
);

/// Physical file identity bound to a [`FileHandle`] at open time (`runtime.md` §6.1).
///
/// Callers may share a non-nil identity only for identical immutable bytes with the
/// same block layout. Allocate a fresh FileId for independent copies, including
/// writable clones and restores. On replacement, change the ID or advance the
/// version without ever reusing an old pair. Paths alone do not establish identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FileIdentity {
    /// Immutable physical file identifier.
    pub file_id: FileId,
    /// Monotonic physical version tag guarding against same-path replacement.
    pub file_version: u64,
}

impl FileIdentity {
    /// Creates a new [`FileIdentity`].
    #[inline]
    pub const fn new(file_id: FileId, file_version: u64) -> Self {
        Self {
            file_id,
            file_version,
        }
    }
}

/// Bitmask of filesystem backend capabilities verified before open side effects (`runtime.md` §6.1).
#[derive(Clone, Copy, PartialEq, Eq, Hash, Default)]
#[repr(transparent)]
pub struct FsCapabilities(u32);

impl FsCapabilities {
    /// Empty capability set.
    pub const NONE: Self = Self(0);
    /// Backend supports reading file contents.
    pub const READ: Self = Self(1 << 0);
    /// Backend supports creating, writing, and truncating files.
    pub const WRITE: Self = Self(1 << 1);
    /// Backend supports durable `fdatasync`/`fsync` barriers.
    pub const DURABLE_SYNC: Self = Self(1 << 2);
    /// Backend supports operating system `O_DIRECT` unbuffered I/O.
    pub const DIRECT_IO: Self = Self(1 << 3);
    /// Backend supports `posix_fadvise(POSIX_FADV_DONTNEED)` cache eviction hints.
    pub const FADVISE: Self = Self(1 << 4);

    /// Atomic create-if-absent.
    pub const CREATE_IF_ABSENT: Self = Self(1 << 5);
    /// Conditional replacement of a single version.
    pub const CAS: Self = Self(1 << 6);
    /// Conditional GET with an opaque version.
    pub const CONDITIONAL_GET: Self = Self(1 << 7);
    /// These operations require a blocking I/O worker.
    pub const BLOCKING: Self = Self(1 << 8);
    pub const CONDITIONAL: Self = Self::CREATE_IF_ABSENT
        .union(Self::CAS)
        .union(Self::CONDITIONAL_GET);
    /// Exact key-based range reads, distinct from local descriptor reads.
    pub const RANGE_READ: Self = Self(1 << 9);
    /// Atomic rename on the same local filesystem.
    pub const ATOMIC_RENAME: Self = Self(1 << 10);
    /// Advisory process lock on one exact directory prefix.
    pub const PREFIX_LOCK: Self = Self(1 << 11);
    /// Full local filesystem capability set for the current target platform.
    pub const LOCAL_DEFAULT: Self = {
        let base = Self::READ
            .union(Self::WRITE)
            .union(Self::DURABLE_SYNC)
            .union(Self::ATOMIC_RENAME);
        if cfg!(target_os = "linux") {
            base.union(Self::DIRECT_IO).union(Self::FADVISE)
        } else {
            base
        }
    };

    /// Returns the union of `self` and `other`.
    #[inline]
    pub const fn union(self, other: Self) -> Self {
        Self(self.0 | other.0)
    }

    /// Returns `self` with all bits from `other` cleared.
    #[inline]
    pub const fn without(self, other: Self) -> Self {
        Self(self.0 & !other.0)
    }

    /// Returns `true` if `self` contains all capability bits in `required`.
    #[inline]
    pub const fn contains(self, required: Self) -> bool {
        (self.0 & required.0) == required.0
    }

    /// Returns the missing capability bits required by `required` that `self` lacks.
    #[inline]
    pub const fn missing(self, required: Self) -> Self {
        Self(required.0 & !self.0)
    }

    /// Returns `true` if no capability bits are set.
    #[inline]
    pub const fn is_empty(self) -> bool {
        self.0 == 0
    }
}

impl fmt::Debug for FsCapabilities {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FsCapabilities({self})")
    }
}

impl fmt::Display for FsCapabilities {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut parts = Vec::new();
        if self.contains(Self::READ) {
            parts.push("READ");
        }
        if self.contains(Self::WRITE) {
            parts.push("WRITE");
        }
        if self.contains(Self::DURABLE_SYNC) {
            parts.push("DURABLE_SYNC");
        }
        if self.contains(Self::DIRECT_IO) {
            parts.push("DIRECT_IO");
        }
        if self.contains(Self::FADVISE) {
            parts.push("FADVISE");
        }
        for (bit, name) in [
            (Self::CREATE_IF_ABSENT, "CREATE_IF_ABSENT"),
            (Self::CAS, "CAS"),
            (Self::CONDITIONAL_GET, "CONDITIONAL_GET"),
            (Self::BLOCKING, "BLOCKING"),
            (Self::RANGE_READ, "RANGE_READ"),
            (Self::ATOMIC_RENAME, "ATOMIC_RENAME"),
            (Self::PREFIX_LOCK, "PREFIX_LOCK"),
        ] {
            if self.contains(bit) {
                parts.push(name);
            }
        }
        if parts.is_empty() {
            f.write_str("NONE")
        } else {
            f.write_str(&parts.join("|"))
        }
    }
}

/// Options controlling [`LocalFileSystem::open`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileOpenOptions {
    immutable: bool,
    durable: bool,
    streaming: bool,
    /// Stable physical file identity bound to the resulting [`FileHandle`].
    pub identity: FileIdentity,
    /// Open with read permission.
    pub read: bool,
    /// Open with write permission.
    pub write: bool,
    /// Create file if it does not exist.
    pub create: bool,
    /// Create file atomically, failing if it already exists.
    pub create_new: bool,
    /// Truncate existing file to 0 bytes upon open.
    pub truncate: bool,
    /// Override `O_DIRECT` preference (`None` inherits [`LocalFileSystem`] default).
    pub direct_io: Option<bool>,
}

impl FileOpenOptions {
    /// Options for opening an immutable rereadable block file (read-only).
    pub const fn immutable_read(identity: FileIdentity) -> Self {
        Self {
            immutable: true,
            durable: false,
            streaming: false,
            identity,
            read: true,
            write: false,
            create: false,
            create_new: false,
            truncate: false,
            direct_io: None,
        }
    }

    /// Options for creating/writing a private durable file (read+write+create+truncate).
    pub const fn durable_write(identity: FileIdentity) -> Self {
        Self {
            immutable: false,
            durable: true,
            streaming: true,
            identity,
            read: true,
            write: true,
            create: true,
            create_new: false,
            truncate: true,
            direct_io: None,
        }
    }

    /// Options for creating/opening a temporary spill file (read+write+create+truncate).
    pub const fn temporary(identity: FileIdentity) -> Self {
        Self {
            immutable: false,
            durable: false,
            streaming: true,
            identity,
            read: true,
            write: true,
            create: true,
            create_new: false,
            truncate: true,
            direct_io: None,
        }
    }

    /// Options for opening a durable metadata file (read+write+create).
    pub const fn durable_update(identity: FileIdentity) -> Self {
        Self {
            immutable: false,
            durable: true,
            streaming: false,
            identity,
            read: true,
            write: true,
            create: true,
            create_new: false,
            truncate: false,
            direct_io: None,
        }
    }

    /// Options for scanning an external raw file (read-only).
    pub const fn sequential_read(identity: FileIdentity) -> Self {
        Self {
            immutable: false,
            durable: false,
            streaming: true,
            identity,
            read: true,
            write: false,
            create: false,
            create_new: false,
            truncate: false,
            direct_io: None,
        }
    }

    /// Overrides the `O_DIRECT` flag for this open request.
    #[inline]
    pub const fn with_direct_io(mut self, enabled: bool) -> Self {
        self.direct_io = Some(enabled);
        self
    }

    /// Sets `create_new` (atomic exclusive creation).
    #[inline]
    pub const fn with_create_new(mut self, create_new: bool) -> Self {
        self.create_new = create_new;
        if create_new {
            self.create = false;
            self.truncate = false;
        }
        self
    }

    /// Computes all backend capabilities required before any open side effect is executed.
    pub const fn required_capabilities(&self) -> FsCapabilities {
        let mut req = if self.durable {
            FsCapabilities::DURABLE_SYNC
        } else {
            FsCapabilities(0)
        };
        if self.read {
            req = req.union(FsCapabilities::READ);
        }
        if self.write || self.create || self.create_new || self.truncate {
            req = req.union(FsCapabilities::WRITE);
        }
        req
    }
}

pub use local::{
    DirectIoFallbackEvent, FileHandle, FileLock, FsMetricsSnapshot, LocalFileSystem,
    resolve_local_path,
};
mod local;
mod memory;
mod metrics;
mod registry;
pub use memory::MemoryFileSystem;
pub use registry::FileSystemRegistry;
#[cfg(feature = "s3")]
mod http;
#[cfg(feature = "s3")]
mod s3;
#[cfg(feature = "s3")]
pub use s3::S3FileSystem;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMeta {
    pub version: String,
    pub modified: SystemTime,
    pub size: u64,
}

#[derive(Debug, Clone)]
pub struct Object {
    pub meta: ObjectMeta,
    pub bytes: Vec<u8>,
}

pub(crate) enum Publish<'a> {
    Create,
    Update(&'a str),
    Overwrite,
}

/// A conditional conflict is AlreadyExists. Other write errors may have landed.
/// Resolve uncertain mutable writes at the catalog layer using the original attempt.
/// Key operations return Send futures. Dispatch BLOCKING backends on I/O workers.
/// Descriptor access is local-only and unavailable on a conditional mount.
#[async_trait::async_trait]
pub trait FileSystem: Send + Sync {
    fn capabilities(&self) -> FsCapabilities;

    /// Acquire an exclusive advisory lock on the exact prefix, creating its
    /// directory if needed. Contention returns WouldBlock. Run on an I/O worker.
    fn try_lock(&self, _prefix: &str) -> std::io::Result<FileLock> {
        Err(ErrorKind::Unsupported.into())
    }

    fn open(&self, _path: &str, _options: FileOpenOptions) -> Result<Arc<FileHandle>, BrewError> {
        Err(BrewError::unsupported("descriptor access unsupported"))
    }

    /// Never emulate rename with copy and delete.
    async fn rename(&self, _from: &str, _to: &str) -> std::io::Result<()> {
        Err(ErrorKind::Unsupported.into())
    }
    /// Atomically publish bytes regardless of any previous version.
    async fn overwrite(&self, _key: &str, _data: &[u8]) -> std::io::Result<String> {
        Err(ErrorKind::Unsupported.into())
    }
    async fn put_immutable(&self, _key: &str, _data: &[u8]) -> std::io::Result<String> {
        Err(ErrorKind::Unsupported.into())
    }
    async fn compare_and_swap(
        &self,
        _key: &str,
        _version: &str,
        _data: &[u8],
    ) -> std::io::Result<String> {
        Err(ErrorKind::Unsupported.into())
    }
    /// None corresponds to HTTP 304. Missing keys return NotFound.
    async fn get_if_changed(
        &self,
        _key: &str,
        _version: Option<&str>,
    ) -> std::io::Result<Option<Object>> {
        Err(ErrorKind::Unsupported.into())
    }
    async fn get(&self, key: &str) -> std::io::Result<Object> {
        self.get_if_changed(key, None)
            .await?
            .ok_or_else(|| Error::new(ErrorKind::InvalidData, "unexpected unconditional 304"))
    }
    async fn metadata(&self, _key: &str) -> std::io::Result<ObjectMeta> {
        Err(ErrorKind::Unsupported.into())
    }
    /// Return bytes and whole-object metadata from the same version. The
    /// half-open range must start inside the object. Clip its end at EOF.
    async fn get_range(&self, key: &str, range: Range<u64>) -> std::io::Result<Object> {
        let mut object = self.get(key).await?;
        let end = range.end.min(object.bytes.len() as u64);
        range_len(&(range.start..end))?;
        object.bytes = object.bytes[range.start as usize..end as usize].to_vec();
        Ok(object)
    }
    /// Exact, nonempty, half-open range. Short reads fail.
    async fn read_range_into(
        &self,
        key: &str,
        range: Range<u64>,
        dst: &mut [u8],
    ) -> std::io::Result<()>;
    /// List descendants of a directory, with the empty directory denoting the root.
    async fn list(&self, _dir: &str) -> std::io::Result<Vec<String>> {
        Err(ErrorKind::Unsupported.into())
    }
    /// List descendants with their metadata. Remote stores can satisfy this
    /// from the listing itself, without a separate request for every key.
    async fn list_with_metadata(&self, dir: &str) -> std::io::Result<Vec<(String, ObjectMeta)>> {
        let mut entries = Vec::new();
        for key in self.list(dir).await? {
            match self.metadata(&key).await {
                Ok(meta) => entries.push((key, meta)),
                Err(e) if e.kind() == ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            }
        }
        Ok(entries)
    }
    async fn delete(&self, _key: &str) -> std::io::Result<()> {
        Err(ErrorKind::Unsupported.into())
    }

    /// Immutable retries may only accept the exact same bytes. Local read-back
    /// passes the durability barrier even if an earlier link lost its reply.
    async fn ensure_immutable(&self, key: &str, data: &[u8]) -> std::io::Result<String> {
        match self.put_immutable(key, data).await {
            Ok(v) => Ok(v),
            Err(error) => match self.get(key).await {
                Ok(obj) if obj.bytes == data => Ok(obj.meta.version),
                _ => Err(error),
            },
        }
    }
}

fn validate(key: &str) -> std::io::Result<()> {
    if key.contains(['\\', '\0', ':'])
        || key
            .split('/')
            .any(|part| matches!(part, "" | "." | ".." | ".brew-fs"))
    {
        return Err(Error::new(
            ErrorKind::InvalidInput,
            "invalid relative object key",
        ));
    }
    Ok(())
}
fn range_len(r: &Range<u64>) -> std::io::Result<usize> {
    r.end
        .checked_sub(r.start)
        .filter(|v| *v > 0)
        .and_then(|n| usize::try_from(n).ok())
        .ok_or_else(|| Error::new(ErrorKind::InvalidInput, "invalid object range"))
}
fn conflict() -> Error {
    Error::new(ErrorKind::AlreadyExists, "object condition failed")
}

/// Verify both conditions and their effects on a disposable key before use.
pub async fn probe_conditional_writes(store: &dyn FileSystem) -> std::io::Result<()> {
    if !store.capabilities().contains(FsCapabilities::CONDITIONAL) {
        return Err(ErrorKind::Unsupported.into());
    }
    let key = format!(".probe-{}", FileId::new_v7());
    let invalid = || Error::new(ErrorKind::Unsupported, "conditional write probe failed");
    let rejected = |result: std::io::Result<String>| match result {
        Err(e) if e.kind() == ErrorKind::AlreadyExists => Ok(()),
        Err(e) => Err(e),
        Ok(_) => Err(invalid()),
    };
    let first = store.ensure_immutable(&key, b"first").await?;
    let result = async {
        rejected(store.put_immutable(&key, b"duplicate").await)?;
        let read = store.get(&key).await?;
        if read.meta.version != first || read.bytes != b"first" {
            return Err(invalid());
        }
        let next = match store.compare_and_swap(&key, &first, b"second").await {
            Ok(v) => v,
            Err(e) if e.kind() != ErrorKind::AlreadyExists => {
                let seen = store.get(&key).await?;
                if seen.bytes == b"second" {
                    seen.meta.version
                } else if seen.meta.version == first {
                    store.compare_and_swap(&key, &first, b"second").await?
                } else {
                    return Err(e);
                }
            }
            Err(e) => return Err(e),
        };
        if next == first {
            return Err(invalid());
        }
        rejected(store.compare_and_swap(&key, &first, b"stale").await)?;
        let read = store.get(&key).await?;
        if read.meta.version != next || read.bytes != b"second" {
            return Err(invalid());
        }
        Ok(())
    }
    .await;
    let cleanup = store.delete(&key).await;
    result.and(cleanup)
}
