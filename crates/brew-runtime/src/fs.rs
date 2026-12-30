//! Local filesystem abstraction, physical file identity binding, and `O_DIRECT` probing.
//!
//! Aligned with `docs/zh/design/workspace.md` §4.1 and `docs/zh/design/runtime.md` §6.1, §6.3, §8 (#7).
//!
//! Design invariants:
//! - [`FileId`] is a strongly-typed RFC 9562 UUIDv7 local physical file identifier.
//! - [`OpenPurpose`] maps deterministically to [`CachePolicy`] (`SharedCache` vs `BypassCache`)
//!   without any reverse naming toward higher layers.
//! - [`FileSystem::open`] validates backend [`FsCapabilities`] **before** performing any
//!   `create`, `truncate`, or `write` side effect.
//! - [`FileHandle`] binds its [`FileIdentity`] (`DatabaseId`, `FileId`, `file_version`) and
//!   underlying OS descriptor at open time, isolating in-flight I/O from path replacements.
//! - On Linux, `O_DIRECT` is probed at open time (and monitored at I/O time); unsupported
//!   filesystems such as `tmpfs` (`/dev/shm`) or `OverlayFS` (`EINVAL`) automatically degrade
//!   to Buffered I/O with recorded metrics and structured fallback diagnostics, plus
//!   `posix_fadvise(POSIX_FADV_DONTNEED)` support to curb OS Page Cache growth.

use std::collections::VecDeque;
use std::fmt;
use std::fs::{File, Metadata, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use brew_common::ConfigExtension;
use brew_common::{BrewError, DatabaseId};

use crate::config::{DEFAULT_IO_ALIGN_BYTES, DEFAULT_IO_DIRECT_ENABLED, MIN_IO_ALIGN_BYTES};
use crate::constants::io::MAX_RECENT_FALLBACK_EVENTS;

brew_common::define_uuid_v7_id!(
    /// Globally unique immutable physical file identifier (RFC 9562 UUIDv7).
    FileId,
    ordered = true
);

/// Physical file identity bound to a [`FileHandle`] at open time (`runtime.md` §6.1).
///
/// Pairing `db_id`, `file_id`, and `file_version` prevents stale reads across database
/// recreations or same-path atomic file replacements.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FileIdentity {
    /// Owning database identifier.
    pub db_id: DatabaseId,
    /// Immutable physical file identifier.
    pub file_id: FileId,
    /// Monotonic physical version tag guarding against same-path replacement.
    pub file_version: u64,
}

impl FileIdentity {
    /// Creates a new [`FileIdentity`].
    #[inline]
    pub const fn new(db_id: DatabaseId, file_id: FileId, file_version: u64) -> Self {
        Self {
            db_id,
            file_id,
            file_version,
        }
    }
}

/// Cache routing policy determined by [`OpenPurpose`] (`runtime.md` §6.1–6.2).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CachePolicy {
    /// Reads are routed through the shared S3-FIFO [`crate::BufferManager`].
    SharedCache,
    /// Reads and writes bypass [`crate::BufferManager`] and execute directly through [`crate::IoManager`].
    BypassCache,
}

/// Caller-declared file access purpose (`runtime.md` §6.1).
///
/// Deliberately uses Layer-0 storage semantics without referencing higher-layer engines.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OpenPurpose {
    /// Immutable rereadable data, index, deletion-vector, or blob block reads (routed via shared block cache).
    ReadOnlyBlock,
    /// Private durable sequential file creation, writing, and sync (bypasses shared block cache).
    PrivateDurableWrite,
    /// Temporary operator spill file read/write (bypasses shared block cache).
    TempSpill,
    /// Durable metadata log or checkpoint read/write/sync (bypasses shared block cache).
    Metadata,
    /// External raw file scan or export (bypasses shared block cache).
    ExternalScan,
}

impl OpenPurpose {
    /// Deterministic cache routing policy for this access purpose.
    #[inline]
    pub const fn cache_policy(self) -> CachePolicy {
        match self {
            Self::ReadOnlyBlock => CachePolicy::SharedCache,
            Self::PrivateDurableWrite | Self::TempSpill | Self::Metadata | Self::ExternalScan => {
                CachePolicy::BypassCache
            }
        }
    }

    /// Minimum backend capabilities required to open a file for this purpose.
    #[inline]
    pub const fn required_capabilities(self) -> FsCapabilities {
        match self {
            Self::ReadOnlyBlock | Self::ExternalScan => FsCapabilities::READ,
            Self::PrivateDurableWrite => FsCapabilities::WRITE.union(FsCapabilities::DURABLE_SYNC),
            Self::TempSpill => FsCapabilities::READ.union(FsCapabilities::WRITE),
            Self::Metadata => FsCapabilities::READ
                .union(FsCapabilities::WRITE)
                .union(FsCapabilities::DURABLE_SYNC),
        }
    }

    /// Returns `true` if sequential buffered fallback I/O should issue `POSIX_FADV_DONTNEED`.
    #[inline]
    pub const fn prefers_fadvise_dontneed(self) -> bool {
        matches!(
            self,
            Self::PrivateDurableWrite | Self::TempSpill | Self::ExternalScan
        )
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

    /// Full local filesystem capability set for the current target platform.
    pub const LOCAL_DEFAULT: Self = {
        let base = Self::READ.union(Self::WRITE).union(Self::DURABLE_SYNC);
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
        if parts.is_empty() {
            f.write_str("NONE")
        } else {
            f.write_str(&parts.join("|"))
        }
    }
}

/// Options controlling [`FileSystem::open`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileOpenOptions {
    /// Declared access purpose governing cache policy and capability checks.
    pub purpose: OpenPurpose,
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
    /// Override `O_DIRECT` preference (`None` inherits [`FileSystem`] default).
    pub direct_io: Option<bool>,
}

impl FileOpenOptions {
    /// Options for opening an immutable rereadable block file (`SharedCache`, read-only).
    pub const fn read_only_block(identity: FileIdentity) -> Self {
        Self {
            purpose: OpenPurpose::ReadOnlyBlock,
            identity,
            read: true,
            write: false,
            create: false,
            create_new: false,
            truncate: false,
            direct_io: None,
        }
    }

    /// Options for creating/writing a private durable file (`BypassCache`, read+write+create+truncate).
    pub const fn private_durable_write(identity: FileIdentity) -> Self {
        Self {
            purpose: OpenPurpose::PrivateDurableWrite,
            identity,
            read: true,
            write: true,
            create: true,
            create_new: false,
            truncate: true,
            direct_io: None,
        }
    }

    /// Options for creating/opening a temporary spill file (`BypassCache`, read+write+create+truncate).
    pub const fn temp_spill(identity: FileIdentity) -> Self {
        Self {
            purpose: OpenPurpose::TempSpill,
            identity,
            read: true,
            write: true,
            create: true,
            create_new: false,
            truncate: true,
            direct_io: None,
        }
    }

    /// Options for opening a durable metadata file (`BypassCache`, read+write+create).
    pub const fn metadata(identity: FileIdentity) -> Self {
        Self {
            purpose: OpenPurpose::Metadata,
            identity,
            read: true,
            write: true,
            create: true,
            create_new: false,
            truncate: false,
            direct_io: None,
        }
    }

    /// Options for scanning an external raw file (`BypassCache`, read-only).
    pub const fn external_scan(identity: FileIdentity) -> Self {
        Self {
            purpose: OpenPurpose::ExternalScan,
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
        let mut req = self.purpose.required_capabilities();
        if self.read {
            req = req.union(FsCapabilities::READ);
        }
        if self.write || self.create || self.create_new || self.truncate {
            req = req.union(FsCapabilities::WRITE);
        }
        req
    }
}

/// Structured diagnostic signal recorded whenever `O_DIRECT` degrades to Buffered I/O.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectIoFallbackEvent {
    /// Target filesystem path where fallback occurred.
    pub path: PathBuf,
    /// Bound file identifier.
    pub file_id: FileId,
    /// Human-readable cause (e.g., `tmpfs`, `EINVAL` on open, `EINVAL` during I/O).
    pub reason: String,
}

/// Point-in-time observability snapshot for [`FileSystem`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FsMetricsSnapshot {
    pub capabilities: FsCapabilities,
    pub default_direct_io: bool,
    pub align_bytes: usize,
    pub opens_total: u64,
    pub direct_io_opens_total: u64,
    pub buffered_opens_total: u64,
    pub direct_io_fallbacks_total: u64,
    pub capability_rejections_total: u64,
    pub fadvise_dontneed_total: u64,
    pub recent_fallback_events: Vec<DirectIoFallbackEvent>,
}

struct FsInner {
    capabilities: FsCapabilities,
    default_direct_io: bool,
    align_bytes: usize,
    opens_total: AtomicU64,
    direct_io_opens_total: AtomicU64,
    buffered_opens_total: AtomicU64,
    direct_io_fallbacks_total: AtomicU64,
    capability_rejections_total: AtomicU64,
    fadvise_dontneed_total: AtomicU64,
    fallback_events: Mutex<VecDeque<DirectIoFallbackEvent>>,
}

impl fmt::Debug for FsInner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FsInner")
            .field("capabilities", &self.capabilities)
            .field("default_direct_io", &self.default_direct_io)
            .field("align_bytes", &self.align_bytes)
            .field("opens_total", &self.opens_total.load(Ordering::Relaxed))
            .field(
                "direct_io_fallbacks_total",
                &self.direct_io_fallbacks_total.load(Ordering::Relaxed),
            )
            .finish()
    }
}

impl FsInner {
    fn record_direct_io_fallback(&self, path: &Path, file_id: FileId, reason: impl Into<String>) {
        let previous = self
            .direct_io_fallbacks_total
            .fetch_add(1, Ordering::Relaxed);
        let mut events = self
            .fallback_events
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if events.len() >= MAX_RECENT_FALLBACK_EVENTS {
            events.pop_front();
        }
        events.push_back(DirectIoFallbackEvent {
            path: path.to_path_buf(),
            file_id,
            reason: reason.into(),
        });
        drop(events);
        // A mount can reject every open. Report only its first occurrence per filesystem.
        if previous == 0 {
            brew_common::warn!(event_code: "DIRECT_IO_FALLBACK",
                { file_id: file_id.to_string() }, "direct I/O unavailable, using buffered I/O");
        }
    }
}

/// Unified local filesystem entry point (`docs/zh/design/runtime.md` §6.1).
///
/// Handles local paths and `file://` URIs, enforces zero-side-effect upfront capability
/// validation, binds [`FileIdentity`] to every [`FileHandle`], and probes/degrades `O_DIRECT`.
#[derive(Debug, Clone)]
pub struct FileSystem {
    inner: Arc<FsInner>,
}

impl Default for FileSystem {
    fn default() -> Self {
        Self::new(
            FsCapabilities::LOCAL_DEFAULT,
            DEFAULT_IO_DIRECT_ENABLED,
            DEFAULT_IO_ALIGN_BYTES,
        )
        .expect("default FileSystem configuration must be valid")
    }
}

impl FileSystem {
    /// Creates a local [`FileSystem`] with explicit capabilities, default `O_DIRECT` setting,
    /// and minimum block alignment (`align_bytes` must be a power of 2 >= 4096).
    pub fn new(
        capabilities: FsCapabilities,
        default_direct_io: bool,
        align_bytes: usize,
    ) -> Result<Self, BrewError> {
        if !align_bytes.is_power_of_two() || align_bytes < MIN_IO_ALIGN_BYTES {
            return Err(BrewError::invalid_input(format!(
                "FileSystem align_bytes must be a power of 2 >= {MIN_IO_ALIGN_BYTES}, got {align_bytes}"
            )));
        }
        Ok(Self {
            inner: Arc::new(FsInner {
                capabilities,
                default_direct_io,
                align_bytes,
                opens_total: AtomicU64::new(0),
                direct_io_opens_total: AtomicU64::new(0),
                buffered_opens_total: AtomicU64::new(0),
                direct_io_fallbacks_total: AtomicU64::new(0),
                capability_rejections_total: AtomicU64::new(0),
                fadvise_dontneed_total: AtomicU64::new(0),
                fallback_events: Mutex::new(VecDeque::new()),
            }),
        })
    }

    /// Creates a [`FileSystem`] with full local capabilities and the specified `O_DIRECT` default.
    pub fn local(default_direct_io: bool, align_bytes: usize) -> Result<Self, BrewError> {
        Self::new(
            FsCapabilities::LOCAL_DEFAULT,
            default_direct_io,
            align_bytes,
        )
    }

    /// Share the validated direct-I/O policy and alignment with the I/O manager.
    pub fn from_io_config(cfg: &crate::IoManagerConfig) -> Result<Self, BrewError> {
        cfg.validate()?;
        Self::local(cfg.direct_enabled, cfg.align_bytes)
    }

    /// Returns this filesystem's declared [`FsCapabilities`].
    #[inline]
    pub fn capabilities(&self) -> FsCapabilities {
        self.inner.capabilities
    }

    /// Returns whether `O_DIRECT` is enabled by default for opens on this filesystem.
    #[inline]
    pub fn default_direct_io(&self) -> bool {
        self.inner.default_direct_io
    }

    /// Returns the configured minimum alignment in bytes.
    #[inline]
    pub fn align_bytes(&self) -> usize {
        self.inner.align_bytes
    }

    /// Opens a local path or `file://` URI, verifying capabilities before any filesystem side effect.
    pub fn open(
        &self,
        path_or_uri: &str,
        opts: FileOpenOptions,
    ) -> Result<Arc<FileHandle>, BrewError> {
        let path = resolve_local_path(path_or_uri)?;

        // Upfront capability check BEFORE touching the filesystem (zero side effects on failure).
        let required = opts.required_capabilities();
        if !self.inner.capabilities.contains(required) {
            self.inner
                .capability_rejections_total
                .fetch_add(1, Ordering::Relaxed);
            let missing = self.inner.capabilities.missing(required);
            return Err(BrewError::unsupported(format!(
                "filesystem lacks required capabilities ({missing}) for {:?} open on `{}`",
                opts.purpose,
                path.display()
            )));
        }

        if opts.purpose == OpenPurpose::ReadOnlyBlock
            && (opts.write || opts.create || opts.create_new || opts.truncate)
        {
            return Err(BrewError::invalid_input(
                "OpenPurpose::ReadOnlyBlock cannot be opened with write, create, or truncate flags",
            ));
        }

        let want_direct = opts.direct_io.unwrap_or(self.inner.default_direct_io);
        let (file, direct_active, direct_fallback) =
            self.open_with_direct_probe(&path, opts, want_direct)?;

        let effective_align = probe_effective_alignment(&file, self.inner.align_bytes);
        self.inner.opens_total.fetch_add(1, Ordering::Relaxed);
        if direct_active {
            self.inner
                .direct_io_opens_total
                .fetch_add(1, Ordering::Relaxed);
        } else {
            self.inner
                .buffered_opens_total
                .fetch_add(1, Ordering::Relaxed);
        }

        Ok(Arc::new(FileHandle {
            fs: Arc::clone(&self.inner),
            path,
            identity: opts.identity,
            purpose: opts.purpose,
            cache_policy: opts.purpose.cache_policy(),
            readable: opts.read,
            writable: opts.write,
            align_bytes: effective_align,
            file,
            direct_io_active: AtomicBool::new(direct_active),
            direct_io_fallback: AtomicBool::new(direct_fallback),
            flag_mutex: Mutex::new(()),
        }))
    }

    /// Queries metadata for a local path or `file://` URI.
    pub fn metadata(&self, path_or_uri: &str) -> Result<Metadata, BrewError> {
        let path = resolve_local_path(path_or_uri)?;
        std::fs::metadata(&path).map_err(|err| {
            BrewError::from(err)
                .with_object_key(path.display().to_string())
                .with_context("FileSystem::metadata failed")
        })
    }

    /// Removes a local file after verifying `FsCapabilities::WRITE`.
    pub fn remove_file(&self, path_or_uri: &str) -> Result<(), BrewError> {
        let path = resolve_local_path(path_or_uri)?;
        if !self.inner.capabilities.contains(FsCapabilities::WRITE) {
            self.inner
                .capability_rejections_total
                .fetch_add(1, Ordering::Relaxed);
            return Err(BrewError::unsupported(format!(
                "filesystem lacks WRITE capability to remove `{}`",
                path.display()
            )));
        }
        std::fs::remove_file(&path).map_err(|err| {
            BrewError::from(err)
                .with_object_key(path.display().to_string())
                .with_context("FileSystem::remove_file failed")
        })
    }

    /// Register one weakly held group. Each collection reads one component snapshot.
    pub fn register_metrics(
        &self,
        registry: &mut brew_common::MetricsRegistry,
    ) -> brew_common::BrewResult<()> {
        use brew_common::{MetricDescriptor, MetricKind::Counter, MetricUnit::Count, MetricValue};
        let metric = MetricDescriptor::new;
        let weak = Arc::downgrade(&self.inner);
        registry.register_batch(
            vec![
                metric("fs.opens_total", "File opens", Counter, Count),
                metric("fs.direct_opens_total", "Direct file opens", Counter, Count),
                metric(
                    "fs.buffered_opens_total",
                    "Buffered file opens",
                    Counter,
                    Count,
                ),
                metric(
                    "fs.direct_fallbacks_total",
                    "Direct I/O fallbacks",
                    Counter,
                    Count,
                ),
                metric(
                    "fs.capability_rejections_total",
                    "Unsupported file operations",
                    Counter,
                    Count,
                ),
                metric(
                    "fs.fadvise_dontneed_total",
                    "DONTNEED hints",
                    Counter,
                    Count,
                ),
            ],
            move || {
                let s = Self {
                    inner: weak.upgrade()?,
                }
                .metrics_snapshot();
                Some(vec![
                    MetricValue::Counter(s.opens_total),
                    MetricValue::Counter(s.direct_io_opens_total),
                    MetricValue::Counter(s.buffered_opens_total),
                    MetricValue::Counter(s.direct_io_fallbacks_total),
                    MetricValue::Counter(s.capability_rejections_total),
                    MetricValue::Counter(s.fadvise_dontneed_total),
                ])
            },
        )
    }

    /// Captures a point-in-time [`FsMetricsSnapshot`].
    pub fn metrics_snapshot(&self) -> FsMetricsSnapshot {
        let recent_fallback_events = self
            .inner
            .fallback_events
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .cloned()
            .collect();
        FsMetricsSnapshot {
            capabilities: self.inner.capabilities,
            default_direct_io: self.inner.default_direct_io,
            align_bytes: self.inner.align_bytes,
            opens_total: self.inner.opens_total.load(Ordering::Relaxed),
            direct_io_opens_total: self.inner.direct_io_opens_total.load(Ordering::Relaxed),
            buffered_opens_total: self.inner.buffered_opens_total.load(Ordering::Relaxed),
            direct_io_fallbacks_total: self.inner.direct_io_fallbacks_total.load(Ordering::Relaxed),
            capability_rejections_total: self
                .inner
                .capability_rejections_total
                .load(Ordering::Relaxed),
            fadvise_dontneed_total: self.inner.fadvise_dontneed_total.load(Ordering::Relaxed),
            recent_fallback_events,
        }
    }

    fn build_open_options(opts: FileOpenOptions) -> OpenOptions {
        let mut oo = OpenOptions::new();
        oo.read(opts.read)
            .write(opts.write)
            .create(opts.create)
            .create_new(opts.create_new)
            .truncate(opts.truncate);
        oo
    }

    #[cfg(target_os = "linux")]
    fn open_with_direct_probe(
        &self,
        path: &Path,
        opts: FileOpenOptions,
        want_direct: bool,
    ) -> Result<(File, bool, bool), BrewError> {
        use std::os::unix::fs::OpenOptionsExt;

        if !want_direct {
            let file = Self::build_open_options(opts)
                .open(path)
                .map_err(|err| map_open_error(err, path))?;
            return Ok((file, false, false));
        }

        if !self.inner.capabilities.contains(FsCapabilities::DIRECT_IO) {
            let file = Self::build_open_options(opts)
                .open(path)
                .map_err(|err| map_open_error(err, path))?;
            self.inner.record_direct_io_fallback(
                path,
                opts.identity.file_id,
                "filesystem capabilities do not advertise DIRECT_IO; degraded to Buffered I/O",
            );
            return Ok((file, false, true));
        }

        let mut direct_oo = Self::build_open_options(opts);
        direct_oo.custom_flags(libc::O_DIRECT);

        match direct_oo.open(path) {
            Ok(file) => {
                // Some Linux virtual/memory filesystems accept O_DIRECT on open but cannot perform
                // direct I/O reliably (e.g. tmpfs/ramfs). Probe fstatfs and degrade eagerly if so.
                if let Some(fs_reason) = probe_unsupported_direct_fs(&file) {
                    clear_o_direct_flag(&file)?;
                    self.inner
                        .record_direct_io_fallback(path, opts.identity.file_id, fs_reason);
                    Ok((file, false, true))
                } else {
                    Ok((file, true, false))
                }
            }
            Err(err) if is_direct_io_unsupported_errno(&err) => {
                let file = Self::build_open_options(opts)
                    .open(path)
                    .map_err(|retry_err| map_open_error(retry_err, path))?;
                self.inner.record_direct_io_fallback(
                    path,
                    opts.identity.file_id,
                    format!("O_DIRECT rejected on open ({err}); degraded to Buffered I/O"),
                );
                Ok((file, false, true))
            }
            Err(err) => Err(map_open_error(err, path)),
        }
    }

    #[cfg(not(target_os = "linux"))]
    fn open_with_direct_probe(
        &self,
        path: &Path,
        opts: FileOpenOptions,
        want_direct: bool,
    ) -> Result<(File, bool, bool), BrewError> {
        let file = Self::build_open_options(opts)
            .open(path)
            .map_err(|err| map_open_error(err, path))?;
        if want_direct {
            self.inner.record_direct_io_fallback(
                path,
                opts.identity.file_id,
                "O_DIRECT not enabled on non-Linux platform; degraded to Buffered I/O",
            );
            return Ok((file, false, true));
        }
        Ok((file, false, false))
    }
}

/// Physical file handle bound to a [`FileSystem`] backend, [`FileIdentity`], and OS descriptor.
///
/// Remains pinned to the opened inode even if the underlying path is replaced or unlinked.
pub struct FileHandle {
    fs: Arc<FsInner>,
    path: PathBuf,
    identity: FileIdentity,
    purpose: OpenPurpose,
    cache_policy: CachePolicy,
    readable: bool,
    writable: bool,
    align_bytes: usize,
    file: File,
    direct_io_active: AtomicBool,
    direct_io_fallback: AtomicBool,
    flag_mutex: Mutex<()>,
}

impl fmt::Debug for FileHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileHandle")
            .field("path", &self.path)
            .field("identity", &self.identity)
            .field("purpose", &self.purpose)
            .field("cache_policy", &self.cache_policy)
            .field("align_bytes", &self.align_bytes)
            .field("direct_io_active", &self.is_direct_io_active())
            .field("direct_io_fallback", &self.did_fallback_to_buffered())
            .finish()
    }
}

impl FileHandle {
    /// Returns the resolved local path used to open this handle.
    #[inline]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Returns the bound [`FileIdentity`] (`db_id`, `file_id`, `file_version`).
    #[inline]
    pub const fn identity(&self) -> FileIdentity {
        self.identity
    }

    /// Returns the declared [`OpenPurpose`].
    #[inline]
    pub const fn purpose(&self) -> OpenPurpose {
        self.purpose
    }

    /// Returns the deterministic [`CachePolicy`] for this handle.
    #[inline]
    pub const fn cache_policy(&self) -> CachePolicy {
        self.cache_policy
    }

    /// Returns `true` if this handle was opened with read permission.
    #[inline]
    pub const fn can_read(&self) -> bool {
        self.readable
    }

    /// Returns `true` if this handle was opened with write permission.
    #[inline]
    pub const fn can_write(&self) -> bool {
        self.writable
    }

    /// Returns the effective alignment requirement in bytes for direct I/O on this handle.
    #[inline]
    pub const fn align_bytes(&self) -> usize {
        self.align_bytes
    }

    /// Returns `true` if `O_DIRECT` is currently active on the underlying descriptor.
    #[inline]
    pub fn is_direct_io_active(&self) -> bool {
        self.direct_io_active.load(Ordering::Acquire)
    }

    /// Returns `true` if `O_DIRECT` was requested but degraded to Buffered I/O.
    #[inline]
    pub fn did_fallback_to_buffered(&self) -> bool {
        self.direct_io_fallback.load(Ordering::Acquire)
    }

    /// Queries the current exact logical byte length of the bound file inode.
    pub fn logical_len(&self) -> Result<u64, BrewError> {
        self.file
            .metadata()
            .map(|m| m.len())
            .map_err(|err| BrewError::from(err).with_object_key(self.path.display().to_string()))
    }

    /// Queries full OS metadata of the bound file inode.
    pub fn metadata(&self) -> Result<Metadata, BrewError> {
        self.file
            .metadata()
            .map_err(|err| BrewError::from(err).with_object_key(self.path.display().to_string()))
    }

    /// Truncates or extends the file to `exact_len` bytes.
    pub fn set_len(&self, exact_len: u64) -> Result<(), BrewError> {
        if !self.writable {
            return Err(BrewError::permission_denied(format!(
                "cannot truncate read-only FileHandle `{}`",
                self.path.display()
            )));
        }
        self.file
            .set_len(exact_len)
            .map_err(|err| BrewError::from(err).with_object_key(self.path.display().to_string()))
    }

    /// Synchronizes file data (`fdatasync`).
    pub fn sync_data(&self) -> Result<(), BrewError> {
        self.file
            .sync_data()
            .map_err(|err| BrewError::from(err).with_object_key(self.path.display().to_string()))
    }

    /// Synchronizes file data and metadata (`fsync`).
    pub fn sync_all(&self) -> Result<(), BrewError> {
        self.file
            .sync_all()
            .map_err(|err| BrewError::from(err).with_object_key(self.path.display().to_string()))
    }

    /// Atomically degrades this live handle from `O_DIRECT` to Buffered I/O (`fcntl` clear `O_DIRECT`)
    /// while preserving the exact open inode descriptor.
    ///
    /// Returns `Ok(true)` if this call performed the transition, or `Ok(false)` if already buffered.
    pub fn degrade_to_buffered(&self, reason: impl Into<String>) -> Result<bool, BrewError> {
        let _guard = self
            .flag_mutex
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if !self.direct_io_active.load(Ordering::Acquire) {
            return Ok(false);
        }

        #[cfg(target_os = "linux")]
        {
            clear_o_direct_flag(&self.file)?;
        }

        self.direct_io_active.store(false, Ordering::Release);
        self.direct_io_fallback.store(true, Ordering::Release);
        drop(_guard);
        self.fs
            .record_direct_io_fallback(&self.path, self.identity.file_id, reason);
        Ok(true)
    }

    /// Issues a best-effort `posix_fadvise(POSIX_FADV_DONTNEED)` hint when operating in Buffered I/O
    /// mode to avoid OS Page Cache bloat (`runtime.md` §6.3).
    pub fn advise_dontneed(&self, offset: u64, len: u64) {
        if self.is_direct_io_active()
            || !self.fs.capabilities.contains(FsCapabilities::FADVISE)
            || len == 0
        {
            return;
        }
        #[cfg(target_os = "linux")]
        {
            use std::os::fd::AsRawFd;
            let Ok(off_i64) = i64::try_from(offset) else {
                return;
            };
            let Ok(len_i64) = i64::try_from(len) else {
                return;
            };
            // SAFETY: `self.file` owns a valid open file descriptor for the duration of this call;
            // `posix_fadvise` is a pure advisory syscall with no pointer dereferences.
            let rc = unsafe {
                libc::posix_fadvise(
                    self.file.as_raw_fd(),
                    off_i64,
                    len_i64,
                    libc::POSIX_FADV_DONTNEED,
                )
            };
            if rc == 0 {
                self.fs
                    .fadvise_dontneed_total
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (offset, len);
        }
    }

    /// Returns a shared reference to the underlying [`std::fs::File`] for backend I/O.
    #[inline]
    pub(crate) fn file(&self) -> &File {
        &self.file
    }

    /// Returns the raw POSIX file descriptor for `io_uring` / syscall backends.
    #[cfg(unix)]
    #[inline]
    pub(crate) fn raw_fd(&self) -> std::os::fd::RawFd {
        use std::os::fd::AsRawFd;
        self.file.as_raw_fd()
    }
}

/// Resolves a local path or `file://` URI into a validated [`PathBuf`].
pub fn resolve_local_path(path_or_uri: &str) -> Result<PathBuf, BrewError> {
    if path_or_uri.is_empty() {
        return Err(BrewError::invalid_input("file path must not be empty"));
    }
    if path_or_uri.as_bytes().contains(&0) {
        return Err(BrewError::invalid_input(
            "file path must not contain NUL bytes",
        ));
    }

    if let Some(rest) = path_or_uri.strip_prefix("file://") {
        let stripped = rest.strip_prefix("localhost").unwrap_or(rest);
        if stripped.is_empty() || !stripped.starts_with('/') {
            return Err(BrewError::invalid_input(format!(
                "file:// URI must specify an absolute local path: `{path_or_uri}`"
            )));
        }
        return Ok(PathBuf::from(stripped));
    }

    if let Some((scheme, _)) = path_or_uri.split_once("://")
        && !scheme.is_empty()
        && scheme
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
    {
        return Err(BrewError::unsupported(format!(
            "local FileSystem does not support URI scheme `{scheme}://`"
        )));
    }

    Ok(PathBuf::from(path_or_uri))
}

fn map_open_error(err: std::io::Error, path: &Path) -> BrewError {
    let key = path.display().to_string();
    match err.kind() {
        std::io::ErrorKind::NotFound => {
            BrewError::not_found(format!("file `{key}` not found: {err}"))
                .with_object_key(key)
                .with_source(err)
        }
        std::io::ErrorKind::AlreadyExists => {
            BrewError::already_exists(format!("file `{key}` already exists: {err}"))
                .with_object_key(key)
                .with_source(err)
        }
        _ => BrewError::from(err).with_object_key(key),
    }
}

#[cfg(target_os = "linux")]
fn is_direct_io_unsupported_errno(err: &std::io::Error) -> bool {
    matches!(err.raw_os_error(), Some(libc::EINVAL | libc::EOPNOTSUPP))
}

#[cfg(target_os = "linux")]
fn probe_unsupported_direct_fs(file: &File) -> Option<&'static str> {
    use std::os::fd::AsRawFd;
    // SAFETY: `statfs` is a POD struct initialized to zero before calling `fstatfs` on a valid fd.
    let mut stat: libc::statfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::fstatfs(file.as_raw_fd(), &mut stat) };
    if rc != 0 {
        return None;
    }
    if stat.f_type == libc::TMPFS_MAGIC {
        return Some("tmpfs detected via fstatfs; degraded O_DIRECT to Buffered I/O");
    }
    const RAMFS_MAGIC: u64 = 0x8584_58f6;
    if stat.f_type as u64 == RAMFS_MAGIC {
        return Some("ramfs detected via fstatfs; degraded O_DIRECT to Buffered I/O");
    }
    None
}

#[cfg(target_os = "linux")]
fn clear_o_direct_flag(file: &File) -> Result<(), BrewError> {
    use std::os::fd::AsRawFd;
    let fd = file.as_raw_fd();
    // SAFETY: `fd` is a valid open file descriptor owned by `file`.
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags < 0 {
        return Err(BrewError::from(std::io::Error::last_os_error())
            .with_context("fcntl(F_GETFL) failed while degrading O_DIRECT"));
    }
    if (flags & libc::O_DIRECT) != 0 {
        let new_flags = flags & !libc::O_DIRECT;
        // SAFETY: clearing `O_DIRECT` via `F_SETFL` is explicitly supported by Linux.
        let rc = unsafe { libc::fcntl(fd, libc::F_SETFL, new_flags) };
        if rc < 0 {
            return Err(BrewError::from(std::io::Error::last_os_error())
                .with_context("fcntl(F_SETFL) failed while clearing O_DIRECT"));
        }
    }
    Ok(())
}

fn probe_effective_alignment(file: &File, configured_align: usize) -> usize {
    let base = configured_align.max(MIN_IO_ALIGN_BYTES);
    #[cfg(target_os = "linux")]
    {
        use std::os::linux::fs::MetadataExt;
        if let Ok(meta) = file.metadata() {
            let blk = meta.st_blksize() as usize;
            if blk.is_power_of_two()
                && (MIN_IO_ALIGN_BYTES..=crate::config::MAX_IO_ALIGN_BYTES).contains(&blk)
            {
                return base.max(blk);
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = file;
    }
    base
}
