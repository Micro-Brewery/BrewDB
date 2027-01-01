//! Atomic local publication on a trusted, exclusively store-managed directory.
//! Process-crash safety only. All writers must use the same lock and clock protocol.
use crate::metrics::{KeyMetrics, Op};
use std::fs::{self, File};
use std::io::{Error, ErrorKind, Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::{FileId, FileSystem, FsCapabilities, Object, ObjectMeta, probe_conditional_writes};
use crate::{conflict, range_len, validate};

use crate::{
    FileIdentity, FileOpenOptions, FileSystemConfig, MAX_IO_ALIGN_BYTES, MIN_IO_ALIGN_BYTES,
};
use brew_common::{BrewError, warn};
use std::{
    collections::VecDeque,
    fmt,
    fs::{Metadata, OpenOptions},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};
const MAX_RECENT_FALLBACK_EVENTS: usize = 64;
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

/// Point-in-time observability snapshot for [`LocalFileSystem`].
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
    root: Option<PathBuf>,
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
            warn!(event_code: "DIRECT_IO_FALLBACK",
                { file_id: file_id.to_string() }, "direct I/O unavailable, using buffered I/O");
        }
    }
}

/// Unified local filesystem entry point (`docs/zh/design/runtime.md` §6.1).
///
/// Handles local paths and `file://` URIs, enforces zero-side-effect upfront capability
/// validation, binds [`FileIdentity`] to every [`FileHandle`], and probes/degrades `O_DIRECT`.
#[derive(Debug, Clone)]
pub struct LocalFileSystem {
    metrics: KeyMetrics,
    inner: Arc<FsInner>,
}

impl Default for LocalFileSystem {
    fn default() -> Self {
        Self::new(
            FsCapabilities::LOCAL_DEFAULT,
            FileSystemConfig::DEFAULT_DIRECT,
            FileSystemConfig::DEFAULT_ALIGN,
        )
        .expect("default LocalFileSystem configuration must be valid")
    }
}

impl LocalFileSystem {
    /// Register completed key operations for this backend once per registry.
    /// Attach after startup probes and before sharing the mount.
    pub fn with_metrics(
        mut self,
        registry: &mut brew_common::MetricsRegistry,
    ) -> brew_common::BrewResult<Self> {
        self.metrics = KeyMetrics::register(registry, "local", None)?;
        Ok(self)
    }

    /// Creates a local [`LocalFileSystem`] with explicit capabilities, default `O_DIRECT` setting,
    /// and minimum block alignment (`align_bytes` must be a power of 2 >= 4096).
    pub fn new(
        capabilities: FsCapabilities,
        default_direct_io: bool,
        align_bytes: usize,
    ) -> Result<Self, BrewError> {
        let rooted = FsCapabilities::CONDITIONAL.union(FsCapabilities::PREFIX_LOCK);
        if capabilities != capabilities.without(rooted) {
            return Err(BrewError::invalid_input(
                "conditional writes and prefix locks require a rooted filesystem",
            ));
        }
        if !align_bytes.is_power_of_two()
            || !(MIN_IO_ALIGN_BYTES..=MAX_IO_ALIGN_BYTES).contains(&align_bytes)
        {
            return Err(BrewError::invalid_input(format!(
                "LocalFileSystem align_bytes must be a power of 2 in {MIN_IO_ALIGN_BYTES}..={MAX_IO_ALIGN_BYTES}, got {align_bytes}"
            )));
        }
        Ok(Self {
            metrics: KeyMetrics::default(),
            inner: Arc::new(FsInner {
                root: None,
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

    /// Creates a [`LocalFileSystem`] with full local capabilities and the specified `O_DIRECT` default.
    pub fn local(default_direct_io: bool, align_bytes: usize) -> Result<Self, BrewError> {
        Self::new(
            FsCapabilities::LOCAL_DEFAULT,
            default_direct_io,
            align_bytes,
        )
    }

    /// Open a local filesystem with the supplied defaults.
    pub fn from_config(cfg: FileSystemConfig) -> Result<Self, BrewError> {
        Self::local(cfg.direct_enabled, cfg.align_bytes)
    }

    /// Returns this filesystem's declared [`FsCapabilities`].
    #[inline]
    pub fn capabilities(&self) -> FsCapabilities {
        self.inner.capabilities.union(FsCapabilities::BLOCKING)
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
        if self.inner.root.is_some() {
            return Err(BrewError::unsupported(
                "rooted filesystems only allow key operations",
            ));
        }
        if opts.identity.file_id.is_nil() {
            return Err(BrewError::invalid_input("nil physical file ID"));
        }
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
                opts.identity,
                path.display()
            )));
        }

        if opts.immutable && (opts.write || opts.create || opts.create_new || opts.truncate) {
            return Err(BrewError::invalid_input(
                "Immutable file cannot be opened with write, create, or truncate flags",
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

            immutable: opts.immutable,
            streaming: opts.streaming,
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
    pub fn file_metadata(&self, path_or_uri: &str) -> Result<Metadata, BrewError> {
        if self.inner.root.is_some() {
            return Err(BrewError::unsupported(
                "rooted filesystems only allow key operations",
            ));
        }
        let path = resolve_local_path(path_or_uri)?;
        fs::metadata(&path).map_err(|err| {
            BrewError::from(err)
                .with_object_key(path.display().to_string())
                .with_context("LocalFileSystem::metadata failed")
        })
    }

    /// Removes a local file after verifying `FsCapabilities::WRITE`.
    pub fn remove_file(&self, path_or_uri: &str) -> Result<(), BrewError> {
        if self.inner.root.is_some() {
            return Err(BrewError::unsupported(
                "rooted filesystems only allow key operations",
            ));
        }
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
        fs::remove_file(&path).map_err(|err| {
            BrewError::from(err)
                .with_object_key(path.display().to_string())
                .with_context("LocalFileSystem::remove_file failed")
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
                    metrics: KeyMetrics::default(),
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

/// Physical file handle bound to a [`LocalFileSystem`] backend, [`FileIdentity`], and OS descriptor.
///
/// Remains pinned to the opened inode even if the underlying path is replaced or unlinked.
pub struct FileHandle {
    fs: Arc<FsInner>,
    path: PathBuf,
    identity: FileIdentity,

    immutable: bool,
    streaming: bool,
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

    /// Returns the bound [`FileIdentity`] (`file_id`, `file_version`).
    #[inline]
    pub const fn identity(&self) -> FileIdentity {
        self.identity
    }

    pub const fn immutable(&self) -> bool {
        self.immutable
    }
    pub const fn streaming(&self) -> bool {
        self.streaming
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
    pub fn file(&self) -> &File {
        &self.file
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
            "local LocalFileSystem does not support URI scheme `{scheme}://`"
        )));
    }

    Ok(PathBuf::from(path_or_uri))
}

fn map_open_error(err: Error, path: &Path) -> BrewError {
    let key = path.display().to_string();
    match err.kind() {
        ErrorKind::NotFound => BrewError::not_found(format!("file `{key}` not found: {err}"))
            .with_object_key(key)
            .with_source(err),
        ErrorKind::AlreadyExists => {
            BrewError::already_exists(format!("file `{key}` already exists: {err}"))
                .with_object_key(key)
                .with_source(err)
        }
        _ => BrewError::from(err).with_object_key(key),
    }
}

#[cfg(target_os = "linux")]
fn is_direct_io_unsupported_errno(err: &Error) -> bool {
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
        return Err(BrewError::from(Error::last_os_error())
            .with_context("fcntl(F_GETFL) failed while degrading O_DIRECT"));
    }
    if (flags & libc::O_DIRECT) != 0 {
        let new_flags = flags & !libc::O_DIRECT;
        // SAFETY: clearing `O_DIRECT` via `F_SETFL` is explicitly supported by Linux.
        let rc = unsafe { libc::fcntl(fd, libc::F_SETFL, new_flags) };
        if rc < 0 {
            return Err(BrewError::from(Error::last_os_error())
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
            if blk.is_power_of_two() && (MIN_IO_ALIGN_BYTES..=MAX_IO_ALIGN_BYTES).contains(&blk) {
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

struct Stage(PathBuf);
impl Drop for Stage {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

#[cfg(unix)]
fn lock(path: &Path) -> std::io::Result<File> {
    use std::os::fd::AsRawFd;
    let f = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    // SAFETY: f owns the descriptor for the entire syscall. Closing releases flock.
    if unsafe { libc::flock(f.as_raw_fd(), libc::LOCK_EX) } != 0 {
        return Err(Error::last_os_error());
    }
    Ok(f)
}
#[cfg(not(unix))]
fn lock(_: &Path) -> std::io::Result<File> {
    Err(ErrorKind::Unsupported.into())
}

// Fixed cross-process stripes bound lock files even across probes and GC.
// Collisions only serialize publication. Never remove locks under live writers.
fn publication_lock(path: &Path) -> std::io::Result<File> {
    let dir = path.parent().unwrap().join(".brew-fs/locks");
    fs::create_dir_all(&dir)?;
    let slot = path
        .file_name()
        .unwrap()
        .as_encoded_bytes()
        .iter()
        .fold(0u8, |hash, b| hash.wrapping_mul(31).wrapping_add(*b));
    lock(&dir.join(format!("{slot:02x}")))
}

fn meta(f: &File) -> std::io::Result<ObjectMeta> {
    let m = f.metadata()?;
    let modified = m.modified()?;
    let stamp = modified
        .duration_since(UNIX_EPOCH)
        .map_err(Error::other)?
        .as_nanos();
    Ok(ObjectMeta {
        version: format!("{stamp}-{}", m.len()),
        modified,
        size: m.len(),
    })
}

/// Reserve a timestamp before publishing. Store the floor in the inode metadata
/// itself so a killed writer cannot leave a half-written counter.
fn stamp(file: &File, control: &Path) -> std::io::Result<()> {
    let floor = lock(&control.join("clock"))?;
    let last = floor.metadata()?.modified()?;
    let next = SystemTime::now().max(last + Duration::from_nanos(1));
    file.set_modified(next)?;
    let actual = file.metadata()?.modified()?;
    if actual <= last {
        return Err(Error::new(
            ErrorKind::Unsupported,
            "insufficient mtime precision",
        ));
    }
    floor.set_modified(actual)?;
    if floor.metadata()?.modified()? != actual {
        return Err(ErrorKind::Unsupported.into());
    }
    floor.sync_all()
}

impl LocalFileSystem {
    /// Open a trusted directory for key operations and verify conditional writes.
    /// Poll this constructor on a blocking I/O worker.
    pub async fn at(root: impl AsRef<Path>) -> std::io::Result<Self> {
        let root = match root.as_ref().to_str() {
            Some(s) => resolve_local_path(s).map_err(|_| ErrorKind::InvalidInput)?,
            None => root.as_ref().to_owned(),
        };
        fs::create_dir_all(&root)?;
        let mut store = Self::default();
        let inner = Arc::get_mut(&mut store.inner).unwrap();
        inner.root = Some(root.canonicalize()?);
        inner.capabilities = FsCapabilities::READ
            .union(FsCapabilities::RANGE_READ)
            .union(FsCapabilities::PREFIX_LOCK)
            .union(FsCapabilities::CONDITIONAL);
        probe_conditional_writes(&store).await?;
        Ok(store)
    }
    fn root(&self) -> std::io::Result<&Path> {
        self.inner
            .root
            .as_deref()
            .ok_or_else(|| ErrorKind::Unsupported.into())
    }
    fn path(&self, key: &str) -> std::io::Result<PathBuf> {
        validate(key)?;
        let mut path = self.root()?.to_owned();
        for part in key.split('/') {
            path.push(part);
            match path.symlink_metadata() {
                Ok(m) if m.is_symlink() => return Err(ErrorKind::InvalidInput.into()),
                Err(e) if e.kind() != ErrorKind::NotFound => return Err(e),
                _ => {}
            }
        }
        Ok(path)
    }

    fn sync_dirs(&self, path: &Path) -> std::io::Result<()> {
        for parent in path.ancestors().skip(1) {
            File::open(parent)?.sync_all()?;
            if parent == self.root()? {
                break;
            }
        }
        Ok(())
    }

    fn publish(&self, key: &str, mode: crate::Publish<'_>, data: &[u8]) -> std::io::Result<String> {
        let path = self.path(key)?;
        let control = path.parent().unwrap().join(".brew-fs");
        fs::create_dir_all(&control)?;
        let tmp = control.join(FileId::new_v7().to_string());
        let mut f = File::create_new(&tmp)?;
        let stage = Stage(tmp);
        f.write_all(data)?;
        stamp(&f, &control)?;
        f.sync_all()?;
        let version = meta(&f)?.version;
        if matches!(mode, crate::Publish::Create) {
            fs::hard_link(&stage.0, &path)?;
        } else {
            let _guard = publication_lock(&path)?;
            if let crate::Publish::Update(expected) = mode {
                match File::open(&path) {
                    Ok(current) if meta(&current)?.version == expected => {}
                    Err(e) if e.kind() != ErrorKind::NotFound => return Err(e),
                    _ => return Err(conflict()),
                }
            }
            fs::rename(&stage.0, &path)?;
        }
        self.sync_dirs(&path)?;
        Ok(version)
    }
}

/// Held until dropped or the process exits. Rooted mounts require exclusive
/// control of the directory tree, including the lifetime of the locked inode.
#[must_use = "dropping the guard releases the prefix lock"]
#[derive(Debug)]
pub struct FileLock {
    _directory: File,
}

#[async_trait::async_trait]
impl FileSystem for LocalFileSystem {
    fn try_lock(&self, prefix: &str) -> std::io::Result<FileLock> {
        let dir = self.path(prefix)?;
        fs::create_dir_all(&dir)?;
        // Lock the directory itself. Its inode is stable across publication
        // and deletion of child objects, and unrelated prefixes never collide.
        let file = File::open(dir)?;
        file.try_lock()?;
        Ok(FileLock { _directory: file })
    }

    fn capabilities(&self) -> FsCapabilities {
        self.capabilities()
    }
    fn open(&self, path: &str, opts: FileOpenOptions) -> Result<Arc<FileHandle>, BrewError> {
        self.open(path, opts)
    }

    async fn rename(&self, from: &str, to: &str) -> std::io::Result<()> {
        self.metrics
            .measure(Op::Rename, |_| 0, async {
                if !self
                    .capabilities()
                    .contains(FsCapabilities::ATOMIC_RENAME.union(FsCapabilities::WRITE))
                {
                    return Err(ErrorKind::Unsupported.into());
                }
                let resolve = |s: &str| resolve_local_path(s).map_err(|_| ErrorKind::InvalidInput);
                fs::rename(resolve(from)?, resolve(to)?)
            })
            .await
    }

    async fn overwrite(&self, k: &str, data: &[u8]) -> std::io::Result<String> {
        self.metrics
            .measure(Op::Overwrite, |_| data.len(), async {
                self.publish(k, crate::Publish::Overwrite, data)
            })
            .await
    }
    async fn put_immutable(&self, k: &str, data: &[u8]) -> std::io::Result<String> {
        self.metrics
            .measure(Op::Put, |_| data.len(), async {
                self.publish(k, crate::Publish::Create, data)
            })
            .await
    }
    async fn compare_and_swap(&self, k: &str, v: &str, data: &[u8]) -> std::io::Result<String> {
        self.metrics
            .measure(Op::Cas, |_| data.len(), async {
                self.publish(k, crate::Publish::Update(v), data)
            })
            .await
    }
    async fn get_if_changed(&self, k: &str, v: Option<&str>) -> std::io::Result<Option<Object>> {
        self.metrics
            .measure(
                Op::Get,
                |o: &Option<Object>| o.as_ref().map_or(0, |o| o.bytes.len()),
                async {
                    let path = self.path(k)?;
                    let mut f = File::open(&path)?;
                    let meta = meta(&f)?;
                    if v == Some(&meta.version) {
                        return Ok(None);
                    }
                    // A previous process may have died between publication and directory sync.
                    f.sync_all()?;
                    self.sync_dirs(&path)?;
                    let mut bytes = Vec::new();
                    f.read_to_end(&mut bytes)?;
                    Ok(Some(Object { meta, bytes }))
                },
            )
            .await
    }
    async fn metadata(&self, k: &str) -> std::io::Result<ObjectMeta> {
        self.metrics
            .measure(Op::Head, |_| 0, async { meta(&File::open(self.path(k)?)?) })
            .await
    }
    async fn get_range(&self, k: &str, r: Range<u64>) -> std::io::Result<Object> {
        self.metrics
            .measure(Op::RangeRead, |o: &Object| o.bytes.len(), async {
                let mut f = File::open(self.path(k)?)?;
                let meta = meta(&f)?;
                let mut bytes = vec![0; range_len(&(r.start..r.end.min(meta.size)))?];
                f.seek(SeekFrom::Start(r.start))?;
                f.read_exact(&mut bytes)?;
                Ok(Object { meta, bytes })
            })
            .await
    }
    async fn read_range_into(&self, k: &str, r: Range<u64>, dst: &mut [u8]) -> std::io::Result<()> {
        let len = dst.len();
        self.metrics
            .measure(Op::RangeRead, |_| len, async {
                if range_len(&r)? != dst.len() {
                    return Err(ErrorKind::InvalidInput.into());
                }
                let mut f = File::open(self.path(k)?)?;
                if r.end > f.metadata()?.len() {
                    return Err(ErrorKind::UnexpectedEof.into());
                }
                f.seek(SeekFrom::Start(r.start))?;
                f.read_exact(dst)
            })
            .await
    }
    async fn list(&self, dir: &str) -> std::io::Result<Vec<String>> {
        self.metrics
            .measure(Op::List, |_| 0, async {
                let mut todo = vec![if dir.is_empty() {
                    self.root()?.to_owned()
                } else {
                    self.path(dir)?
                }];
                let mut keys = vec![];
                while let Some(path) = todo.pop() {
                    let entries = match fs::read_dir(path) {
                        Err(e) if e.kind() == ErrorKind::NotFound => continue,
                        r => r?,
                    };
                    for entry in entries {
                        let entry = entry?;
                        if entry.file_name() == ".brew-fs" {
                            continue;
                        }
                        let ty = entry.file_type()?;
                        if ty.is_dir() {
                            todo.push(entry.path())
                        } else if ty.is_file() {
                            let path = entry.path();
                            keys.push(
                                path.strip_prefix(self.root()?)
                                    .unwrap()
                                    .to_str()
                                    .ok_or(ErrorKind::InvalidData)?
                                    .to_owned(),
                            );
                        }
                    }
                }
                keys.sort();
                Ok(keys)
            })
            .await
    }
    async fn delete(&self, k: &str) -> std::io::Result<()> {
        self.metrics
            .measure(Op::Delete, |_| 0, async {
                let path = self.path(k)?;
                if !path.try_exists()? {
                    return Ok(());
                }
                let _guard = publication_lock(&path)?;
                match fs::remove_file(&path) {
                    Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
                    Err(e) => Err(e),
                    Ok(()) => self.sync_dirs(&path),
                }
            })
            .await
    }
}
