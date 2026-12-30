//! Process-wide logging interface. Import macros at module scope, e.g.
//! `use brew_common::info;`. Only pass safe messages and static identifiers.
//! ```
//! use brew_common::info;
//! info!(target: "example", event_code: "STARTED", { workers: 2 }, "ready in {} ms", 10);
//! ```
mod macros;
use crate::{BrewError, BrewResult};
use std::borrow::Cow;
use std::io::{self, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, TryLockError};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    Off,
    Error,
    Warn,
    Info,
    Debug,
    Trace,
}

impl Level {
    pub fn name(self) -> &'static str {
        match self {
            Self::Off => "OFF",
            Self::Error => "ERROR",
            Self::Warn => "WARN",
            Self::Info => "INFO",
            Self::Debug => "DEBUG",
            Self::Trace => "TRACE",
        }
    }
}

#[derive(Debug)]
pub enum LogValue {
    Text(String),
    Signed(i64),
    Unsigned(u64),
    Float(f64),
    Bool(bool),
}

macro_rules! values {
    ($variant:ident, $($ty:ty),+) => {$(
        impl From<$ty> for LogValue {
            fn from(value: $ty) -> Self {
                Self::$variant(value.into())
            }
        }
    )+};
}
values!(Text, String, &str, &String);
values!(Signed, i8, i16, i32, i64);
values!(Unsigned, u8, u16, u32, u64);
values!(Float, f32, f64);
values!(Bool, bool);

impl From<usize> for LogValue {
    fn from(value: usize) -> Self {
        Self::Unsigned(value as u64)
    }
}

#[derive(Debug)]
pub struct LogField(pub &'static str, pub LogValue);

#[derive(Debug)]
pub struct LogRecord {
    pub level: Level,
    pub target: &'static str,
    pub event_code: Option<&'static str>,
    pub message: Cow<'static, str>,
    pub fields: Vec<LogField>,
}

impl LogRecord {
    #[doc(hidden)]
    #[inline]
    pub fn message(args: std::fmt::Arguments<'_>) -> Cow<'static, str> {
        match args.as_str() {
            Some(text) => Cow::Borrowed(text),
            None => Cow::Owned(std::fmt::format(args)),
        }
    }
}

/// Static metadata for one macro expansion. A logger may permanently
/// reject a site only when no future call on any thread can be enabled.
#[derive(Debug)]
pub struct LogSite {
    pub level: Level,
    pub target: &'static str,
    disabled: AtomicBool,
}

impl LogSite {
    #[doc(hidden)]
    pub const fn new(level: Level, target: &'static str) -> Self {
        Self {
            level,
            target,
            disabled: AtomicBool::new(false),
        }
    }

    pub fn disable(&self) {
        self.disabled.store(true, Ordering::Relaxed);
    }
}

/// Macros call `enabled` once before constructing a record. The selected
/// logger takes ownership of accepted records without a second filter.
pub trait Logger: Send + Sync {
    fn enabled(&self, site: &LogSite) -> bool;
    fn log(&self, record: LogRecord);
    fn flush(&self) -> io::Result<()>;
}

struct Global {
    max_level: Level,
    logger: Arc<dyn Logger>,
}
static GLOBAL: OnceLock<Global> = OnceLock::new();

/// Reserve the single registration while fallible initialization runs.
/// Dropping an unpublished reservation permits a retry.
#[derive(Debug)]
pub struct LoggerRegistration(MutexGuard<'static, ()>);

impl LoggerRegistration {
    pub fn acquire() -> BrewResult<Self> {
        static START: Mutex<()> = Mutex::new(());
        let guard = match START.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::Poisoned(err)) => err.into_inner(),
            Err(TryLockError::WouldBlock) => {
                return Err(BrewError::already_exists("logger registration in progress"));
            }
        };
        if GLOBAL.get().is_some() {
            return Err(BrewError::already_exists("logger already installed"));
        }
        Ok(Self(guard))
    }
    /// The ceiling must include every target override supported by this logger.
    pub fn install(self, logger: Arc<dyn Logger>, max_level: Level) {
        assert!(GLOBAL.set(Global { max_level, logger }).is_ok());
        drop(self.0);
    }
}

/// Flush the installed logger, or stderr before registration.
pub fn flush() -> io::Result<()> {
    match GLOBAL.get() {
        Some(g) => g.logger.flush(),
        None => io::stderr().flush(),
    }
}

#[doc(hidden)]
pub struct Enabled(Option<&'static dyn Logger>);

#[doc(hidden)]
#[inline]
pub fn enabled(site: &LogSite) -> Option<Enabled> {
    if site.disabled.load(Ordering::Relaxed) {
        return None;
    }
    let level = site.level;
    let Some(g) = GLOBAL.get() else {
        return (level <= Level::Warn).then_some(Enabled(None));
    };
    if level > g.max_level {
        site.disable();
        return None;
    }
    let logger = g.logger.as_ref();
    logger.enabled(site).then_some(Enabled(Some(logger)))
}

impl std::fmt::Debug for Enabled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Enabled").finish_non_exhaustive()
    }
}

impl Enabled {
    #[inline]
    pub fn log(self, record: LogRecord) {
        if let Some(logger) = self.0 {
            logger.log(record);
        } else {
            emergency(record);
        }
    }
}

// No structured values before installation. Debug escaping keeps one line.
#[cold]
fn emergency(record: LogRecord) {
    let _ = writeln!(
        io::stderr(),
        "{} target={:?} event_code={:?} message={:?}",
        record.level.name(),
        record.target,
        record.event_code.unwrap_or_default(),
        record.message
    );
}
