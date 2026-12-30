//! Process diagnostics. Start once before Runtime, shut down after the last worker.
//!
//! ```
//! use brew_common::{ConfigOptions, MetricsRegistry, info, logging::{LogConfig, Logger}};
//! let mut options = ConfigOptions::new();
//! LogConfig::register(&mut options)?;
//! let mut registry = MetricsRegistry::new();
//! let logger = Logger::start(&options, &mut registry, std::io::stderr())?;
//! info!(target: "example", event_code: "STARTED", { workers: 2 }, "ready in {} ms", 10);
//! logger.shutdown()?;
//! # Ok::<(), brew_common::BrewError>(())
//! ```
//! Use only safe message arguments and static identifiers. Never log in an
//! allocator, under a component lock, or from the output implementation.

mod config;
mod macros;
mod record;

use std::cell::Cell;
use std::io::{self, Write};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, TrySendError, sync_channel};
use std::sync::{Arc, Mutex, OnceLock, RwLock};
use std::thread::{self, JoinHandle};
use std::time::SystemTime;

use crate::{
    BrewError, BrewResult, ConfigExtension, ConfigOptions, MetricDescriptor, MetricKind,
    MetricUnit, MetricValue, MetricsRegistry, QueryId,
};
use config::Filter;
pub use config::{Level, LogConfig, LogQueueConfig};
use record::Record;
pub use record::{Field, Value};

thread_local! {
    static CONTEXT: Cell<Option<LogContext>> = const { Cell::new(None) };
    static IN_WRITER: Cell<bool> = const { Cell::new(false) };
}

/// Owned by the task. Only the currently executing slice is thread-local.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LogContext {
    pub query_id: QueryId,
    pub task_id: Option<usize>,
}

impl LogContext {
    pub fn current() -> Option<Self> {
        CONTEXT.get()
    }

    pub fn scope<T>(self, run: impl FnOnce() -> T) -> T {
        struct Restore(Option<LogContext>);
        impl Drop for Restore {
            fn drop(&mut self) {
                CONTEXT.set(self.0);
            }
        }
        let _restore = Restore(CONTEXT.replace(Some(self)));
        run()
    }
}

#[derive(Default)]
struct Stats {
    written: AtomicU64,
    dropped: AtomicU64,
    errors: AtomicU64,
    depth: AtomicUsize,
    capacity: usize,
}

impl Stats {
    fn register(self: &Arc<Self>, registry: &mut MetricsRegistry) -> BrewResult<()> {
        use MetricKind::{Counter, Gauge};
        let metric = |name, help, kind| MetricDescriptor::new(name, help, kind, MetricUnit::Count);
        let stats = self.clone();
        registry.register_batch(
            vec![
                metric(
                    "log.written_total",
                    "Records written to configured output",
                    Counter,
                ),
                metric(
                    "log.dropped_total",
                    "Records rejected by queue admission",
                    Counter,
                ),
                metric(
                    "log.write_errors_total",
                    "Output write and flush failures",
                    Counter,
                ),
                metric(
                    "log.queue.depth",
                    "Queued records including producer reservations",
                    Gauge,
                ),
                metric("log.queue.capacity", "Maximum queued records", Gauge),
            ],
            move || {
                Some(vec![
                    MetricValue::Counter(stats.written.load(Ordering::Relaxed)),
                    MetricValue::Counter(stats.dropped.load(Ordering::Relaxed)),
                    MetricValue::Counter(stats.errors.load(Ordering::Relaxed)),
                    MetricValue::Gauge(stats.depth.load(Ordering::Relaxed) as i128),
                    MetricValue::Gauge(stats.capacity as i128),
                ])
            },
        )
    }
}

struct Process {
    filter: Filter,
    accepting: AtomicBool,
    sender: RwLock<Option<SyncSender<Record>>>,
    stats: Arc<Stats>,
}

static PROCESS: OnceLock<Process> = OnceLock::new();
static START: Mutex<()> = Mutex::new(());

/// Exclusive owner of the process writer. Explicit shutdown reports output errors.
#[derive(Debug)]
pub struct Logger {
    writer: Option<JoinHandle<io::Result<()>>>,
}

impl Logger {
    pub fn start(
        options: &ConfigOptions,
        registry: &mut MetricsRegistry,
        output: impl Write + Send + 'static,
    ) -> BrewResult<Self> {
        let _start = START.lock().unwrap_or_else(|e| e.into_inner());
        if PROCESS.get().is_some() {
            return Err(BrewError::already_exists(
                "process logger already initialized",
            ));
        }
        let missing = || BrewError::invalid_input("register LogConfig before starting logger");
        let cfg = options.extension::<LogConfig>().ok_or_else(missing)?;
        let queue = options.extension::<LogQueueConfig>().ok_or_else(missing)?;
        queue.validate()?;
        let filter = Filter::parse(cfg)?;
        let json = cfg.format == "json";
        let stats = Arc::new(Stats {
            capacity: queue.capacity,
            ..Stats::default()
        });
        let (sender, receiver) = sync_channel(queue.capacity);
        let counters = stats.clone();
        let writer = thread::Builder::new()
            .name("brew-log".into())
            .spawn(move || {
                IN_WRITER.set(true);
                drain(receiver, output, json, &counters)
            })?;
        if let Err(error) = stats.register(registry) {
            drop(sender);
            let _ = writer.join();
            return Err(error);
        }
        // START serializes all publication, including the registration above.
        assert!(
            PROCESS
                .set(Process {
                    filter,
                    accepting: AtomicBool::new(true),
                    sender: RwLock::new(Some(sender)),
                    stats,
                })
                .is_ok()
        );
        Ok(Self {
            writer: Some(writer),
        })
    }

    pub fn shutdown(mut self) -> BrewResult<()> {
        self.close()
    }

    fn close(&mut self) -> BrewResult<()> {
        if let Some(writer) = self.writer.take() {
            let process = PROCESS.get().expect("published before returning Logger");
            process.accepting.store(false, Ordering::Release);
            // No sender clones escape the read side. Disconnect only after
            // all in-flight try_send calls finish, then join outside the lock.
            process
                .sender
                .write()
                .unwrap_or_else(|e| e.into_inner())
                .take();
            writer
                .join()
                .map_err(|_| BrewError::internal("log writer panicked"))??;
        }
        Ok(())
    }
}

impl Drop for Logger {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

#[doc(hidden)]
#[inline]
pub fn enabled(level: Level, target: &str) -> bool {
    let allowed = match PROCESS.get() {
        Some(p) if p.accepting.load(Ordering::Acquire) => p.filter.allows(level, target),
        _ => level <= Level::Warn,
    };
    allowed && !IN_WRITER.get()
}

#[doc(hidden)]
pub fn emit(
    level: Level,
    target: &'static str,
    event_code: Option<&'static str>,
    fields: Vec<Field>,
    message: String,
) {
    let record = Record {
        time: SystemTime::now(),
        level,
        target,
        event_code,
        fields,
        message,
        context: LogContext::current(),
    };
    if let Some(process) = PROCESS.get() {
        let sender = process.sender.read().unwrap_or_else(|e| e.into_inner());
        if let Some(tx) = sender
            .as_ref()
            .filter(|_| process.accepting.load(Ordering::Acquire))
        {
            let stats = &process.stats;
            // Reserve before publication so receive cannot underflow depth.
            if stats
                .depth
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |d| {
                    (d < stats.capacity).then_some(d + 1)
                })
                .is_err()
            {
                stats.dropped.fetch_add(1, Ordering::Relaxed);
                return;
            }
            let Err(error) = tx.try_send(record) else {
                return;
            };
            stats.depth.fetch_sub(1, Ordering::Relaxed);
            stats.dropped.fetch_add(1, Ordering::Relaxed);
            drop(sender);
            if let TrySendError::Disconnected(record) = error {
                fallback(&record);
            }
            return;
        }
    }
    fallback(&record);
}

fn fallback(record: &Record) {
    if record.level <= Level::Warn {
        let mut line = String::new();
        record.render(false, &mut line);
        let _ = io::stderr().write_all(line.as_bytes());
    }
}

fn write_checked(write: impl FnOnce() -> io::Result<()>) -> io::Result<()> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(write))
        .unwrap_or_else(|_| Err(io::Error::other("log output panicked")))
}

fn drain(
    receiver: Receiver<Record>,
    mut output: impl Write,
    json: bool,
    stats: &Stats,
) -> io::Result<()> {
    let mut line = String::new();
    let mut result = Ok(());
    for record in receiver {
        stats.depth.fetch_sub(1, Ordering::Relaxed);
        record.render(json, &mut line);
        if let Err(error) = write_checked(|| output.write_all(line.as_bytes())) {
            stats.errors.fetch_add(1, Ordering::Relaxed);
            fallback(&record);
            result = Err(error);
        } else {
            stats.written.fetch_add(1, Ordering::Relaxed);
        }
    }
    if let Err(error) = write_checked(|| output.flush()) {
        stats.errors.fetch_add(1, Ordering::Relaxed);
        return Err(error);
    }
    result
}
