//! Process diagnostics. Start once before Runtime, shut down after the last worker.
//!
//! ```
//! use brew_common::{ConfigOptions, MetricsRegistry, info};
//! use brew_runtime::logging::{LogConfig,RuntimeLogger};
//! let mut options = ConfigOptions::new();
//! LogConfig::register(&mut options)?;
//! let mut registry = MetricsRegistry::new();
//! let logger = RuntimeLogger::start(&options, &mut registry, std::io::stderr())?;
//! info!(target: "example", event_code: "STARTED", { workers: 2 }, "ready in {} ms", 10);
//! logger.shutdown()?;
//! # Ok::<(), brew_common::BrewError>(())
//! ```
//! Use only safe message arguments and static identifiers. Never log in an
//! allocator, under a component lock, or from the output implementation.

mod config;

mod record;

use brew_common::logging::{Level, LogRecord, LogSite, Logger, LoggerRegistration};
use std::io::{self, Write};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, TrySendError, sync_channel};
use std::sync::{Arc, RwLock};
use std::thread::{self, JoinHandle};

use brew_common::{
    BrewError, BrewResult, ConfigExtension, ConfigOptions, MetricDescriptor, MetricKind,
    MetricUnit, MetricValue, MetricsRegistry,
};
use config::Filter;
pub use config::{LogConfig, LogQueueConfig};
use record::Record;

#[derive(Debug, Default)]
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

enum Command {
    Write(Record),
    Flush(std::sync::mpsc::Sender<io::Result<()>>),
}

/// The sole process logging backend. The service owns the returned guard.
#[derive(Debug)]
pub struct RuntimeLogger {
    writer_id: thread::ThreadId,
    filter: Filter,
    accepting: AtomicBool,
    sender: RwLock<Option<SyncSender<Command>>>,
    stats: Arc<Stats>,
}

/// Shutdown stops admission, drains the channel and joins the writer.
#[must_use = "keep the guard alive until all workers have exited"]
#[derive(Debug)]
pub struct LoggerGuard {
    logger: Arc<RuntimeLogger>,
    writer: Option<JoinHandle<io::Result<()>>>,
}

impl RuntimeLogger {
    pub fn start(
        options: &ConfigOptions,
        registry: &mut MetricsRegistry,
        output: impl Write + Send + 'static,
    ) -> BrewResult<LoggerGuard> {
        let registration = LoggerRegistration::acquire()?;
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
            .spawn(move || drain(receiver, output, json, &counters))?;
        if let Err(error) = stats.register(registry) {
            drop(sender);
            let _ = writer.join();
            return Err(error);
        }
        let ceiling = filter.max_level().max(Level::Warn);
        let logger = Arc::new(Self {
            writer_id: writer.thread().id(),
            filter,
            accepting: AtomicBool::new(true),
            sender: RwLock::new(Some(sender)),
            stats,
        });
        registration.install(logger.clone(), ceiling);
        Ok(LoggerGuard {
            logger,
            writer: Some(writer),
        })
    }
}

impl LoggerGuard {
    pub fn shutdown(mut self) -> BrewResult<()> {
        self.close()
    }

    fn close(&mut self) -> BrewResult<()> {
        if let Some(writer) = self.writer.take() {
            let process = &self.logger;
            process.accepting.store(false, Ordering::Release);
            // Wait for active sends, disconnect and join outside the lock.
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

impl Drop for LoggerGuard {
    fn drop(&mut self) {
        let _ = self.close();
    }
}

impl Logger for RuntimeLogger {
    fn enabled(&self, site: &LogSite) -> bool {
        if !self.accepting.load(Ordering::Acquire) {
            return site.level <= Level::Warn && thread::current().id() != self.writer_id;
        }
        if !self.filter.allows(site.level, site.target) {
            // A frozen rejection is permanent except for emergency output.
            if site.level > Level::Warn {
                site.disable();
            }
            return false;
        }
        if thread::current().id() == self.writer_id {
            return false;
        }
        // Reject a saturated queue before evaluating user fields. The send
        // still reserves a slot because other producers can win this race.
        if self.stats.depth.load(Ordering::Relaxed) >= self.stats.capacity {
            self.stats.dropped.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        true
    }

    fn log(&self, event: LogRecord) {
        let record = Record::capture(event);
        let sender = self.sender.read().unwrap_or_else(|e| e.into_inner());
        if let Some(tx) = sender
            .as_ref()
            .filter(|_| self.accepting.load(Ordering::Acquire))
        {
            let stats = &self.stats;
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
            let Err(error) = tx.try_send(Command::Write(record)) else {
                return;
            };
            stats.depth.fetch_sub(1, Ordering::Relaxed);
            stats.dropped.fetch_add(1, Ordering::Relaxed);
            drop(sender);
            if let TrySendError::Disconnected(Command::Write(record)) = error {
                fallback(&record);
            }
            return;
        }
        drop(sender);
        fallback(&record);
    }

    fn flush(&self) -> io::Result<()> {
        if thread::current().id() == self.writer_id {
            return Err(io::Error::other("cannot flush from the writer"));
        }
        let stopped = || io::Error::new(io::ErrorKind::BrokenPipe, "logger stopped");
        // Explicit flush is a blocking FIFO fence. Only this cold path clones
        // the sender and never holds the lifecycle lock during a blocking send.
        let tx = self
            .sender
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
            .ok_or_else(stopped)?;
        let (reply, wait) = std::sync::mpsc::channel();
        tx.send(Command::Flush(reply)).map_err(|_| stopped())?;
        drop(tx);
        wait.recv().map_err(|_| stopped())?
    }
}

fn fallback(record: &Record) {
    if record.event.level <= Level::Warn {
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
    receiver: Receiver<Command>,
    mut output: impl Write,
    json: bool,
    stats: &Stats,
) -> io::Result<()> {
    let mut line = String::new();
    let mut result = Ok(());
    for command in receiver {
        let record = match command {
            Command::Write(record) => record,
            Command::Flush(reply) => {
                let flushed = write_checked(|| output.flush());
                if flushed.is_err() {
                    stats.errors.fetch_add(1, Ordering::Relaxed);
                    result = Err(io::Error::other("log flush failed"));
                }
                let _ = reply.send(flushed);
                continue;
            }
        };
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
