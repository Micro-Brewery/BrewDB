use std::cell::Cell;
use std::io::{self, Write};
use std::sync::{Arc, Barrier, mpsc};
use std::thread;
use std::time::Duration;

use brew_common::{
    ConfigOptions, ConfigSource, MetricValue, MetricsRegistry, QueryId, debug, error, info, trace,
    warn,
};
use brew_runtime::current_thread::{CurrentThread, TaskId, ThreadStatus, WorkerId};
use brew_runtime::logging::{LogConfig, LogQueueConfig, RuntimeLogger};

fn options() -> ConfigOptions {
    let mut opts = ConfigOptions::new();
    LogConfig::register(&mut opts).unwrap();
    opts
}

fn metrics(registry: &MetricsRegistry) -> Vec<MetricValue> {
    registry
        .collect()
        .unwrap()
        .samples
        .into_iter()
        .map(|s| s.value)
        .collect()
}

// The production singleton is intentionally never reset. Run lifecycle
// cases in separate processes and verify the actual emergency stderr stream.
fn isolated(name: &str, test: impl FnOnce()) -> String {
    if std::env::var_os("BREW_LOG_TEST_CHILD").is_some() {
        test();
        return String::new();
    }
    let result = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", name, "--nocapture"])
        .env("BREW_LOG_TEST_CHILD", "1")
        .output()
        .unwrap();
    assert!(result.status.success(), "{result:?}");
    assert!(String::from_utf8_lossy(&result.stdout).contains("1 passed"));
    String::from_utf8(result.stderr).unwrap()
}

#[test]
fn config_and_validation() {
    let mut opts = options();
    assert!(LogConfig::register(&mut opts).is_err());
    assert_eq!(opts.extension::<LogQueueConfig>().unwrap().capacity, 4096);
    let cfg = opts.extension::<LogConfig>().unwrap();
    assert_eq!(cfg.level, "info");
    assert_eq!(cfg.format, "json");
    for (key, value) in [
        ("log.queue.capacity", "0"),
        ("log.queue.capacity", "65537"),
        ("log.level", "high"),
        ("log.format", "xml"),
        ("log.filter", "a="),
        ("log.filter", "a=info,a=warn"),
        ("log.filter", "a::=off"),
    ] {
        assert!(opts.set(key, value).is_err());
    }
    assert!(
        opts.apply_from_source(ConfigSource::DynamicSystem, &[("log.level", "off")])
            .is_err()
    );
    assert_eq!(opts.extension::<LogConfig>().unwrap().level, "info");
    opts.set("log.queue.capacity", "65536").unwrap();
    assert_eq!(opts.extension::<LogQueueConfig>().unwrap().capacity, 65536);
}

#[test]
fn fallback_before_registration_and_after_shutdown() {
    let stderr = isolated("fallback_before_registration_and_after_shutdown", || {
        let status = ThreadStatus {
            query_id: Some(QueryId::new_v7()),
            task_id: Some(TaskId(7)),
            worker_id: Some(WorkerId(1)),
        };
        CurrentThread::scope(status, || warn!({password:"private"}, "before"));
        let logger =
            RuntimeLogger::start(&options(), &mut MetricsRegistry::new(), io::sink()).unwrap();
        logger.shutdown().unwrap();
        CurrentThread::scope(status, || warn!("after"));
        warn!("outside");
    });
    if std::env::var_os("BREW_LOG_TEST_CHILD").is_none() {
        let lines = stderr.lines().collect::<Vec<_>>();
        assert!(!stderr.contains("private"));
        assert!(lines[0].contains("before") && !lines[0].contains("_id="));
        assert!(lines[1].contains("query_id=") && lines[1].contains("task_id=7 worker_id=1"));
        assert!(!lines[2].contains("_id="));
    }
}

#[test]
fn filtering_and_json() {
    let stderr = isolated("filtering_and_json", || {
        let mut opts = options();
        opts.set("log.filter", "io=trace,io::quiet=off").unwrap();
        let mut registry = MetricsRegistry::new();
        assert!(RuntimeLogger::start(&ConfigOptions::new(), &mut registry, io::sink()).is_err());
        let mut conflict = MetricsRegistry::new();
        conflict
            .register_gauge(
                brew_common::MetricDescriptor::new(
                    "log.queue.capacity",
                    "conflict",
                    brew_common::MetricKind::Gauge,
                    brew_common::MetricUnit::Count,
                ),
                &brew_common::Gauge::default(),
            )
            .unwrap();
        assert!(RuntimeLogger::start(&opts, &mut conflict, io::sink()).is_err());
        assert_eq!(conflict.descriptors().count(), 1);
        let path = std::env::temp_dir().join(format!("brew-log-{}", QueryId::new_v7()));
        let output = std::fs::File::create(&path).unwrap();
        warn!({ password: "private" }, "before-start");
        let logger = RuntimeLogger::start(&opts, &mut registry, output).unwrap();
        assert!(RuntimeLogger::start(&opts, &mut registry, io::sink()).is_err());
        let calls = Cell::new(0);
        let argument = || {
            calls.set(calls.get() + 1);
            123
        };
        for _ in 0..10_000 {
            debug!({ field: argument() }, "{}", argument());
            error!(target: "io::quiet::nested", "{}", argument());
            trace!(target: "io_extra", "{}", argument());
        }
        assert_eq!(calls.get(), 0);
        trace!(target: "io::quietly", event_code: "READ",
            { n: 2_u64, offset: -1, ok: true, x: 0.5, bad: f64::NAN,
              auth_token: "private", sql: "private", text: "a\\\t\r\0中" },
            "got \"{}\"\n", argument());
        info!({query_id: "spoofed", task_id: "spoofed", worker_id: "spoofed"}, "default target");
        brew_common::logging::flush().unwrap();
        let flushed = std::fs::read_to_string(&path).unwrap();
        assert!(!flushed.contains("spoofed"));
        assert!(flushed.contains("default target"));
        logger.shutdown().unwrap();
        error!("after-shutdown");
        let text = std::fs::read_to_string(&path).unwrap();
        std::fs::remove_file(path).unwrap();
        assert_eq!(text.lines().count(), 2);
        assert!(text.contains(r#""level":"TRACE","target":"io::quietly","event_code":"READ","message":"got \"123\"\n","fields":{"n":2,"offset":-1,"ok":true,"x":0.5,"bad":null,"auth_token":"[REDACTED]","sql":"[REDACTED]","text":"a\\\t\r\u0000中"}}"#), "{text}");
        assert!(text.contains(&format!("\"target\":\"{}\"", module_path!())));
        assert!(!text.contains("private"));
    });
    if std::env::var_os("BREW_LOG_TEST_CHILD").is_none() {
        assert!(stderr.contains("before-start") && stderr.contains("after-shutdown"));
        assert!(!stderr.contains("private"));
    }
}

struct Slow {
    entered: mpsc::Sender<()>,
    resume: mpsc::Receiver<()>,
    calls: usize,
}

impl Write for Slow {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        assert_eq!(thread::current().name(), Some("brew-log"));
        if self.calls == 0 {
            self.entered.send(()).unwrap();
            self.resume.recv_timeout(Duration::from_secs(10)).unwrap();
        }
        self.calls += 1;
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        assert_eq!(self.calls, 3);
        Ok(())
    }
}

#[test]
fn overload_and_shutdown() {
    isolated("overload_and_shutdown", || {
        use MetricValue::{Counter, Gauge};
        let mut opts = options();
        opts.set("log.queue.capacity", "2").unwrap();
        let mut registry = MetricsRegistry::new();
        let (entered, wait) = mpsc::channel();
        let (resume, release) = mpsc::channel();
        let logger = RuntimeLogger::start(
            &opts,
            &mut registry,
            Slow {
                entered,
                resume: release,
                calls: 0,
            },
        )
        .unwrap();
        info!("in flight");
        wait.recv_timeout(Duration::from_secs(5)).unwrap();
        // Pause a producer in argument evaluation across shutdown. No lock
        // can be held there, and no sender clone can keep the writer alive.
        let barrier = Arc::new(Barrier::new(2));
        let gate = barrier.clone();
        let late = thread::spawn(move || {
            info!("late {:?}", {
                gate.wait();
                gate.wait()
            })
        });
        barrier.wait();
        thread::scope(|s| {
            for _ in 0..4 {
                s.spawn(|| {
                    for n in 0..1000 {
                        info!("burst {n}");
                    }
                });
            }
        });
        assert_eq!(
            metrics(&registry),
            [Counter(0), Counter(3998), Counter(0), Gauge(2), Gauge(2)]
        );

        let evaluated = Cell::new(false);
        info!("full {:?}", evaluated.set(true));
        assert!(!evaluated.get());
        let closing = thread::spawn(move || logger.shutdown());
        resume.send(()).unwrap();
        closing.join().unwrap().unwrap();
        barrier.wait();
        late.join().unwrap();
        assert_eq!(
            metrics(&registry),
            [Counter(3), Counter(3999), Counter(0), Gauge(0), Gauge(2)]
        );
    });
}

struct Broken(usize);
impl Write for Broken {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        error!("recursive");
        assert!(brew_common::logging::flush().is_err());
        self.0 += 1;
        match self.0 {
            1 => Err(io::Error::other("private")),
            2 => panic!("injected"),
            _ => Ok(buf.len()),
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        Err(io::Error::other("injected flush failure"))
    }
}

#[test]
fn failed_output() {
    let stderr = isolated("failed_output", || {
        use MetricValue::{Counter, Gauge};
        let mut registry = MetricsRegistry::new();
        let logger = RuntimeLogger::start(&options(), &mut registry, Broken(0)).unwrap();
        CurrentThread::scope(
            ThreadStatus {
                worker_id: Some(WorkerId(8)),
                ..Default::default()
            },
            || warn!("write failed"),
        );
        error!("writer unwound");
        info!("recovered");
        assert!(brew_common::logging::flush().is_err());
        assert!(logger.shutdown().is_err());
        assert!(brew_common::logging::flush().is_err());
        assert_eq!(
            metrics(&registry),
            [Counter(1), Counter(0), Counter(4), Gauge(0), Gauge(4096)]
        );
    });
    if std::env::var_os("BREW_LOG_TEST_CHILD").is_none() {
        assert!(stderr.contains("worker_id=8"));
        assert!(stderr.contains("write failed") && stderr.contains("writer unwound"));
        assert!(!stderr.contains("recursive") && !stderr.contains("private"));
    }
}

#[test]
fn cached_filtering_keeps_override_boundaries_and_emergency_output() {
    let stderr = isolated(
        "cached_filtering_keeps_override_boundaries_and_emergency_output",
        || {
            fn detail() {
                trace!(target: "db::scan::read", "detail");
            }
            fn suppressed() {
                warn!(target: "db::scan::quiet", "shutdown fallback");
            }
            detail();
            let mut opts = options();
            opts.set("log.level", "off").unwrap();
            opts.set("log.filter", "db=off,db::scan=trace,db::scan::quiet=off")
                .unwrap();
            let mut registry = MetricsRegistry::new();
            let logger = RuntimeLogger::start(&opts, &mut registry, io::sink()).unwrap();
            let calls = Cell::new(0);
            for _ in 0..3 {
                detail();
                suppressed();
                trace!(target:"db::scanner", "{:?}",calls.set(1));
                debug!(target:"db::scan::quiet::nested", "{:?}",calls.set(2));
                info!(target:"other", "{:?}",calls.set(3));
                trace!(target:"db::scan::quietly", "included");
            }
            logger.shutdown().unwrap();
            suppressed();
            detail();
            assert_eq!(calls.get(), 0);
            assert_eq!(metrics(&registry)[0], MetricValue::Counter(6));
        },
    );
    if std::env::var_os("BREW_LOG_TEST_CHILD").is_none() {
        assert_eq!(stderr.matches("shutdown fallback").count(), 1);
        assert!(!stderr.contains("detail"));
    }
}
