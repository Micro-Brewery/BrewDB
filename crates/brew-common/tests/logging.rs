use std::cell::Cell;
use std::io::{self, Write};
use std::sync::{Arc, Barrier, mpsc};
use std::thread;
use std::time::Duration;

use brew_common::logging::{LogConfig, LogQueueConfig, Logger, set_task_reader};
use brew_common::{
    ConfigOptions, ConfigSource, MetricValue, MetricsRegistry, QueryId, debug, error, info, trace,
    warn,
};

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
fn reader_reentry_panic_and_absent_identity() {
    let stderr = isolated("reader_reentry_panic_and_absent_identity", || {
        thread_local! {
            static CALLS: Cell<u32> = const { Cell::new(0) };
        }
        set_task_reader(Some(|| {
            let call = CALLS.get();
            CALLS.set(call + 1);
            match call {
                0 => panic!("injected identity failure"),
                1 => Some((QueryId::nil(), Some(42))),
                _ => {
                    warn!("nested");
                    Some((QueryId::new_v7(), Some(7)))
                }
            }
        }));
        debug!("filtered");
        assert_eq!(CALLS.get(), 0);
        warn!("failed");
        warn!("nil");
        warn!("restored");
        set_task_reader(None);
        warn!("removed");
        assert_eq!(CALLS.get(), 3);
    });
    if std::env::var_os("BREW_LOG_TEST_CHILD").is_none() {
        let lines: Vec<_> = stderr
            .lines()
            .filter(|line| line.contains(" WARN "))
            .collect();
        assert_eq!(lines.len(), 5, "{stderr}");
        for (i, line) in lines.iter().enumerate() {
            assert_eq!(line.contains("query_id="), i == 3);
            assert_eq!(line.contains("task_id="), i == 3);
        }
        assert!(lines[2].contains("nested"));
        assert!(lines[3].contains("restored") && lines[3].contains("task_id=7"));
    }
}

#[test]
fn filtering_and_json() {
    let stderr = isolated("filtering_and_json", || {
        let mut opts = options();
        opts.set("log.filter", "io=trace,io::quiet=off").unwrap();
        let mut registry = MetricsRegistry::new();
        assert!(Logger::start(&ConfigOptions::new(), &mut registry, io::sink()).is_err());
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
        assert!(Logger::start(&opts, &mut conflict, io::sink()).is_err());
        assert_eq!(conflict.descriptors().count(), 1);
        let path = std::env::temp_dir().join(format!("brew-log-{}", QueryId::new_v7()));
        let output = std::fs::File::create(&path).unwrap();
        warn!({ password: "private" }, "before-start");
        let logger = Logger::start(&opts, &mut registry, output).unwrap();
        assert!(Logger::start(&opts, &mut registry, io::sink()).is_err());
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
        info!("default target");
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
        let logger = Logger::start(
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
        let closing = thread::spawn(move || logger.shutdown());
        resume.send(()).unwrap();
        closing.join().unwrap().unwrap();
        barrier.wait();
        late.join().unwrap();
        assert_eq!(
            metrics(&registry),
            [Counter(3), Counter(3998), Counter(0), Gauge(0), Gauge(2)]
        );
    });
}

struct Broken(usize);
impl Write for Broken {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        error!("recursive");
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
        let logger = Logger::start(&options(), &mut registry, Broken(0)).unwrap();
        warn!("write failed");
        error!("writer unwound");
        info!("recovered");
        assert!(logger.shutdown().is_err());
        assert_eq!(
            metrics(&registry),
            [Counter(1), Counter(0), Counter(3), Gauge(0), Gauge(4096)]
        );
    });
    if std::env::var_os("BREW_LOG_TEST_CHILD").is_none() {
        assert!(stderr.contains("write failed") && stderr.contains("writer unwound"));
        assert!(!stderr.contains("recursive") && !stderr.contains("private"));
    }
}
