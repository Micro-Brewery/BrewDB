//! Exercise real dispatch, failure isolation and delayed output in both encodings.
use std::io::{self, Write};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU32, Ordering},
    mpsc,
};
use std::thread;
use std::time::Duration;

use brew_common::{ConfigOptions, DatabaseId, MetricValue, MetricsRegistry, QueryId, debug, info};
use brew_filesystem::{FileId, FileIdentity, FsCapabilities, LocalFileSystem};
use brew_runtime::current_thread::{CurrentThread, TaskId, ThreadStatus, WorkerId};
use brew_runtime::logging::{LogConfig, RuntimeLogger};
use brew_runtime::{
    IoManager, IoManagerConfig, IoPriority, MemoryManager, RunnableTask, TaskPriority, WorkerLease,
    WorkerPool, WorkerPoolConfig,
};

const TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Case {
    Normal,
    Silent,
    Nil,
    Unnumbered,
    QueryPanic,
    TaskPanic,
    RunPanic,
    AfterPanic,
    DropPanic,
    Both,
}

#[derive(Default, Debug)]
struct Observations {
    queries: usize,
    numbers: usize,
    args: usize,
    run: Option<ThreadStatus>,
    after: Option<ThreadStatus>,
    dropped: Option<ThreadStatus>,
}

struct Probe {
    query: QueryId,
    number: usize,
    case: Case,
    slot: Arc<AtomicU32>,
    seen: Arc<Mutex<Observations>>,
}

impl RunnableTask for Probe {
    fn priority(&self) -> TaskPriority {
        TaskPriority::Background
    }
    fn query_id(&self) -> QueryId {
        self.seen.lock().unwrap().queries += 1;
        if self.case == Case::QueryPanic {
            info!("query lookup");
            panic!("private payload")
        }
        self.query
    }
    fn task_id(&self) -> Option<usize> {
        self.seen.lock().unwrap().numbers += 1;
        if self.case == Case::TaskPanic {
            info!("number lookup");
            panic!("private payload")
        }
        (self.case != Case::Unnumbered).then_some(self.number)
    }
    fn run_slice(&self, lease: &WorkerLease) {
        assert_eq!(lease.worker_id(), 0);
        assert_eq!(self.slot.load(Ordering::Acquire), 1);
        self.seen.lock().unwrap().run = Some(CurrentThread::status());
        if self.case == Case::Silent {
            return;
        }
        debug!("filtered {}", {
            self.seen.lock().unwrap().args += 1;
            1
        });
        info!("run {}", self.number);
        if matches!(self.case, Case::RunPanic | Case::Both) {
            panic!("private payload")
        }
    }
    fn after_slice(&self) {
        assert_eq!(self.slot.load(Ordering::Acquire), 0);
        self.seen.lock().unwrap().after = Some(CurrentThread::status());
        if self.case != Case::Silent {
            info!("after {}", self.number);
        }
        if self.case == Case::AfterPanic {
            panic!("private payload")
        }
    }
}

impl Drop for Probe {
    fn drop(&mut self) {
        self.seen.lock().unwrap().dropped = Some(CurrentThread::status());
        if matches!(self.case, Case::DropPanic | Case::Both) {
            info!("outside task");
            panic!("private payload")
        }
    }
}

struct Delay {
    entered: mpsc::Sender<()>,
    resume: Option<mpsc::Receiver<()>>,
    bytes: Arc<Mutex<Vec<u8>>>,
}

impl Write for Delay {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        assert_eq!(CurrentThread::status(), ThreadStatus::default());
        if let Some(wait) = self.resume.take() {
            self.entered.send(()).unwrap();
            wait.recv_timeout(TIMEOUT).unwrap();
        }
        self.bytes.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn log_from_io_completion() {
    let path = std::env::temp_dir().join(format!("private-path-{}", FileId::new_v7()));
    std::fs::write(&path, b"x").unwrap();
    let fs = LocalFileSystem::new(
        FsCapabilities::LOCAL_DEFAULT.without(FsCapabilities::DIRECT_IO),
        true,
        4096,
    )
    .unwrap();
    let id = FileIdentity::new(DatabaseId::new_v7(), FileId::new_v7(), 1);
    let open = || {
        fs.open(
            path.to_str().unwrap(),
            brew_runtime::OpenPurpose::ReadOnlyBlock.options(id),
        )
        .unwrap()
    };
    let handle = open();
    drop(open());
    assert_eq!(fs.metrics_snapshot().direct_io_fallbacks_total, 2);
    let memory = MemoryManager::new(Default::default(), usize::MAX).unwrap();
    let io = IoManager::new(
        IoManagerConfig {
            uring_enabled: false,
            posix_pool_threads: 1,
            ..Default::default()
        },
        &memory,
    )
    .unwrap();
    let (tx, rx) = mpsc::channel();
    io.submit_read_async(&handle, 0, 1, IoPriority::Normal, move |result| {
        assert_eq!(result.unwrap().as_bytes(), b"x");
        info!("io completion");
        tx.send(thread::current().id()).unwrap();
    })
    .unwrap();
    assert_ne!(rx.recv_timeout(TIMEOUT).unwrap(), thread::current().id());
    std::fs::remove_file(path).unwrap();
}

#[test]
fn delayed_dispatch_and_failures() {
    let Ok(format) = std::env::var("BREW_TEST_LOG_ENCODING") else {
        for format in ["json", "text"] {
            let child = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "delayed_dispatch_and_failures"])
                .env("BREW_TEST_LOG_ENCODING", format)
                .output()
                .unwrap();
            assert!(
                child.status.success()
                    && String::from_utf8_lossy(&child.stdout).contains("1 passed"),
                "{} {}",
                String::from_utf8_lossy(&child.stdout),
                String::from_utf8_lossy(&child.stderr)
            );
        }
        return;
    };
    let mut options = ConfigOptions::new();
    LogConfig::register(&mut options).unwrap();
    options.set("log.format", &format).unwrap();
    let (entered, wait) = mpsc::channel();
    let (release, resume) = mpsc::channel();
    let bytes = Arc::new(Mutex::new(Vec::new()));
    let mut registry = MetricsRegistry::new();
    let logger = RuntimeLogger::start(
        &options,
        &mut registry,
        Delay {
            entered,
            resume: Some(resume),
            bytes: bytes.clone(),
        },
    )
    .unwrap();
    let pool = WorkerPool::new(WorkerPoolConfig {
        threads: 1,
        ..Default::default()
    })
    .unwrap();
    pool.register_metrics(&mut registry).unwrap();
    #[cfg(feature = "keg")]
    brew_runtime::KegAllocator::register_metrics(&mut registry).unwrap();
    assert_eq!(
        registry.descriptors().any(|s| s.name.starts_with("keg.")),
        cfg!(feature = "keg")
    );
    assert!(
        registry
            .descriptors()
            .any(|s| s.name.starts_with("worker."))
    );

    use Case::*;
    let cases = [
        Normal, Normal, Silent, Nil, Unnumbered, QueryPanic, TaskPanic, RunPanic, AfterPanic,
        DropPanic, Both, Normal,
    ];
    let mut observations = Vec::new();
    for (number, case) in cases.into_iter().enumerate() {
        let query = if case == Nil {
            QueryId::nil()
        } else {
            QueryId::new_v7()
        };
        let seen = Arc::new(Mutex::new(Observations::default()));
        let slot = Arc::new(AtomicU32::new(1));
        pool.submit_with_slot(
            Arc::new(Probe {
                query,
                number,
                case,
                seen: seen.clone(),
                slot: slot.clone(),
            }),
            slot.clone(),
        )
        .unwrap();
        observations.push((query, seen, slot));
        if number == 0 {
            wait.recv_timeout(TIMEOUT).unwrap();
        }
    }
    pool.shutdown_graceful();
    let metrics = pool.metrics_snapshot();
    assert_eq!(
        (metrics.completed_total, metrics.panics_total),
        (cases.len() as u64, 4)
    );
    assert_eq!((metrics.active_workers, metrics.active_bg_workers), (0, 0));
    log_from_io_completion();
    thread::spawn(|| info!("background")).join().unwrap();
    release.send(()).unwrap();
    logger.shutdown().unwrap();
    let text = String::from_utf8(bytes.lock().unwrap().clone()).unwrap();
    let lines: Vec<_> = text.lines().collect();
    let counters = registry
        .collect()
        .unwrap()
        .samples
        .into_iter()
        .filter(|s| s.descriptor.name.starts_with("log."))
        .map(|s| s.value)
        .collect::<Vec<_>>();
    use MetricValue::{Counter, Gauge};
    assert_eq!(
        counters,
        [
            Counter(lines.len() as u64),
            Counter(0),
            Counter(0),
            Gauge(0),
            Gauge(4096)
        ]
    );
    assert!(!text.contains("private"));
    assert_eq!(text.matches("DIRECT_IO_FALLBACK").count(), 1);
    assert_eq!(text.matches("WORKER_TASK_PANIC").count(), 4);
    let json = format == "json";
    let field = |key: &str| {
        if json {
            format!("\"{key}\":")
        } else {
            format!(" {key}=")
        }
    };
    for (number, (query, seen, slot)) in observations.iter().enumerate() {
        let case = cases[number];
        let seen = seen.lock().unwrap();
        assert_eq!(slot.load(Ordering::Acquire), 0);
        assert_eq!(
            (seen.queries, seen.numbers, seen.args),
            (1, usize::from(!matches!(case, Nil | QueryPanic)), 0)
        );
        let valid = !matches!(case, Nil | QueryPanic | TaskPanic);
        let numbered = valid && case != Unnumbered;
        let status = ThreadStatus {
            query_id: valid.then_some(*query),
            task_id: numbered.then_some(TaskId(number)),
            worker_id: Some(WorkerId(0)),
        };
        assert_eq!(seen.run, Some(status));
        assert_eq!(
            seen.after,
            (!matches!(case, RunPanic | Both)).then_some(status)
        );
        assert_eq!(seen.dropped, Some(ThreadStatus::default()));
        for phase in ["run", "after"] {
            let message = format!("\"{phase} {number}\"");
            let found = lines.iter().find(|l| l.contains(&message));
            if case == Silent || (phase == "after" && seen.after.is_none()) {
                assert!(found.is_none());
                continue;
            }
            let line = found.unwrap();
            assert_eq!(line.contains(&field("query_id")), valid, "{line}");
            if valid {
                assert!(line.contains(&query.to_string()));
            }
            assert_eq!(line.contains(&field("task_id")), numbered);
            if numbered {
                assert!(line.contains(&format!("{}{number}", field("task_id"))));
            }
            assert!(line.contains(&format!("{}0", field("worker_id"))));
        }
        if matches!(case, RunPanic | AfterPanic | Both) {
            assert!(lines.iter().any(|l| l.contains("WORKER_TASK_PANIC")
                && l.contains(&query.to_string())
                && l.matches(&field("worker_id")).count() == 1));
        }
    }
    for message in [
        "query lookup",
        "number lookup",
        "outside task",
        "drop panic",
        "DIRECT_IO_FALLBACK",
        "io completion",
        "background",
    ] {
        let line = lines.iter().find(|l| l.contains(message)).unwrap();
        for key in ["query_id", "task_id", "worker_id"] {
            assert!(!line.contains(&field(key)), "{line}");
        }
    }
}

#[test]
fn stolen_task_resumes_on_other_worker_while_first_continuation_is_bound() {
    struct Child {
        query: QueryId,
        runs: AtomicU32,
        first: mpsc::Sender<ThreadStatus>,
        resumed: mpsc::Sender<()>,
        wait: Mutex<mpsc::Receiver<()>>,
        finished: mpsc::Sender<()>,
    }
    impl RunnableTask for Child {
        fn query_id(&self) -> QueryId {
            self.query
        }
        fn task_id(&self) -> Option<usize> {
            Some(17)
        }
        fn priority(&self) -> TaskPriority {
            TaskPriority::Analytical
        }
        fn run_slice(&self, lease: &WorkerLease) {
            assert_eq!(
                CurrentThread::status(),
                ThreadStatus {
                    query_id: Some(self.query),
                    task_id: Some(TaskId(17)),
                    worker_id: Some(WorkerId(lease.worker_id())),
                }
            );
        }
        fn after_slice(&self) {
            let status = CurrentThread::status();
            assert_eq!(status.query_id, Some(self.query));
            assert_eq!(status.task_id, Some(TaskId(17)));
            if self.runs.fetch_add(1, Ordering::SeqCst) == 0 {
                self.first.send(status).unwrap();
                self.wait.lock().unwrap().recv_timeout(TIMEOUT).unwrap();
                assert_eq!(CurrentThread::status(), status);
                self.finished.send(()).unwrap();
            } else {
                self.resumed.send(()).unwrap();
            }
        }
    }
    let pool = WorkerPool::new(WorkerPoolConfig {
        threads: 2,
        ..Default::default()
    })
    .unwrap();
    let (first, stolen) = mpsc::channel();
    let stolen = Mutex::new(stolen);
    let (resumed, wait) = mpsc::channel();
    let (finished, done) = mpsc::channel();
    let child = Arc::new(Child {
        query: QueryId::new_v7(),
        runs: AtomicU32::new(0),
        first,
        resumed,
        wait: Mutex::new(wait),
        finished,
    });
    let parent = QueryId::new_v7();
    pool.submit_fn(parent, TaskPriority::Interactive, move |lease| {
        // Keep the deque owner busy until a thief finishes the first slice.
        lease.spawn_local(child.clone()).unwrap();
        let first = stolen.lock().unwrap().recv_timeout(TIMEOUT).unwrap();
        assert_eq!(first.worker_id, Some(WorkerId(1 - lease.worker_id())));
        assert_eq!(
            CurrentThread::status(),
            ThreadStatus {
                query_id: Some(parent),
                task_id: None,
                worker_id: Some(WorkerId(lease.worker_id())),
            }
        );
        // Only the deque owner can now execute the continuation.
        lease.spawn_local(child.clone()).unwrap();
    })
    .unwrap();
    done.recv_timeout(TIMEOUT).unwrap();
    pool.shutdown_graceful();
    let metrics = pool.metrics_snapshot();
    assert_eq!(
        (
            metrics.completed_total,
            metrics.panics_total,
            metrics.steals_total
        ),
        (3, 0, 1)
    );
    assert_eq!(metrics.active_workers, 0);
}
