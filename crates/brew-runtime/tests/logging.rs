use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
    mpsc,
};
use std::thread;
use std::time::Duration;

use brew_common::logging::{LogConfig, Logger};
use brew_common::{ConfigOptions, DatabaseId, MetricsRegistry, QueryId, debug, info};
use brew_runtime::{
    FileId, FileIdentity, FileOpenOptions, FileSystem, FsCapabilities, RunnableTask, TaskPriority,
    WorkerLease, WorkerPool, WorkerPoolConfig,
};

struct Migrating {
    query: QueryId,
    reads: AtomicUsize,
    observed: mpsc::Sender<thread::ThreadId>,
}

impl RunnableTask for Migrating {
    fn query_id(&self) -> QueryId {
        self.reads.fetch_add(1, Ordering::Relaxed);
        self.query
    }
    fn task_id(&self) -> Option<usize> {
        Some(42)
    }
    fn priority(&self) -> TaskPriority {
        TaskPriority::Interactive
    }

    fn run_slice(&self, _: &WorkerLease) {
        debug!("disabled lookup");
        info!(event_code: "SLICE", { count: 1 }, "migrated\nslice");
        self.observed.send(thread::current().id()).unwrap();
    }

    fn after_slice(&self) {
        info!("after");
    }
}

struct PanickingDrop;

impl Drop for PanickingDrop {
    fn drop(&mut self) {
        info!("outside task");
        panic!("injected destructor panic");
    }
}

impl RunnableTask for PanickingDrop {
    fn query_id(&self) -> QueryId {
        panic!("a filtered call must not read the query ID")
    }

    fn priority(&self) -> TaskPriority {
        TaskPriority::Interactive
    }

    fn run_slice(&self, _: &WorkerLease) {
        debug!("disabled");
    }
}

#[test]
fn task_migration_panic_reuse_and_direct_io_fallback() {
    let mut options = ConfigOptions::new();
    LogConfig::register(&mut options).unwrap();
    options.set("log.format", "text").unwrap();
    let mut registry = MetricsRegistry::new();
    let path = std::env::temp_dir().join(format!("private-path-{}", FileId::new_v7()));
    let output = std::fs::File::create(&path).unwrap();
    let logger = Logger::start(&options, &mut registry, output).unwrap();
    let make_pool = || {
        WorkerPool::new(WorkerPoolConfig {
            threads: 1,
            ..Default::default()
        })
        .unwrap()
    };
    let first = make_pool();
    let second = make_pool();
    first.register_metrics(&mut registry).unwrap();
    #[cfg(feature = "keg")]
    brew_runtime::KegAllocator::register_metrics(&mut registry).unwrap();
    let snapshot = registry.collect().unwrap();
    assert_eq!(
        snapshot
            .samples
            .iter()
            .filter(|s| s.descriptor.name.starts_with("log."))
            .count(),
        5
    );
    assert!(
        snapshot
            .samples
            .iter()
            .any(|s| s.descriptor.name.starts_with("worker."))
    );
    assert_eq!(
        snapshot
            .samples
            .iter()
            .any(|s| s.descriptor.name.starts_with("keg.")),
        cfg!(feature = "keg")
    );
    let query = QueryId::new_v7();
    let (observed, rx) = mpsc::channel();
    let task = Arc::new(Migrating {
        query,
        reads: AtomicUsize::new(0),
        observed,
    });
    first.submit(task.clone()).unwrap();
    first.shutdown_graceful();
    second.submit(task.clone()).unwrap();
    let a = rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let b = rx.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_ne!(a, b);
    second.submit(Arc::new(PanickingDrop)).unwrap();

    let failed = QueryId::new_v7();
    second
        .submit_fn(failed, TaskPriority::Interactive, |_| {
            panic!("private payload")
        })
        .unwrap();
    let next = QueryId::new_v7();
    second
        .submit_fn(next, TaskPriority::Interactive, move |_| {
            info!("next");
        })
        .unwrap();
    second.shutdown_graceful();
    assert_eq!(second.metrics_snapshot().panics_total, 2);
    // Two enabled messages per execution. Neither scheduling nor disabled
    // messages may call the task's identity accessor.
    assert_eq!(task.reads.load(Ordering::Relaxed), 4);

    let fs = FileSystem::new(
        FsCapabilities::LOCAL_DEFAULT.without(FsCapabilities::DIRECT_IO),
        true,
        4096,
    )
    .unwrap();
    let id = FileIdentity::new(DatabaseId::new_v7(), FileId::new_v7(), 1);
    for _ in 0..2 {
        fs.open(path.to_str().unwrap(), FileOpenOptions::read_only_block(id))
            .unwrap();
    }
    assert_eq!(fs.metrics_snapshot().direct_io_fallbacks_total, 2);
    logger.shutdown().unwrap();
    let text = std::fs::read_to_string(&path).unwrap();
    std::fs::remove_file(path).unwrap();
    let lines: Vec<_> = text.lines().collect();
    assert_eq!(lines.len(), 9, "{text}");
    for pair in lines[..4].as_chunks::<2>().0 {
        for line in pair {
            assert!(line.contains(&format!("query_id=\"{query}\" task_id=42")));
        }
        assert!(pair[0].contains(r#"message="migrated\nslice" count=1"#));
        assert!(pair[1].contains("after"));
    }
    assert!(lines[4].contains("outside task") && !lines[4].contains("query_id"));
    assert!(lines[5].contains("drop panic") && !lines[5].contains("query_id"));
    assert!(lines[6].contains("WORKER_TASK_PANIC") && lines[6].contains(&failed.to_string()));
    assert!(lines[7].contains(&next.to_string()) && !lines[7].contains("task_id"));
    assert!(lines[8].contains("DIRECT_IO_FALLBACK") && !lines[8].contains("query_id"));
    assert!(!text.contains("private"));
}
