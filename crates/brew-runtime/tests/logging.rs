use std::sync::{Arc, mpsc};
use std::thread;
use std::time::Duration;

use brew_common::logging::{LogConfig, LogContext, Logger};
use brew_common::{ConfigOptions, DatabaseId, MetricsRegistry, QueryId, info};
use brew_runtime::{
    FileId, FileIdentity, FileOpenOptions, FileSystem, FsCapabilities, RunnableTask, TaskPriority,
    WorkerLease, WorkerPool, WorkerPoolConfig,
};

struct Migrating {
    context: LogContext,
    observed: mpsc::Sender<(thread::ThreadId, Option<LogContext>)>,
}

impl RunnableTask for Migrating {
    fn query_id(&self) -> QueryId {
        self.context.query_id
    }
    fn log_context(&self) -> LogContext {
        self.context
    }
    fn priority(&self) -> TaskPriority {
        TaskPriority::Interactive
    }

    fn run_slice(&self, _: &WorkerLease) {
        info!(event_code: "SLICE", { count: 1 }, "migrated\nslice");
        self.observed
            .send((thread::current().id(), LogContext::current()))
            .unwrap();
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
    let context = LogContext {
        query_id: QueryId::new_v7(),
        task_id: Some(42),
    };
    let (observed, rx) = mpsc::channel();
    let task = Arc::new(Migrating { context, observed });
    first.submit(task.clone()).unwrap();
    first.shutdown_graceful();
    second.submit(task).unwrap();
    let (a, ctx_a) = rx.recv_timeout(Duration::from_secs(5)).unwrap();
    let (b, ctx_b) = rx.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_ne!(a, b);
    assert_eq!((ctx_a, ctx_b), (Some(context), Some(context)));

    let failed = QueryId::new_v7();
    second
        .submit_fn(failed, TaskPriority::Interactive, |_| {
            panic!("private payload")
        })
        .unwrap();
    let next = QueryId::new_v7();
    second
        .submit_fn(next, TaskPriority::Interactive, move |_| {
            assert_eq!(
                LogContext::current(),
                Some(LogContext {
                    query_id: next,
                    task_id: None
                })
            );
            info!("next");
        })
        .unwrap();
    second.shutdown_graceful();
    assert_eq!(second.metrics_snapshot().panics_total, 1);
    assert_eq!(LogContext::current(), None);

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
    assert_eq!(lines.len(), 5, "{text}");
    for line in &lines[..2] {
        assert!(line.contains(&format!(
            "query_id=\"{}\" task_id=42 message=\"migrated\\nslice\" count=1",
            context.query_id
        )));
    }
    assert!(lines[2].contains("WORKER_TASK_PANIC") && lines[2].contains(&failed.to_string()));
    assert!(lines[3].contains(&next.to_string()) && !lines[3].contains("task_id"));
    assert!(lines[4].contains("DIRECT_IO_FALLBACK") && !lines[4].contains("query_id"));
    assert!(!text.contains("private"));
}
