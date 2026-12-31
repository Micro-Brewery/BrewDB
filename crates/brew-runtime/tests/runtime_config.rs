//! Contract tests for `RuntimeConfig` (`runtime.*`) and `MemoryManagerConfig`.

use std::time::Duration;

use brew_common::{
    ByteSize, ConfigExtension, ConfigMutability, ConfigOptions, ConfigSource, ConfigStore,
    ErrorKind, Ratio,
};
use brew_filesystem::LocalFileSystem;
use brew_runtime::{
    BufferManagerConfig, DEFAULT_BACKGROUND_MAX_WORKERS_RATIO, DEFAULT_BUFFER_CAPACITY_BYTES,
    DEFAULT_BUFFER_MAX_QUERY_PIN_BYTES, DEFAULT_BUFFER_S3FIFO_SMALL_RATIO,
    DEFAULT_ENGINE_MEMORY_LIMIT_BYTES, DEFAULT_IO_ADMISSION_TIMEOUT_MS, DEFAULT_IO_ALIGN_BYTES,
    DEFAULT_IO_BUFFER_POOL_BYTES, DEFAULT_IO_DIRECT_ENABLED, DEFAULT_IO_MAX_CONCURRENCY,
    DEFAULT_IO_POSIX_POOL_THREADS, DEFAULT_IO_READAHEAD_WINDOW_BYTES,
    DEFAULT_IO_RESERVED_COMMIT_RATIO, DEFAULT_IO_URING_ENABLED, DEFAULT_IO_URING_ENTRIES,
    DEFAULT_MEMORY_HARD_LIMIT_RATIO, DEFAULT_MEMORY_LIMIT_RATIO, DEFAULT_MEMORY_RECLAIM_TIMEOUT_MS,
    DEFAULT_MEMORY_SOFT_LIMIT_RATIO, DEFAULT_MEMORY_SPILL_LIMIT_RATIO,
    DEFAULT_QUERY_MEMORY_LIMIT_BYTES, DEFAULT_RESERVED_HEADROOM_RATIO,
    DEFAULT_THREAD_LOCAL_SLAB_BYTES, IoManagerConfig, MAX_BUFFER_SHARDS, MIN_BUFFER_SHARDS,
    MemoryManager, MemoryManagerConfig, MemoryPressure, RuntimeConfig, WorkerPool,
    WorkerPoolConfig,
};

#[test]
fn runtime_config_registration_defaults_and_dotted_keys() {
    let mut opts = ConfigOptions::new();
    RuntimeConfig::default()
        .register(&mut opts)
        .expect("default RuntimeConfig must validate and register");

    let worker = opts.extension::<WorkerPoolConfig>().unwrap();
    let memory = opts.extension::<MemoryManagerConfig>().unwrap();
    assert!(worker.threads >= 1);
    assert!(!worker.pin_cpu_affinity);
    assert_eq!(
        worker.background_max_workers_ratio.get(),
        DEFAULT_BACKGROUND_MAX_WORKERS_RATIO
    );
    assert!(worker.allow_background_elastic_borrow);
    assert_eq!(memory.limit_ratio.get(), DEFAULT_MEMORY_LIMIT_RATIO);
    assert_eq!(
        memory.limit_bytes.as_u64(),
        DEFAULT_ENGINE_MEMORY_LIMIT_BYTES
    );
    assert_eq!(
        memory.thread_slab_bytes.as_u64(),
        DEFAULT_THREAD_LOCAL_SLAB_BYTES as u64
    );
    assert_eq!(
        memory.default_query_limit_bytes.as_u64(),
        DEFAULT_QUERY_MEMORY_LIMIT_BYTES
    );
    assert_eq!(
        memory.soft_limit_ratio.get(),
        DEFAULT_MEMORY_SOFT_LIMIT_RATIO
    );
    assert_eq!(
        memory.spill_limit_ratio.get(),
        DEFAULT_MEMORY_SPILL_LIMIT_RATIO
    );
    assert_eq!(
        memory.hard_limit_ratio.get(),
        DEFAULT_MEMORY_HARD_LIMIT_RATIO
    );
    assert!((memory.reserved_headroom_ratio() - DEFAULT_RESERVED_HEADROOM_RATIO).abs() < 1e-12);
    assert_eq!(memory.reclaim_timeout_ms, DEFAULT_MEMORY_RECLAIM_TIMEOUT_MS);
    assert_eq!(
        memory.reclaim_timeout(),
        Duration::from_millis(DEFAULT_MEMORY_RECLAIM_TIMEOUT_MS)
    );

    // Check mutability boundaries on key entries.
    assert_eq!(
        opts.entry("runtime.worker.threads").unwrap().mutability,
        ConfigMutability::StartupFrozen
    );
    assert_eq!(
        opts.entry("runtime.memory.limit_bytes").unwrap().mutability,
        ConfigMutability::StartupFrozen
    );
    assert_eq!(
        opts.entry("runtime.memory.thread_slab_bytes")
            .unwrap()
            .mutability,
        ConfigMutability::StartupFrozen
    );
    assert_eq!(
        opts.entry("runtime.worker.background_max_workers_ratio")
            .unwrap()
            .mutability,
        ConfigMutability::DynamicSystem
    );
    assert_eq!(
        opts.entry("runtime.memory.soft_limit_ratio")
            .unwrap()
            .mutability,
        ConfigMutability::DynamicSystem
    );
    assert_eq!(
        opts.entry("runtime.memory.spill_limit_ratio")
            .unwrap()
            .mutability,
        ConfigMutability::DynamicSystem
    );
    assert_eq!(
        opts.entry("runtime.memory.hard_limit_ratio")
            .unwrap()
            .mutability,
        ConfigMutability::DynamicSystem
    );
}

#[test]
fn runtime_config_env_vars_precedence_and_mutability_enforcement() {
    let mut opts = ConfigOptions::new();
    RuntimeConfig::default().register(&mut opts).unwrap();

    opts.apply_env_vars([
        ("BREWDB_RUNTIME__WORKER__THREADS", "4"),
        ("BREWDB_RUNTIME__MEMORY__LIMIT_BYTES", "2GiB"),
        ("BREWDB_RUNTIME__MEMORY__SOFT_LIMIT_RATIO", "0.70"),
        ("BREWDB_RUNTIME__MEMORY__SPILL_LIMIT_RATIO", "0.80"),
        ("BREWDB_RUNTIME__MEMORY__HARD_LIMIT_RATIO", "0.90"),
        ("UNRELATED_ENV", "ignored"),
    ])
    .expect("valid BREWDB_RUNTIME__* env vars must apply");

    let worker = opts.extension::<WorkerPoolConfig>().unwrap();
    let memory = opts.extension::<MemoryManagerConfig>().unwrap();
    assert_eq!(worker.threads, 4);
    assert_eq!(memory.limit_bytes, ByteSize::from_gib(2).unwrap());
    assert_eq!(memory.soft_limit_ratio, Ratio::new(0.70).unwrap());
    assert_eq!(memory.spill_limit_ratio, Ratio::new(0.80).unwrap());
    assert_eq!(memory.hard_limit_ratio, Ratio::new(0.90).unwrap());
    assert_eq!(
        opts.effective_source("runtime.worker.threads"),
        ConfigSource::Env
    );

    // StartupFrozen cannot be altered via DynamicSystem or Session.
    let err = opts
        .apply_from_source(
            ConfigSource::DynamicSystem,
            &[("runtime.worker.threads", "8")],
        )
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidInput);

    let err = opts
        .apply_from_source(
            ConfigSource::Session,
            &[("runtime.memory.soft_limit_ratio", "0.72")],
        )
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidInput);

    // DynamicSystem atomic update via ConfigStore succeeds on valid watermarks and rejects invalid batches with zero side effects.
    let store = ConfigStore::new(opts).unwrap();
    let updated = store
        .apply_dynamic_system(&[
            ("runtime.memory.soft_limit_ratio", "0.72"),
            ("runtime.memory.spill_limit_ratio", "0.84"),
            ("runtime.memory.hard_limit_ratio", "0.91"),
        ])
        .unwrap();
    assert_eq!(
        updated
            .extension::<MemoryManagerConfig>()
            .unwrap()
            .hard_limit_ratio,
        Ratio::new(0.91).unwrap()
    );

    // Invalid batch leaves published snapshot completely untouched.
    let err = store
        .apply_dynamic_system(&[
            ("runtime.memory.soft_limit_ratio", "0.86"),
            ("runtime.memory.spill_limit_ratio", "0.84"),
        ])
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
    assert_eq!(
        store
            .snapshot()
            .extension::<MemoryManagerConfig>()
            .unwrap()
            .soft_limit_ratio,
        Ratio::new(0.72).unwrap()
    );
}

#[test]
fn runtime_config_rejects_invalid_watermarks_threads_and_zero_limits() {
    let invalid_cases: Vec<(&str, Vec<(&str, &str)>)> = vec![
        ("zero worker threads", vec![("runtime.worker.threads", "0")]),
        (
            "zero background ratio",
            vec![("runtime.worker.background_max_workers_ratio", "0.0")],
        ),
        (
            "zero memory_limit_ratio",
            vec![("runtime.memory.limit_ratio", "0.0")],
        ),
        (
            "excessive memory_limit_ratio",
            vec![("runtime.memory.limit_ratio", "0.99")],
        ),
        (
            "zero memory_limit_bytes",
            vec![("runtime.memory.limit_bytes", "0")],
        ),
        (
            "zero slab size",
            vec![("runtime.memory.thread_slab_bytes", "0")],
        ),
        (
            "zero default query limit",
            vec![("runtime.memory.default_query_limit_bytes", "0")],
        ),
        (
            "zero reclaim timeout",
            vec![("runtime.memory.reclaim_timeout_ms", "0")],
        ),
        (
            "soft below 0.50 floor",
            vec![("runtime.memory.soft_limit_ratio", "0.49")],
        ),
        (
            "soft equals spill",
            vec![
                ("runtime.memory.soft_limit_ratio", "0.85"),
                ("runtime.memory.spill_limit_ratio", "0.85"),
            ],
        ),
        (
            "soft greater than spill",
            vec![
                ("runtime.memory.soft_limit_ratio", "0.86"),
                ("runtime.memory.spill_limit_ratio", "0.85"),
            ],
        ),
        (
            "spill equals hard",
            vec![
                ("runtime.memory.spill_limit_ratio", "0.92"),
                ("runtime.memory.hard_limit_ratio", "0.92"),
            ],
        ),
        (
            "spill greater than hard",
            vec![
                ("runtime.memory.spill_limit_ratio", "0.93"),
                ("runtime.memory.hard_limit_ratio", "0.92"),
            ],
        ),
        (
            "hard exceeds 0.95 (violates 5% min headroom)",
            vec![("runtime.memory.hard_limit_ratio", "0.96")],
        ),
    ];

    for (label, updates) in invalid_cases {
        let mut opts = ConfigOptions::new();
        RuntimeConfig::default().register(&mut opts).unwrap();
        let err = opts
            .apply_from_source(ConfigSource::Cli, &updates)
            .expect_err(&format!("case `{label}` must be rejected"));
        assert_eq!(
            err.kind(),
            ErrorKind::InvalidInput,
            "case `{label}` returned wrong error kind: {err}"
        );
    }

    // Direct struct validation checks.
    let raw = WorkerPoolConfig {
        threads: 0,
        ..WorkerPoolConfig::default()
    };
    assert_eq!(raw.validate().unwrap_err().kind(), ErrorKind::InvalidInput);

    let validate_ratios = |soft, spill, hard| {
        MemoryManagerConfig {
            soft_limit_ratio: Ratio::new(soft).unwrap(),
            spill_limit_ratio: Ratio::new(spill).unwrap(),
            hard_limit_ratio: Ratio::new(hard).unwrap(),
            ..Default::default()
        }
        .validate()
    };
    assert!(validate_ratios(0.75, 0.85, 0.92).is_ok());
    assert!(validate_ratios(0.50, 0.70, 0.95).is_ok());
    assert!(validate_ratios(0.49, 0.70, 0.92).is_err());
    assert!(validate_ratios(0.80, 0.80, 0.92).is_err());
    assert!(validate_ratios(0.75, 0.92, 0.92).is_err());
    assert!(validate_ratios(0.75, 0.85, 0.96).is_err());
}

#[test]
fn memory_watermarks_byte_thresholds_and_pressure_boundaries() {
    let wm = MemoryManagerConfig::default();
    let limit = 10_000;
    assert_eq!(wm.soft_limit_bytes(limit), 7_500);
    assert_eq!(wm.spill_limit_bytes(limit), 8_500);
    assert_eq!(wm.hard_limit_bytes(limit), 9_200);
    assert_eq!(wm.reserved_headroom_bytes(limit), 800);

    assert_eq!(wm.pressure_for(0, limit), MemoryPressure::Normal);
    assert_eq!(wm.pressure_for(7_499, limit), MemoryPressure::Normal);
    assert_eq!(wm.pressure_for(7_500, limit), MemoryPressure::Reclaim);
    assert_eq!(wm.pressure_for(8_499, limit), MemoryPressure::Reclaim);
    assert_eq!(wm.pressure_for(8_500, limit), MemoryPressure::Spill);
    assert_eq!(wm.pressure_for(9_199, limit), MemoryPressure::Spill);
    assert_eq!(wm.pressure_for(9_200, limit), MemoryPressure::Critical);
    assert_eq!(wm.pressure_for(10_000, limit), MemoryPressure::Critical);
}

#[test]
fn runtime_config_buffer_and_io_defaults_mutability_and_validation() {
    let mut opts = ConfigOptions::new();
    RuntimeConfig::default()
        .register(&mut opts)
        .expect("default RuntimeConfig must register cleanly");

    let buffer = opts.extension::<BufferManagerConfig>().unwrap();
    let io = opts.extension::<IoManagerConfig>().unwrap();
    assert_eq!(
        buffer.capacity_bytes.as_u64(),
        DEFAULT_BUFFER_CAPACITY_BYTES
    );
    assert!(buffer.shards.is_power_of_two());
    assert!((MIN_BUFFER_SHARDS..=MAX_BUFFER_SHARDS).contains(&buffer.shards));
    assert_eq!(
        buffer.s3fifo_small_ratio.get(),
        DEFAULT_BUFFER_S3FIFO_SMALL_RATIO
    );
    assert_eq!(
        buffer.max_query_pin_bytes.as_u64(),
        DEFAULT_BUFFER_MAX_QUERY_PIN_BYTES
    );
    assert_eq!(io.direct_enabled, DEFAULT_IO_DIRECT_ENABLED);
    assert_eq!(io.uring_enabled, DEFAULT_IO_URING_ENABLED);
    assert_eq!(io.align_bytes, DEFAULT_IO_ALIGN_BYTES);
    assert_eq!(io.buffer_pool_bytes.as_u64(), DEFAULT_IO_BUFFER_POOL_BYTES);
    assert_eq!(io.max_concurrency, DEFAULT_IO_MAX_CONCURRENCY);
    assert_eq!(
        io.reserved_commit_ratio.get(),
        DEFAULT_IO_RESERVED_COMMIT_RATIO
    );
    assert_eq!(
        io.readahead_window_bytes.as_u64(),
        DEFAULT_IO_READAHEAD_WINDOW_BYTES
    );
    assert_eq!(io.posix_pool_threads, DEFAULT_IO_POSIX_POOL_THREADS);
    assert_eq!(io.uring_entries, DEFAULT_IO_URING_ENTRIES);
    assert_eq!(io.admission_timeout_ms, DEFAULT_IO_ADMISSION_TIMEOUT_MS);
    assert!(opts.entry("runtime.io.trace_enabled").is_err());

    // Mutability boundaries (`runtime.md` §7.1 & `server.md` §7.1).
    assert_eq!(
        opts.entry("runtime.buffer.shards").unwrap().mutability,
        ConfigMutability::StartupFrozen
    );
    assert_eq!(
        opts.entry("runtime.buffer.s3fifo_small_ratio")
            .unwrap()
            .mutability,
        ConfigMutability::StartupFrozen
    );
    assert_eq!(
        opts.entry("runtime.buffer.max_query_pin_bytes")
            .unwrap()
            .mutability,
        ConfigMutability::DynamicSystem
    );
    assert_eq!(
        opts.entry("runtime.io.direct_enabled").unwrap().mutability,
        ConfigMutability::StartupFrozen
    );
    assert_eq!(
        opts.entry("runtime.io.uring_enabled").unwrap().mutability,
        ConfigMutability::StartupFrozen
    );
    assert_eq!(
        opts.entry("runtime.io.reserved_commit_ratio")
            .unwrap()
            .mutability,
        ConfigMutability::DynamicSystem
    );

    // Registered configs validate and compute reserved commit slots (>= 2, ~15%).
    buffer.validate().unwrap();
    io.validate().unwrap();
    assert_eq!(io.reserved_commit_slots(), 10); // ceil(64 * 0.15) = 10
    assert_eq!(io.general_slots(), 54);

    // Invalid buffer / io configurations are deterministically rejected.
    let invalid_cases: Vec<(&str, Vec<(&str, &str)>)> = vec![
        (
            "zero buffer capacity",
            vec![("runtime.buffer.capacity_bytes", "0")],
        ),
        ("shards below 64", vec![("runtime.buffer.shards", "32")]),
        ("shards above 256", vec![("runtime.buffer.shards", "512")]),
        (
            "non-power-of-two shards",
            vec![("runtime.buffer.shards", "100")],
        ),
        (
            "zero small ratio",
            vec![("runtime.buffer.s3fifo_small_ratio", "0.0")],
        ),
        (
            "small ratio above 0.5",
            vec![("runtime.buffer.s3fifo_small_ratio", "0.60")],
        ),
        (
            "zero query pin limit",
            vec![("runtime.buffer.max_query_pin_bytes", "0")],
        ),
        ("align below 4096", vec![("runtime.io.align_bytes", "1024")]),
        ("non-pow2 align", vec![("runtime.io.align_bytes", "6000")]),
        (
            "io buffer pool smaller than align",
            vec![("runtime.io.buffer_pool_bytes", "2048")],
        ),
        (
            "io concurrency too small",
            vec![("runtime.io.max_concurrency", "2")],
        ),
        (
            "zero reserved commit ratio",
            vec![("runtime.io.reserved_commit_ratio", "0.0")],
        ),
        (
            "excessive reserved commit ratio",
            vec![("runtime.io.reserved_commit_ratio", "0.60")],
        ),
        (
            "zero posix pool threads",
            vec![("runtime.io.posix_pool_threads", "0")],
        ),
        (
            "non-pow2 io_uring entries",
            vec![("runtime.io.uring_entries", "100")],
        ),
        (
            "zero admission timeout",
            vec![("runtime.io.admission_timeout_ms", "0")],
        ),
    ];

    for (label, updates) in invalid_cases {
        let mut test_opts = ConfigOptions::new();
        RuntimeConfig::default().register(&mut test_opts).unwrap();
        let err = test_opts
            .apply_from_source(ConfigSource::Cli, &updates)
            .expect_err(&format!("case `{label}` must be rejected"));
        assert_eq!(
            err.kind(),
            ErrorKind::InvalidInput,
            "case `{label}` returned unexpected error: {err}"
        );
    }
}

#[test]
fn runtime_configs_are_consumed_without_registering_internal_policies() {
    let mut opts = ConfigOptions::new();
    RuntimeConfig::default().register(&mut opts).unwrap();
    assert_eq!(opts.entries().len(), 26);
    for key in [
        "runtime.worker.queue_capacity",
        "runtime.worker.overflow_batch",
        "runtime.worker.max_steal_batch",
        "runtime.worker.local_poll_streak_limit",
        "runtime.worker.park_spin_iters",
        "runtime.io.admission_wait_step_ms",
        "runtime.io.completion_poll_timeout_us",
        "runtime.io.poll_error_backoff_ms",
        "runtime.memory.reclaim_wait_step_ms",
        "runtime.io.trace_enabled",
    ] {
        assert!(opts.entry(key).is_err(), "{key}");
    }
    opts.apply_env_vars([
        ("BREWDB_RUNTIME__WORKER__THREADS", "4"),
        ("BREWDB_RUNTIME__MEMORY__LIMIT_RATIO", "0.5"),
        ("BREWDB_RUNTIME__MEMORY__LIMIT_BYTES", "128MiB"),
        ("BREWDB_RUNTIME__IO__DIRECT_ENABLED", "false"),
        ("BREWDB_RUNTIME__BUFFER__CAPACITY_BYTES", "8MiB"),
        ("BREWDB_RUNTIME__IO__ALIGN_BYTES", "8192"),
        ("BREWDB_RUNTIME__IO__URING_ENABLED", "false"),
        ("BREWDB_RUNTIME__IO__MAX_CONCURRENCY", "20"),
        ("BREWDB_RUNTIME__IO__RESERVED_COMMIT_RATIO", "0.25"),
        ("BREWDB_RUNTIME__IO__READAHEAD_WINDOW_BYTES", "2MiB"),
    ])
    .unwrap();
    assert!(RuntimeConfig::default().register(&mut opts).is_err());
    let memory = opts.extension::<MemoryManagerConfig>().unwrap();
    assert_eq!(
        MemoryManager::new(memory.clone(), 128 << 20)
            .unwrap()
            .engine_limit_bytes(),
        64 << 20
    );
    assert_eq!(
        MemoryManager::new(memory.clone(), 512 << 20)
            .unwrap()
            .engine_limit_bytes(),
        128 << 20
    );
    assert!(MemoryManager::new(memory.clone(), 1).is_err());
    let io = opts.extension::<IoManagerConfig>().unwrap();
    let fs = LocalFileSystem::from_config(io.filesystem_config()).unwrap();
    assert!(!fs.default_direct_io());
    assert_eq!(fs.align_bytes(), 8192);
    let manager = MemoryManager::new(memory.clone(), 512 << 20).unwrap();
    let buffer = brew_runtime::BufferManager::new(
        opts.extension::<BufferManagerConfig>().unwrap().clone(),
        &manager,
    )
    .unwrap();
    assert_eq!(buffer.metrics_snapshot().capacity_bytes, 8 << 20);
    let io = brew_runtime::IoManager::new(io.clone(), &manager).unwrap();
    let metrics = io.metrics_snapshot();
    assert!(!metrics.io_uring_active);
    assert_eq!(metrics.align_bytes, 8192);
    assert_eq!(metrics.reserved_commit_slots, 5);
    assert_eq!(metrics.general_slots, 15);
    assert_eq!(metrics.readahead_window_bytes, 2 << 20);
    let pool = WorkerPool::new(opts.extension::<WorkerPoolConfig>().unwrap().clone()).unwrap();
    assert_eq!(pool.worker_count(), 4);
    assert_eq!(pool.background_quota(), 1);
    let store = ConfigStore::new(opts).unwrap();
    let old = store.snapshot();
    let key = "runtime.worker.background_max_workers_ratio";
    let snapshot = store.apply_dynamic_system(&[(key, "0.5")]).unwrap();
    let worker = snapshot.extension::<WorkerPoolConfig>().unwrap();
    pool.set_background_max_workers_ratio(worker.background_max_workers_ratio)
        .unwrap();
    assert_eq!(pool.background_quota(), 2);
    assert_eq!(
        old.extension::<WorkerPoolConfig>()
            .unwrap()
            .background_quota(),
        1
    );
    let reset = store.reset_dynamic_system(key).unwrap();
    assert_eq!(
        reset
            .extension::<WorkerPoolConfig>()
            .unwrap()
            .background_quota(),
        1
    );
    pool.shutdown();
}

#[test]
fn failed_namespace_registration_or_cross_field_update_is_atomic() {
    let mut opts = ConfigOptions::new();
    let mut bad = RuntimeConfig::default();
    bad.io.align_bytes = 3;
    assert!(bad.register(&mut opts).is_err());
    assert!(opts.entries().is_empty());
    RuntimeConfig::default().register(&mut opts).unwrap();
    let err = opts
        .apply_from_source(
            ConfigSource::Cli,
            &[
                ("runtime.worker.threads", "7"),
                ("runtime.io.align_bytes", "8192"),
                ("runtime.io.buffer_pool_bytes", "4096"),
            ],
        )
        .unwrap_err();
    assert!(err.to_string().contains("runtime.io.buffer_pool_bytes"));
    assert!(err.to_string().contains("runtime.io.align_bytes"));
    assert!(!opts.is_overridden("runtime.worker.threads"));
    assert_eq!(
        opts.extension::<IoManagerConfig>().unwrap().align_bytes,
        DEFAULT_IO_ALIGN_BYTES
    );
}
