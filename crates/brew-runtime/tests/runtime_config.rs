//! Contract tests for `RuntimeConfig` (`runtime.*`) and `MemoryWatermarks`.

use std::time::Duration;

use brew_common::{
    ByteSize, ConfigExtension, ConfigMutability, ConfigOptions, ConfigSource, ConfigStore,
    ErrorKind, Ratio,
};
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
    MemoryPressure, MemoryWatermarks, RuntimeConfig,
};

#[test]
fn runtime_config_registration_defaults_and_dotted_keys() {
    let mut opts = ConfigOptions::new();
    opts.register_extension(RuntimeConfig::default())
        .expect("default RuntimeConfig must validate and register");

    let cfg = opts
        .extension::<RuntimeConfig>()
        .expect("RuntimeConfig extension must be registered");
    assert!(cfg.worker_threads >= 1);
    assert!(!cfg.pin_cpu_affinity);
    assert_eq!(
        cfg.background_max_workers_ratio.get(),
        DEFAULT_BACKGROUND_MAX_WORKERS_RATIO
    );
    assert!(cfg.allow_background_elastic_borrow);
    assert_eq!(cfg.memory_limit_ratio.get(), DEFAULT_MEMORY_LIMIT_RATIO);
    assert_eq!(
        cfg.memory_limit_bytes.as_u64(),
        DEFAULT_ENGINE_MEMORY_LIMIT_BYTES
    );
    assert_eq!(
        cfg.memory_thread_slab_bytes.as_u64(),
        DEFAULT_THREAD_LOCAL_SLAB_BYTES as u64
    );
    assert_eq!(
        cfg.default_query_memory_limit_bytes.as_u64(),
        DEFAULT_QUERY_MEMORY_LIMIT_BYTES
    );
    assert_eq!(
        cfg.memory_soft_limit_ratio.get(),
        DEFAULT_MEMORY_SOFT_LIMIT_RATIO
    );
    assert_eq!(
        cfg.memory_spill_limit_ratio.get(),
        DEFAULT_MEMORY_SPILL_LIMIT_RATIO
    );
    assert_eq!(
        cfg.memory_hard_limit_ratio.get(),
        DEFAULT_MEMORY_HARD_LIMIT_RATIO
    );
    assert!(
        (cfg.memory_watermarks().reserved_headroom_ratio() - DEFAULT_RESERVED_HEADROOM_RATIO).abs()
            < 1e-12
    );
    assert_eq!(
        cfg.memory_reclaim_timeout_ms,
        DEFAULT_MEMORY_RECLAIM_TIMEOUT_MS
    );
    assert_eq!(
        cfg.memory_reclaim_timeout(),
        Duration::from_millis(DEFAULT_MEMORY_RECLAIM_TIMEOUT_MS)
    );

    // Check mutability boundaries on key entries.
    assert_eq!(
        opts.entry("runtime.worker_threads").unwrap().mutability,
        ConfigMutability::StartupFrozen
    );
    assert_eq!(
        opts.entry("runtime.memory_limit_bytes").unwrap().mutability,
        ConfigMutability::StartupFrozen
    );
    assert_eq!(
        opts.entry("runtime.memory_thread_slab_bytes")
            .unwrap()
            .mutability,
        ConfigMutability::StartupFrozen
    );
    assert_eq!(
        opts.entry("runtime.background_max_workers_ratio")
            .unwrap()
            .mutability,
        ConfigMutability::DynamicSystem
    );
    assert_eq!(
        opts.entry("runtime.memory_soft_limit_ratio")
            .unwrap()
            .mutability,
        ConfigMutability::DynamicSystem
    );
    assert_eq!(
        opts.entry("runtime.memory_spill_limit_ratio")
            .unwrap()
            .mutability,
        ConfigMutability::DynamicSystem
    );
    assert_eq!(
        opts.entry("runtime.memory_hard_limit_ratio")
            .unwrap()
            .mutability,
        ConfigMutability::DynamicSystem
    );
}

#[test]
fn runtime_config_env_vars_precedence_and_mutability_enforcement() {
    let mut opts = ConfigOptions::new();
    opts.register_extension(RuntimeConfig::default()).unwrap();

    opts.apply_env_vars([
        ("BREWDB_RUNTIME__WORKER_THREADS", "4"),
        ("BREWDB_RUNTIME__MEMORY_LIMIT_BYTES", "2GiB"),
        ("BREWDB_RUNTIME__MEMORY_SOFT_LIMIT_RATIO", "0.70"),
        ("BREWDB_RUNTIME__MEMORY_SPILL_LIMIT_RATIO", "0.80"),
        ("BREWDB_RUNTIME__MEMORY_HARD_LIMIT_RATIO", "0.90"),
        ("UNRELATED_ENV", "ignored"),
    ])
    .expect("valid BREWDB_RUNTIME__* env vars must apply");

    let cfg = opts.extension::<RuntimeConfig>().unwrap();
    assert_eq!(cfg.worker_threads, 4);
    assert_eq!(cfg.memory_limit_bytes, ByteSize::from_gib(2).unwrap());
    assert_eq!(cfg.memory_soft_limit_ratio, Ratio::new(0.70).unwrap());
    assert_eq!(cfg.memory_spill_limit_ratio, Ratio::new(0.80).unwrap());
    assert_eq!(cfg.memory_hard_limit_ratio, Ratio::new(0.90).unwrap());
    assert_eq!(
        opts.effective_source("runtime.worker_threads"),
        ConfigSource::Env
    );

    // StartupFrozen cannot be altered via DynamicSystem or Session.
    let err = opts
        .apply_from_source(
            ConfigSource::DynamicSystem,
            &[("runtime.worker_threads", "8")],
        )
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidInput);

    let err = opts
        .apply_from_source(
            ConfigSource::Session,
            &[("runtime.memory_soft_limit_ratio", "0.72")],
        )
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidInput);

    // DynamicSystem atomic update via ConfigStore succeeds on valid watermarks and rejects invalid batches with zero side effects.
    let store = ConfigStore::new(opts).unwrap();
    let updated = store
        .apply_dynamic_system(&[
            ("runtime.memory_soft_limit_ratio", "0.72"),
            ("runtime.memory_spill_limit_ratio", "0.84"),
            ("runtime.memory_hard_limit_ratio", "0.91"),
        ])
        .unwrap();
    assert_eq!(
        updated
            .extension::<RuntimeConfig>()
            .unwrap()
            .memory_hard_limit_ratio,
        Ratio::new(0.91).unwrap()
    );

    // Invalid batch leaves published snapshot completely untouched.
    let err = store
        .apply_dynamic_system(&[
            ("runtime.memory_soft_limit_ratio", "0.86"),
            ("runtime.memory_spill_limit_ratio", "0.84"),
        ])
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
    assert_eq!(
        store
            .snapshot()
            .extension::<RuntimeConfig>()
            .unwrap()
            .memory_soft_limit_ratio,
        Ratio::new(0.72).unwrap()
    );
}

#[test]
fn runtime_config_rejects_invalid_watermarks_threads_and_zero_limits() {
    let invalid_cases: Vec<(&str, Vec<(&str, &str)>)> = vec![
        ("zero worker threads", vec![("runtime.worker_threads", "0")]),
        (
            "zero background ratio",
            vec![("runtime.background_max_workers_ratio", "0.0")],
        ),
        (
            "zero memory_limit_ratio",
            vec![("runtime.memory_limit_ratio", "0.0")],
        ),
        (
            "excessive memory_limit_ratio",
            vec![("runtime.memory_limit_ratio", "0.99")],
        ),
        (
            "zero memory_limit_bytes",
            vec![("runtime.memory_limit_bytes", "0")],
        ),
        (
            "zero slab size",
            vec![("runtime.memory_thread_slab_bytes", "0")],
        ),
        (
            "zero default query limit",
            vec![("runtime.default_query_memory_limit_bytes", "0")],
        ),
        (
            "zero reclaim timeout",
            vec![("runtime.memory_reclaim_timeout_ms", "0")],
        ),
        (
            "soft below 0.50 floor",
            vec![("runtime.memory_soft_limit_ratio", "0.49")],
        ),
        (
            "soft equals spill",
            vec![
                ("runtime.memory_soft_limit_ratio", "0.85"),
                ("runtime.memory_spill_limit_ratio", "0.85"),
            ],
        ),
        (
            "soft greater than spill",
            vec![
                ("runtime.memory_soft_limit_ratio", "0.86"),
                ("runtime.memory_spill_limit_ratio", "0.85"),
            ],
        ),
        (
            "spill equals hard",
            vec![
                ("runtime.memory_spill_limit_ratio", "0.92"),
                ("runtime.memory_hard_limit_ratio", "0.92"),
            ],
        ),
        (
            "spill greater than hard",
            vec![
                ("runtime.memory_spill_limit_ratio", "0.93"),
                ("runtime.memory_hard_limit_ratio", "0.92"),
            ],
        ),
        (
            "hard exceeds 0.95 (violates 5% min headroom)",
            vec![("runtime.memory_hard_limit_ratio", "0.96")],
        ),
    ];

    for (label, updates) in invalid_cases {
        let mut opts = ConfigOptions::new();
        opts.register_extension(RuntimeConfig::default()).unwrap();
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
    let raw = RuntimeConfig {
        worker_threads: 0,
        ..RuntimeConfig::default()
    };
    assert_eq!(raw.validate().unwrap_err().kind(), ErrorKind::InvalidInput);

    assert!(MemoryWatermarks::new(0.75, 0.85, 0.92).is_ok());
    assert!(MemoryWatermarks::new(0.50, 0.70, 0.95).is_ok());
    assert!(MemoryWatermarks::new(0.49, 0.70, 0.92).is_err());
    assert!(MemoryWatermarks::new(0.80, 0.80, 0.92).is_err());
    assert!(MemoryWatermarks::new(0.75, 0.92, 0.92).is_err());
    assert!(MemoryWatermarks::new(0.75, 0.85, 0.96).is_err());
}

#[test]
fn memory_watermarks_byte_thresholds_and_pressure_boundaries() {
    let wm = MemoryWatermarks::default();
    let limit = 10_000;
    assert_eq!(wm.soft_limit_bytes(limit), 7_500);
    assert_eq!(wm.spill_limit_bytes(limit), 8_500);
    assert_eq!(wm.hard_limit_bytes(limit), 9_200);
    assert_eq!(wm.reserved_headroom_bytes(limit), 800);

    assert_eq!(wm.pressure_for(0, limit), MemoryPressure::Normal);
    assert_eq!(wm.pressure_for(7_499, limit), MemoryPressure::Normal);
    assert_eq!(wm.pressure_for(7_500, limit), MemoryPressure::Soft);
    assert_eq!(wm.pressure_for(8_499, limit), MemoryPressure::Soft);
    assert_eq!(wm.pressure_for(8_500, limit), MemoryPressure::Hard);
    assert_eq!(wm.pressure_for(9_199, limit), MemoryPressure::Hard);
    assert_eq!(wm.pressure_for(9_200, limit), MemoryPressure::Critical);
    assert_eq!(wm.pressure_for(10_000, limit), MemoryPressure::Critical);
}

#[test]
fn runtime_config_buffer_and_io_defaults_mutability_and_validation() {
    let mut opts = ConfigOptions::new();
    opts.register_extension(RuntimeConfig::default())
        .expect("default RuntimeConfig must register cleanly");

    let cfg = opts.extension::<RuntimeConfig>().unwrap();
    assert_eq!(
        cfg.buffer_capacity_bytes.as_u64(),
        DEFAULT_BUFFER_CAPACITY_BYTES
    );
    assert!(cfg.buffer_shards.is_power_of_two());
    assert!((MIN_BUFFER_SHARDS..=MAX_BUFFER_SHARDS).contains(&cfg.buffer_shards));
    assert_eq!(
        cfg.buffer_s3fifo_small_ratio.get(),
        DEFAULT_BUFFER_S3FIFO_SMALL_RATIO
    );
    assert_eq!(
        cfg.buffer_max_query_pin_bytes.as_u64(),
        DEFAULT_BUFFER_MAX_QUERY_PIN_BYTES
    );
    assert_eq!(cfg.io_direct_enabled, DEFAULT_IO_DIRECT_ENABLED);
    assert_eq!(cfg.io_uring_enabled, DEFAULT_IO_URING_ENABLED);
    assert_eq!(cfg.io_align_bytes, DEFAULT_IO_ALIGN_BYTES);
    assert_eq!(
        cfg.io_buffer_pool_bytes.as_u64(),
        DEFAULT_IO_BUFFER_POOL_BYTES
    );
    assert_eq!(cfg.io_max_concurrency, DEFAULT_IO_MAX_CONCURRENCY);
    assert_eq!(
        cfg.io_reserved_commit_ratio.get(),
        DEFAULT_IO_RESERVED_COMMIT_RATIO
    );
    assert_eq!(
        cfg.io_readahead_window_bytes.as_u64(),
        DEFAULT_IO_READAHEAD_WINDOW_BYTES
    );
    assert_eq!(cfg.io_posix_pool_threads, DEFAULT_IO_POSIX_POOL_THREADS);
    assert_eq!(cfg.io_uring_entries, DEFAULT_IO_URING_ENTRIES);
    assert_eq!(cfg.io_admission_timeout_ms, DEFAULT_IO_ADMISSION_TIMEOUT_MS);
    assert!(!cfg.io_trace_enabled);

    // Mutability boundaries (`runtime.md` §7.1 & `server.md` §7.1).
    assert_eq!(
        opts.entry("runtime.buffer_shards").unwrap().mutability,
        ConfigMutability::StartupFrozen
    );
    assert_eq!(
        opts.entry("runtime.buffer_s3fifo_small_ratio")
            .unwrap()
            .mutability,
        ConfigMutability::StartupFrozen
    );
    assert_eq!(
        opts.entry("runtime.buffer_max_query_pin_bytes")
            .unwrap()
            .mutability,
        ConfigMutability::DynamicSystem
    );
    assert_eq!(
        opts.entry("runtime.io_direct_enabled").unwrap().mutability,
        ConfigMutability::StartupFrozen
    );
    assert_eq!(
        opts.entry("runtime.io_uring_enabled").unwrap().mutability,
        ConfigMutability::StartupFrozen
    );
    assert_eq!(
        opts.entry("runtime.io_reserved_commit_ratio")
            .unwrap()
            .mutability,
        ConfigMutability::DynamicSystem
    );
    assert_eq!(
        opts.entry("runtime.io_trace_enabled").unwrap().mutability,
        ConfigMutability::SessionOnly
    );

    // Derived typed configs validate and compute reserved commit slots (>= 2, ~15%).
    let buf_cfg: BufferManagerConfig = cfg.buffer_manager_config().unwrap();
    buf_cfg.validate().unwrap();
    let io_cfg: IoManagerConfig = cfg.io_manager_config().unwrap();
    io_cfg.validate().unwrap();
    assert_eq!(io_cfg.reserved_commit_slots(), 10); // ceil(64 * 0.15) = 10
    assert_eq!(io_cfg.general_slots(), 54);

    // Invalid buffer / io configurations are deterministically rejected.
    let invalid_cases: Vec<(&str, Vec<(&str, &str)>)> = vec![
        (
            "zero buffer capacity",
            vec![("runtime.buffer_capacity_bytes", "0")],
        ),
        ("shards below 64", vec![("runtime.buffer_shards", "32")]),
        ("shards above 256", vec![("runtime.buffer_shards", "512")]),
        (
            "non-power-of-two shards",
            vec![("runtime.buffer_shards", "100")],
        ),
        (
            "zero small ratio",
            vec![("runtime.buffer_s3fifo_small_ratio", "0.0")],
        ),
        (
            "small ratio above 0.5",
            vec![("runtime.buffer_s3fifo_small_ratio", "0.60")],
        ),
        (
            "zero query pin limit",
            vec![("runtime.buffer_max_query_pin_bytes", "0")],
        ),
        ("align below 4096", vec![("runtime.io_align_bytes", "1024")]),
        ("non-pow2 align", vec![("runtime.io_align_bytes", "6000")]),
        (
            "io buffer pool smaller than align",
            vec![("runtime.io_buffer_pool_bytes", "2048")],
        ),
        (
            "io concurrency too small",
            vec![("runtime.io_max_concurrency", "2")],
        ),
        (
            "zero reserved commit ratio",
            vec![("runtime.io_reserved_commit_ratio", "0.0")],
        ),
        (
            "excessive reserved commit ratio",
            vec![("runtime.io_reserved_commit_ratio", "0.60")],
        ),
        (
            "zero posix pool threads",
            vec![("runtime.io_posix_pool_threads", "0")],
        ),
        (
            "non-pow2 io_uring entries",
            vec![("runtime.io_uring_entries", "100")],
        ),
        (
            "zero admission timeout",
            vec![("runtime.io_admission_timeout_ms", "0")],
        ),
    ];

    for (label, updates) in invalid_cases {
        let mut test_opts = ConfigOptions::new();
        test_opts
            .register_extension(RuntimeConfig::default())
            .unwrap();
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
