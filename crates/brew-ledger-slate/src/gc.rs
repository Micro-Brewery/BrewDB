//! SlateDB garbage collection policy for BrewDB mounts.
use slatedb::config::GarbageCollectorOptions;

// BrewDB mounts support conditional overwrite. Never turn off the metadata
// boundaries or let GC remove WAL fences that a stalled writer could reuse.
pub(super) fn options() -> GarbageCollectorOptions {
    GarbageCollectorOptions {
        boundary_files_enabled: true,
        wal_fence_options: None,
        detach_options: None,
        ..Default::default()
    }
}

#[cfg(test)]
mod tests {
    use crate::{SlateLedger, fs::SlateFileSystem, io, settings};
    use brew_common::{AttemptId, BrewResult};
    use brew_filesystem::{
        FileId, FileSystem, FsCapabilities, LocalFileSystem, MemoryFileSystem, Object, ObjectMeta,
    };
    use brew_ledger::{Decision, Key, Ledger, LedgerRead, Namespace, Revision, WriteOp};
    use slatedb::{
        Db,
        admin::Admin,
        config::{EpochClaim, FlushOptions, FlushType},
    };
    use std::{
        io::ErrorKind,
        ops::Range,
        sync::{
            Arc, OnceLock,
            atomic::{AtomicBool, Ordering},
        },
        time::Duration,
    };
    use tokio::sync::Notify;

    // Isolated test prefixes only. SlateDB logs task errors internally, so callers
    // must also check which objects disappeared and what remains readable.
    async fn run_gc_once(fs: Arc<dyn FileSystem>, prefix: &str) -> BrewResult<()> {
        let store = Arc::new(SlateFileSystem::new(fs, prefix).map_err(io)?);
        let mut opts = super::options();
        for dir in [
            &mut opts.wal_options,
            &mut opts.manifest_options,
            &mut opts.compactions_options,
            &mut opts.compacted_options,
        ]
        .into_iter()
        .flatten()
        {
            dir.min_age = Duration::ZERO;
        }
        opts.object_store_max_retries = Some(0);
        Admin::builder("db", store)
            .build()
            .run_gc_once(opts)
            .await
            .map_err(io)
    }

    type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

    fn run(timeout: Duration, test: impl Future<Output = Result>) -> Result {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?
            .block_on(async { tokio::time::timeout(timeout, test).await? })
    }

    #[test]
    fn local_manifest_gc() -> Result {
        let root = std::env::temp_dir().join(format!("ledger-gc-{}", FileId::new_v7()));
        let result = run(Duration::from_secs(90), async {
            check_manifest_gc(Arc::new(LocalFileSystem::at(&root).await?)).await
        });
        std::fs::remove_dir_all(root)?;
        result
    }

    #[cfg(feature = "s3")]
    #[test]
    fn s3_manifest_gc() -> Result {
        run(Duration::from_secs(90), async {
            let bucket = std::env::var("BREW_TEST_BUCKET")?;
            check_manifest_gc(Arc::new(
                brew_filesystem::S3FileSystem::from_env(&bucket).await?,
            ))
            .await
        })
    }

    async fn check_manifest_gc(fs: Arc<dyn FileSystem>) -> Result {
        let prefix = format!("gc-{}", FileId::new_v7());
        let dir = format!("{prefix}/db/manifest");
        let boundary = format!("{prefix}/db/gc/manifest.boundary");
        let key = Key {
            namespace: Namespace::System,
            key: b"table".to_vec(),
        };
        let mut db = SlateLedger::create(fs.clone(), &prefix).await?;
        let mut revision = None;
        let mut previous = 0u64;
        // First pass creates the boundary. The second must conditionally advance it.
        for n in [1u8, 2] {
            let attempt = AttemptId::from_u128(n.into());
            let mut tx = db.begin(attempt).await?;
            tx.apply(
                key.clone(),
                WriteOp::Put {
                    expected: revision,
                    value: vec![n],
                },
            )?;
            let Decision::Committed(rev) = tx.commit().await? else {
                panic!("unexpected conflict")
            };
            revision = Some(rev);
            db.close().await?;
            let mut before = fs.list(&dir).await?;
            before.sort();
            let latest = before.pop().ok_or("no live manifest")?;
            assert!(!before.is_empty(), "no obsolete manifests");
            run_gc_once(fs.clone(), &prefix).await?;
            // Admin::run_gc_once can return Ok when a GC task failed.
            let after = fs.list(&dir).await?;
            assert!(after.contains(&latest));
            assert!(before.iter().any(|path| !after.contains(path)));
            let current = std::str::from_utf8(&fs.get(&boundary).await?.bytes)?.parse::<u64>()?;
            assert!(current > previous);
            previous = current;
            db = SlateLedger::open(fs.clone(), &prefix).await?;
            assert_eq!(db.decision(attempt).await?, Some(Decision::Committed(rev)));
            let record = db.get(&key).await?.ok_or("lost live record")?;
            assert_eq!(record.revision, revision);
            assert_eq!(record.value, [n]);
        }
        db.close().await?;
        Ok(())
    }

    // Cut off the collector immediately after its first successful manifest
    // deletion. Serialize only that cut point so concurrent deletes cannot
    // accidentally finish the entire pass before the process exits.
    struct ExitOnDelete {
        fs: LocalFileSystem,
        gate: tokio::sync::Mutex<()>,
    }

    const INTERRUPTED: i32 = 43;

    #[async_trait::async_trait]
    impl FileSystem for ExitOnDelete {
        fn capabilities(&self) -> FsCapabilities {
            self.fs.capabilities()
        }
        async fn get_if_changed(
            &self,
            key: &str,
            tag: Option<&str>,
        ) -> std::io::Result<Option<Object>> {
            self.fs.get_if_changed(key, tag).await
        }
        async fn read_range_into(
            &self,
            key: &str,
            range: Range<u64>,
            dst: &mut [u8],
        ) -> std::io::Result<()> {
            self.fs.read_range_into(key, range, dst).await
        }
        async fn metadata(&self, key: &str) -> std::io::Result<ObjectMeta> {
            self.fs.metadata(key).await
        }
        async fn list(&self, key: &str) -> std::io::Result<Vec<String>> {
            self.fs.list(key).await
        }
        async fn put_immutable(&self, key: &str, data: &[u8]) -> std::io::Result<String> {
            self.fs.put_immutable(key, data).await
        }
        async fn compare_and_swap(
            &self,
            key: &str,
            tag: &str,
            data: &[u8],
        ) -> std::io::Result<String> {
            self.fs.compare_and_swap(key, tag, data).await
        }
        async fn delete(&self, key: &str) -> std::io::Result<()> {
            if key.ends_with(".manifest") {
                let _guard = self.gate.lock().await;
                self.fs.delete(key).await?;
                std::process::exit(INTERRUPTED);
            }
            self.fs.delete(key).await
        }
    }

    #[test]
    fn interrupted_manifest_sweep_resumes_after_reopen() -> Result {
        use std::{env, process::Command};
        const CHILD: &str = "BREW_TEST_GC_EXIT";
        const DIR: &str = "ledger/db/manifest";
        if env::var_os(CHILD).is_some() {
            return run(Duration::from_secs(90), async {
                let fs = ExitOnDelete {
                    fs: LocalFileSystem::at(env::current_dir()?).await?,
                    gate: tokio::sync::Mutex::new(()),
                };
                run_gc_once(Arc::new(fs), "ledger").await?;
                Err("collector did not reach the deletion cut point".into())
            });
        }
        let root = env::temp_dir().join(format!("ledger-interrupt-{}", FileId::new_v7()));
        let result = run(Duration::from_secs(90), async {
            let fs = Arc::new(LocalFileSystem::at(&root).await?);
            let db = SlateLedger::create(fs.clone(), "ledger").await?;
            let id = AttemptId::from_u128(1);
            let key = Key {
                namespace: Namespace::System,
                key: vec![1],
            };
            let mut tx = db.begin(id).await?;
            tx.apply(
                key.clone(),
                WriteOp::Put {
                    expected: None,
                    value: vec![42],
                },
            )?;
            let decision = tx.commit().await?;
            assert!(matches!(decision, Decision::Committed(_)));
            db.close().await?;
            SlateLedger::open(fs.clone(), "ledger")
                .await?
                .close()
                .await?;
            let mut before = fs.list(DIR).await?;
            before.sort();
            assert!(before.len() >= 3);
            let child = Command::new(env::current_exe()?)
                .args([
                    "--exact",
                    "gc::tests::interrupted_manifest_sweep_resumes_after_reopen",
                ])
                .env(CHILD, "1")
                .current_dir(&root)
                .status()?;
            assert_eq!(child.code(), Some(INTERRUPTED));
            let partial = fs.list(DIR).await?;
            assert_eq!(partial.len() + 1, before.len());
            assert!(partial.contains(before.last().unwrap()));
            let boundary = fs.get("ledger/db/gc/manifest.boundary").await?.bytes;
            assert!(!boundary.is_empty());
            let reopened = SlateLedger::open(fs.clone(), "ledger").await?;
            assert_eq!(reopened.decision(id).await?, Some(decision));
            reopened.close().await?;
            run_gc_once(fs.clone(), "ledger").await?;
            let after = fs.list(DIR).await?;
            assert!(partial.iter().any(|k| !after.contains(k)));
            let db = SlateLedger::open(fs, "ledger").await?;
            assert_eq!(db.get(&key).await?.unwrap().value, [42]);
            assert_eq!(db.decision(id).await?, Some(decision));
            db.close().await?;
            Ok(())
        });
        std::fs::remove_dir_all(root)?;
        result
    }

    const MANIFESTS: &str = "test/db/manifest";
    const BOUNDARY: &str = "test/db/gc/manifest.boundary";

    #[derive(Default)]
    struct Faults {
        pause: AtomicBool,
        target: OnceLock<String>,
        entered: Notify,
        resume: Notify,
        recreated: AtomicBool,
        reject: AtomicBool,
        rejected: AtomicBool,
    }

    struct Store {
        inner: MemoryFileSystem,
        faults: Faults,
    }

    #[async_trait::async_trait]
    impl FileSystem for Store {
        fn capabilities(&self) -> FsCapabilities {
            self.inner.capabilities()
        }
        async fn put_immutable(&self, key: &str, data: &[u8]) -> std::io::Result<String> {
            let f = &self.faults;
            let stalled = key.ends_with(".manifest") && f.pause.swap(false, Ordering::SeqCst);
            if stalled {
                f.target.set(key.to_owned()).unwrap();
                f.entered.notify_one();
                f.resume.notified().await;
            }
            let result = self.inner.put_immutable(key, data).await?;
            if stalled {
                f.recreated.store(true, Ordering::SeqCst);
            }
            Ok(result)
        }
        async fn compare_and_swap(&self, k: &str, v: &str, data: &[u8]) -> std::io::Result<String> {
            if k == BOUNDARY && self.faults.reject.load(Ordering::SeqCst) {
                self.faults.rejected.store(true, Ordering::SeqCst);
                return Err(ErrorKind::PermissionDenied.into());
            }
            self.inner.compare_and_swap(k, v, data).await
        }
        async fn overwrite(&self, k: &str, data: &[u8]) -> std::io::Result<String> {
            self.inner.overwrite(k, data).await
        }
        async fn metadata(&self, k: &str) -> std::io::Result<ObjectMeta> {
            self.inner.metadata(k).await
        }
        async fn get_if_changed(
            &self,
            k: &str,
            v: Option<&str>,
        ) -> std::io::Result<Option<Object>> {
            self.inner.get_if_changed(k, v).await
        }
        async fn read_range_into(
            &self,
            k: &str,
            r: Range<u64>,
            dst: &mut [u8],
        ) -> std::io::Result<()> {
            self.inner.read_range_into(k, r, dst).await
        }
        async fn list(&self, k: &str) -> std::io::Result<Vec<String>> {
            self.inner.list(k).await
        }
        async fn delete(&self, k: &str) -> std::io::Result<()> {
            self.inner.delete(k).await
        }
    }

    // Pause a native epoch claim across reclamation below Ledger admission checks.
    #[test]
    fn manifest_boundary_protects_stalled_writer_and_failed_cas() -> Result {
        run(Duration::from_secs(30), async {
            check_stalled_writer().await;
            Ok(())
        })
    }

    async fn check_stalled_writer() {
        let fs = Arc::new(Store {
            inner: MemoryFileSystem::new().await.unwrap(),
            faults: Faults::default(),
        });
        let store = Arc::new(SlateFileSystem::new(fs.clone(), "test").unwrap());
        let admin = Admin::builder("db", store.clone()).build();
        Db::builder("db", store.clone())
            .build()
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
        run_gc_once(fs.clone(), "test").await.unwrap();
        let initial = fs.get(BOUNDARY).await.unwrap().bytes;
        let epoch = admin
            .read_manifest(None)
            .await
            .unwrap()
            .unwrap()
            .writer_epoch();
        let f = &fs.faults;
        f.pause.store(true, Ordering::SeqCst);
        let old = tokio::spawn(
            Db::builder("db", store.clone())
                .with_epoch_claim(EpochClaim::ExpectCurrent(epoch))
                .build(),
        );
        f.entered.notified().await;
        let target = f.target.get().unwrap();
        // A different writer wins this exact manifest slot, then advances past it.
        for _ in 0..2 {
            Db::builder("db", store.clone())
                .build()
                .await
                .unwrap()
                .close()
                .await
                .unwrap();
        }
        let before = fs.list(MANIFESTS).await.unwrap();
        assert!(before.contains(target));
        assert_ne!(before.last(), Some(target));
        // Admin::run_gc_once does not propagate per-task failures. Check actual objects.
        f.reject.store(true, Ordering::SeqCst);
        run_gc_once(fs.clone(), "test").await.unwrap();
        assert!(f.rejected.load(Ordering::SeqCst));
        assert_eq!(fs.get(BOUNDARY).await.unwrap().bytes, initial);
        assert_eq!(fs.list(MANIFESTS).await.unwrap(), before);
        f.reject.store(false, Ordering::SeqCst);
        run_gc_once(fs.clone(), "test").await.unwrap();
        assert_ne!(fs.get(BOUNDARY).await.unwrap().bytes, initial);
        assert!(!fs.list(MANIFESTS).await.unwrap().contains(target));
        let latest = admin.read_manifest(None).await.unwrap().unwrap();
        f.resume.notify_one();
        // The raw CREATE can succeed again. It must never become a valid epoch claim.
        assert!(
            matches!(old.await.unwrap(), Err(e) if e.kind()==slatedb::ErrorKind::Closed(slatedb::CloseReason::Fenced))
        );
        assert!(f.recreated.load(Ordering::SeqCst));
        let current = admin.read_manifest(None).await.unwrap().unwrap();
        assert_eq!(current.writer_epoch(), latest.writer_epoch());
        run_gc_once(fs.clone(), "test").await.unwrap();
        assert!(!fs.list(MANIFESTS).await.unwrap().contains(target));
    }

    #[test]
    fn compaction_preserves_native_revisions() -> Result {
        run(Duration::from_secs(60), async {
            check_compaction().await?;
            Ok(())
        })
    }

    async fn check_compaction() -> BrewResult<()> {
        let fs = Arc::new(MemoryFileSystem::new().await.map_err(io)?);
        // Keep the DB-owned collector active. Shorten its WAL schedule so
        // we can distinguish background deletions from foreground Admin GC.
        let mut opts = settings();
        // Compaction checkpoints pin their input files independently of GC age.
        opts.compactor_options.as_mut().unwrap().checkpoint_lifetime = Duration::from_millis(100);
        let wal = opts
            .garbage_collector_options
            .as_mut()
            .unwrap()
            .wal_options
            .as_mut()
            .unwrap();
        wal.interval = Some(Duration::from_millis(100));
        wal.min_age = Duration::ZERO;
        let mut registry = brew_common::MetricsRegistry::new();
        let db = SlateLedger::connect(
            fs.clone(),
            "compact",
            true,
            false,
            opts,
            Some(&mut registry),
        )
        .await?;
        let (fences, initial_wal): (Vec<_>, Vec<_>) = fs
            .list_with_metadata("compact/db/wal")
            .await
            .map_err(io)?
            .into_iter()
            .partition(|(_, m)| m.size == 0);
        assert!(!initial_wal.is_empty());
        assert!(!fences.is_empty());
        let mut pinned = None;
        let mut first_ssts = Vec::new();
        let conflict_id = AttemptId::from_u128(5);
        let first_key = Key {
            namespace: Namespace::System,
            key: vec![1],
        };
        let create = WriteOp::Put {
            expected: None,
            value: vec![1],
        };
        let mut expected: Vec<(AttemptId, Key, Revision)> = Vec::new();
        // A separate L0 SST per commit triggers the native size-tiered scheduler.
        for index in 1..=4u8 {
            let id = AttemptId::from_u128(index.into());
            let key = Key {
                namespace: Namespace::System,
                key: vec![index],
            };
            let mut tx = db.begin(id).await?;
            tx.apply(
                key.clone(),
                WriteOp::Put {
                    expected: None,
                    value: vec![index],
                },
            )?;
            if index == 2 {
                tx.apply(
                    first_key.clone(),
                    WriteOp::Put {
                        expected: Some(expected[0].2),
                        value: vec![9],
                    },
                )?;
            }
            let Decision::Committed(rev) = tx.commit().await? else {
                panic!("independent write conflicted")
            };
            expected.push((id, key, rev));
            if index == 1 {
                pinned = Some(db.snapshot().await?);
                let mut tx = db.begin(conflict_id).await?;
                tx.apply(first_key.clone(), create.clone())?;
                assert_eq!(tx.commit().await?, Decision::Conflict);
            }
            db.0.db
                .flush_with_options(FlushOptions {
                    flush_type: FlushType::MemTable,
                })
                .await
                .map_err(io)?;
            if index == 1 {
                first_ssts = fs.list("compact/db/compacted").await.map_err(io)?;
                assert!(!first_ssts.is_empty());
            }
        }
        // Prove the background collector has removed a real WAL before
        // invoking the foreground collector. Both waits share the test timeout.
        loop {
            let manifest = db.0.db.manifest();
            let remaining = fs.list("compact/db/wal").await.map_err(io)?;
            if !manifest.compacted().is_empty()
                && manifest.l0().is_empty()
                && initial_wal.iter().any(|(k, _)| !remaining.contains(k))
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let samples = registry.collect()?.samples;
        assert!(
            samples
                .iter()
                .all(|s| !s.descriptor.labels.iter().any(|(k, _)| *k == "worker_id"))
        );
        for name in ["slatedb.compactor.ssts_written", "slatedb.gc.deleted_count"] {
            assert!(
                samples.iter().any(|s| s.descriptor.name == name
                    && (s.descriptor.labels.is_empty()
                        || s.descriptor.labels.contains(&("resource", "wal")))
                    && matches!(s.value, brew_common::MetricValue::Counter(n) if n>0)),
                "{name}"
            );
        }
        let jobs = fs.list("compact/db/compactions").await.map_err(io)?;
        assert!(jobs.len() > 1);
        loop {
            run_gc_once(fs.clone(), "compact").await?;
            let after = fs.list("compact/db/compacted").await.map_err(io)?;
            if first_ssts.iter().any(|k| !after.contains(k)) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let retained = fs.list("compact/db/compactions").await.map_err(io)?;
        assert!(jobs.iter().any(|k| !retained.contains(k)));
        fs.metadata("compact/db/gc/compactions.boundary")
            .await
            .map_err(io)?;
        for (key, meta) in fences {
            assert_eq!(fs.metadata(&key).await.map_err(io)?.version, meta.version);
        }
        let pinned = pinned.unwrap();
        let old = pinned.get(&first_key).await?.unwrap();
        assert_eq!(old.value, vec![1]);
        assert_eq!(old.revision, Some(expected[0].2));
        assert!(pinned.get(&expected[1].1).await?.is_none());
        drop(pinned);
        db.close().await?;
        let reopened = SlateLedger::open(fs, "compact").await?;
        assert!(!reopened.0.db.manifest().compacted().is_empty());
        assert_eq!(
            reopened.revision().await?,
            expected.last().map(|entry| entry.2)
        );
        assert_eq!(
            reopened.decision(conflict_id).await?,
            Some(Decision::Conflict)
        );
        for (id, outcome) in [
            (expected[0].0, Decision::Committed(expected[0].2)),
            (conflict_id, Decision::Conflict),
        ] {
            let mut tx = reopened.begin(id).await?;
            tx.apply(first_key.clone(), create.clone())?;
            assert_eq!(tx.commit().await?, outcome);
        }
        assert_eq!(reopened.get(&first_key).await?.unwrap().value, vec![9]);
        for (id, key, rev) in &expected {
            let current = if key == &first_key {
                expected[1].2
            } else {
                *rev
            };
            assert_eq!(reopened.get(key).await?.unwrap().revision, Some(current));
            assert_eq!(
                reopened.decision(*id).await?,
                Some(Decision::Committed(*rev))
            );
        }
        reopened.close().await
    }
}
