//! Embedded Ledger using SlateDB's native MVCC snapshots and serializable transactions.
mod codec;
mod fs;
#[cfg(test)]
mod gc_tests;
mod transaction;
mod writer;
use writer::Writer;

use brew_common::{AttemptId, BrewError, BrewResult};
use brew_filesystem::FileSystem;
use brew_ledger::{
    Decision, Key, Ledger, LedgerFuture, LedgerRead, LedgerTransaction, Record, Revision,
    ScanOptions, ScanResult,
};
use futures_util::TryStreamExt;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, path::Path};
use slatedb::{
    Db, DbTransaction, IsolationLevel,
    config::{GarbageCollectorOptions, Settings},
};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::RwLock;
use transaction::Transaction;

// BrewDB mounts support conditional overwrite. Never turn off the metadata
// boundaries or let GC remove WAL fences that a stalled writer could reuse.
fn gc_options() -> GarbageCollectorOptions {
    GarbageCollectorOptions {
        boundary_files_enabled: true,
        wal_fence_options: None,
        detach_options: None,
        ..Default::default()
    }
}

fn settings() -> Settings {
    Settings {
        garbage_collector_options: Some(gc_options()),
        ..Default::default()
    }
}

// Isolated test prefixes only. SlateDB logs task errors internally, so callers
// must also check which objects disappeared and what remains readable.
#[cfg(test)]
async fn run_gc_once(fs: Arc<dyn FileSystem>, prefix: &str) -> BrewResult<()> {
    let store = Arc::new(fs::SlateFileSystem::new(fs, prefix).map_err(io)?);
    let mut opts = gc_options();
    for dir in [
        &mut opts.wal_options,
        &mut opts.manifest_options,
        &mut opts.compactions_options,
        &mut opts.compacted_options,
    ]
    .into_iter()
    .flatten()
    {
        dir.min_age = std::time::Duration::ZERO;
    }
    opts.object_store_max_retries = Some(0);
    slatedb::admin::Admin::builder("db", store)
        .build()
        .run_gc_once(opts)
        .await
        .map_err(io)
}

fn io(e: impl std::fmt::Display) -> BrewError {
    BrewError::io_error(e.to_string())
}

/// One active writer per dedicated storage prefix. Close explicitly before handoff.
pub struct SlateLedger(Arc<Inner>);

struct Inner {
    db: Db,
    writer: Writer,
    // Concurrent commits share the barrier until durable. A new view takes
    // exclusive access only while pinning its native sequence, never across I/O.
    publication: RwLock<()>,
    failed: AtomicBool,
    closed: AtomicBool,
    released: AtomicBool,
}

impl Inner {
    async fn verify(&self) -> BrewResult<()> {
        self.check()?;
        self.writer.verify().await?;
        self.check()
    }
    fn check(&self) -> BrewResult<()> {
        if self.failed.load(Ordering::Acquire) || self.closed.load(Ordering::Acquire) {
            return Err(BrewError::io_error(
                "Ledger unavailable, reopen to resolve pending decisions",
            ));
        }
        Ok(())
    }
}

impl SlateLedger {
    /// Initialize an empty prefix. Interrupted initialization requires explicit recovery.
    pub async fn create(fs: Arc<dyn FileSystem>, prefix: &str) -> BrewResult<Self> {
        Self::connect(fs, prefix, true, false, settings()).await
    }
    /// Open an initialized prefix without silently replacing missing storage.
    pub async fn open(fs: Arc<dyn FileSystem>, prefix: &str) -> BrewResult<Self> {
        Self::connect(fs, prefix, false, false, settings()).await
    }
    /// Explicitly fence a remote owner. Stop legacy writers before first migration.
    /// A local prefix lock cannot be stolen, even by this operation.
    pub async fn takeover(fs: Arc<dyn FileSystem>, prefix: &str) -> BrewResult<Self> {
        Self::connect(fs, prefix, false, true, settings()).await
    }
    async fn connect(
        fs: Arc<dyn FileSystem>,
        prefix: &str,
        create: bool,
        takeover: bool,
        settings: Settings,
    ) -> BrewResult<Self> {
        let store: Arc<dyn ObjectStore> =
            Arc::new(fs::SlateFileSystem::new(fs.clone(), prefix).map_err(io)?);
        let lock = if fs
            .capabilities()
            .contains(brew_filesystem::FsCapabilities::PREFIX_LOCK)
        {
            let path = prefix.to_owned();
            Some(
                tokio::task::spawn_blocking(move || fs.try_lock(&path))
                    .await
                    .map_err(io)?
                    .map_err(|e| {
                        if e.kind() == std::io::ErrorKind::WouldBlock {
                            BrewError::already_exists("Ledger prefix locked")
                        } else {
                            io(e)
                        }
                    })?,
            )
        } else {
            None
        };
        let marker = Path::from("IDENTITY");
        let identity = if create {
            if store.list(None).try_next().await.map_err(io)?.is_some() {
                return Err(BrewError::invalid_input("Ledger prefix not empty"));
            }
            let mut id = codec::FORMAT.to_vec();
            id.extend(AttemptId::new_v7().to_bytes());
            store
                .put_opts(&marker, id.clone().into(), PutMode::Create.into())
                .await
                .map_err(io)?;
            id
        } else {
            let id = store
                .get(&marker)
                .await
                .map_err(io)?
                .bytes()
                .await
                .map_err(io)?;
            if !id.starts_with(codec::FORMAT) || id.len() != codec::FORMAT.len() + 16 {
                return Err(BrewError::corruption("unsupported Ledger identity"));
            }
            id.to_vec()
        };
        let (mut writer, epoch) = Writer::claim(store.clone(), lock, create, takeover).await?;
        let db = Db::builder("db", store)
            .with_epoch_claim(epoch)
            .with_settings(settings)
            .build()
            .await
            .map_err(io)?;
        let init = async {
            if create {
                let handle = db.put(codec::ID, identity.as_slice()).await.map_err(io)?;
                db.flush().await.map_err(io)?;
                handle.await_durable().await.map_err(io)?;
                writer.activate().await?;
            } else if db.get(codec::ID).await.map_err(io)?.as_deref() != Some(identity.as_slice()) {
                return Err(BrewError::corruption("Ledger identity mismatch"));
            }
            writer.verify().await
        }
        .await;
        if let Err(e) = init {
            let _ = db.close().await;
            return Err(e);
        }
        Ok(Self(Arc::new(Inner {
            db,
            writer,
            publication: RwLock::new(()),
            closed: AtomicBool::new(false),
            released: AtomicBool::new(false),
            failed: AtomicBool::new(false),
        })))
    }

    /// Drain admitted commits and release SlateDB resources.
    pub async fn close(&self) -> BrewResult<()> {
        let _guard = self.0.publication.write().await;
        if self.0.closed.swap(true, Ordering::AcqRel) {
            return if self.0.released.load(Ordering::Acquire) {
                Ok(())
            } else {
                Err(BrewError::io_error("Ledger release incomplete"))
            };
        }
        self.0.db.close().await.map_err(io)?;
        self.0.writer.release().await?;
        self.0.released.store(true, Ordering::Release);
        Ok(())
    }

    async fn pin(&self, isolation: IsolationLevel) -> BrewResult<DbTransaction> {
        self.0.verify().await?;
        let _guard = self.0.publication.write().await;
        self.0.check()?;
        self.0.db.begin(isolation).map_err(io)
    }

    async fn view(&self, attempt: Option<AttemptId>) -> BrewResult<Transaction> {
        self.0.verify().await?;
        let (txn, snapshot) = {
            let _guard = self.0.publication.write().await;
            self.0.check()?;
            let isolation = if attempt.is_some() {
                IsolationLevel::SerializableSnapshot
            } else {
                IsolationLevel::Snapshot
            };
            (
                self.0.db.begin(isolation).map_err(io)?,
                self.0.db.snapshot().map_err(io)?,
            )
        };
        // A separate pinned read avoids creating an SSI dependency on every writer.
        let revision = snapshot
            .get_key_value(codec::LATEST)
            .await
            .map_err(io)?
            .map(|row| codec::revision(row.seq))
            .transpose()?;
        Ok(Transaction::new(self.0.clone(), txn, attempt, revision))
    }
}

impl LedgerRead for SlateLedger {
    fn get<'a>(&'a self, key: &'a Key) -> LedgerFuture<'a, Option<Record>> {
        Box::pin(async move {
            codec::validate(key)?;
            self.pin(IsolationLevel::Snapshot)
                .await?
                .get_key_value(codec::encode(key))
                .await
                .map_err(io)?
                .map(transaction::record)
                .transpose()
        })
    }
    fn scan<'a>(&'a self, options: &'a ScanOptions) -> LedgerFuture<'a, ScanResult> {
        Box::pin(async move {
            if options.after.is_some() {
                return Err(BrewError::invalid_input("resume on a snapshot"));
            }
            self.view(None).await?.scan(options).await
        })
    }
}

impl Ledger for SlateLedger {
    fn revision(&self) -> LedgerFuture<'_, Option<Revision>> {
        Box::pin(async move {
            self.pin(IsolationLevel::Snapshot)
                .await?
                .get_key_value(codec::LATEST)
                .await
                .map_err(io)?
                .map(|row| codec::revision(row.seq))
                .transpose()
        })
    }
    fn snapshot(&self) -> LedgerFuture<'_, Box<dyn LedgerRead>> {
        Box::pin(async move { Ok(Box::new(self.view(None).await?) as Box<dyn LedgerRead>) })
    }
    fn begin(&self, attempt: AttemptId) -> LedgerFuture<'_, Box<dyn LedgerTransaction>> {
        Box::pin(async move {
            if attempt.is_nil() {
                return Err(BrewError::invalid_input("nil attempt"));
            }
            Ok(Box::new(self.view(Some(attempt)).await?) as Box<dyn LedgerTransaction>)
        })
    }
    fn decision(&self, id: AttemptId) -> LedgerFuture<'_, Option<Decision>> {
        Box::pin(async move {
            self.pin(IsolationLevel::Snapshot)
                .await?
                .get_key_value(codec::attempt_key(id))
                .await
                .map_err(io)?
                .map(|row| codec::outcome(row, None))
                .transpose()
        })
    }
}

impl std::fmt::Debug for SlateLedger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SlateLedger").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use brew_filesystem::MemoryFileSystem;
    use brew_ledger::{Namespace, WriteOp};
    use slatedb::config::{FlushOptions, FlushType};
    use std::time::Duration;

    #[test]
    fn compaction_preserves_native_revisions() -> Result<(), Box<dyn std::error::Error>> {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?
            .block_on(async {
                tokio::time::timeout(Duration::from_secs(60), check_compaction()).await??;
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
        let db = SlateLedger::connect(fs.clone(), "compact", true, false, opts).await?;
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
