//! Embedded Ledger using SlateDB's native MVCC snapshots and serializable transactions.
mod codec;
mod fs;
mod gc;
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
use slatedb::{Db, DbTransaction, IsolationLevel, config::Settings};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::RwLock;
use transaction::Transaction;

fn settings() -> Settings {
    Settings {
        garbage_collector_options: Some(gc::options()),
        ..Default::default()
    }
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
