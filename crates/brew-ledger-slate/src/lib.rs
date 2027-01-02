//! Embedded Ledger using SlateDB's native MVCC snapshots and serializable transactions.
mod codec;
mod fs;
mod gc;
mod metrics;
mod transaction;
mod writer;
use brew_common::metrics::MetricsRegistry;
use brew_ledger::metrics::{LedgerMetrics, Operation};
use writer::Writer;

use brew_common::{BrewError, BrewResult};
use brew_filesystem::FileSystem;
use brew_ledger::{
    Decision, Key, Ledger, LedgerFuture, LedgerRead, LedgerTransaction, Record, Revision,
    ScanOptions, ScanResult, TxnId,
};
use futures_util::TryStreamExt;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, path::Path};
use slatedb::{CloseReason, Db, DbStatus, DbTransaction, IsolationLevel, config::Settings};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::{RwLock, watch};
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
    metrics: LedgerMetrics,
    db: Db,
    status: watch::Receiver<DbStatus>,
    writer: Writer,
    // Concurrent commits share the barrier until durable. A new view takes
    // exclusive access only while pinning its native sequence, never across I/O.
    publication: RwLock<()>,
    failed: AtomicBool,
    closed: AtomicBool,
    released: AtomicBool,
}

impl Inner {
    // SlateDB publishes the terminal reason once. Borrow only that field,
    // never clone a manifest or hold a watch reference across I/O.
    fn close_reason(&self) -> Option<CloseReason> {
        let reason = self.status.borrow().close_reason;
        if reason == Some(CloseReason::Fenced) {
            self.metrics.fenced();
        }
        reason
    }

    fn check(&self) -> BrewResult<()> {
        if let Some(reason) = self.close_reason() {
            return Err(BrewError::io_error(format!("SlateDB closed: {reason:?}")));
        }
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
        Self::connect(fs, prefix, true, false, settings(), None).await
    }
    /// Open an initialized prefix without silently replacing missing storage.
    pub async fn open(fs: Arc<dyn FileSystem>, prefix: &str) -> BrewResult<Self> {
        Self::connect(fs, prefix, false, false, settings(), None).await
    }
    /// Explicitly fence a remote owner. Stop legacy writers before first migration.
    /// A local prefix lock cannot be stolen, even by this operation.
    ///
    /// Stop routing requests to the old instance before using the successor.
    /// The old handle can serve stale reads until SlateDB observes the fence.
    /// Resolve outstanding transactions on the returned handle.
    pub async fn takeover(fs: Arc<dyn FileSystem>, prefix: &str) -> BrewResult<Self> {
        Self::connect(fs, prefix, false, true, settings(), None).await
    }
    /// Like [Self::create], with Ledger observations in a fresh registry.
    pub async fn create_with_metrics(
        fs: Arc<dyn FileSystem>,
        prefix: &str,
        registry: &mut MetricsRegistry,
    ) -> BrewResult<Self> {
        Self::connect(fs, prefix, true, false, settings(), Some(registry)).await
    }
    /// Like [Self::open], with Ledger observations in a fresh registry.
    pub async fn open_with_metrics(
        fs: Arc<dyn FileSystem>,
        prefix: &str,
        registry: &mut MetricsRegistry,
    ) -> BrewResult<Self> {
        Self::connect(fs, prefix, false, false, settings(), Some(registry)).await
    }
    /// Like [Self::takeover], with Ledger observations in a fresh registry.
    pub async fn takeover_with_metrics(
        fs: Arc<dyn FileSystem>,
        prefix: &str,
        registry: &mut MetricsRegistry,
    ) -> BrewResult<Self> {
        Self::connect(fs, prefix, false, true, settings(), Some(registry)).await
    }
    async fn connect(
        fs: Arc<dyn FileSystem>,
        prefix: &str,
        create: bool,
        takeover: bool,
        settings: Settings,
        registry: Option<&mut MetricsRegistry>,
    ) -> BrewResult<Self> {
        // Reject duplicate descriptors before touching IDENTITY or OWNER.
        let (metrics, recorder, publish) = if let Some(registry) = registry {
            let mut group = MetricsRegistry::new();
            let metrics = LedgerMetrics::register_persistent(&mut group, "slate")?;
            let recorder = metrics::register(&mut group)?;
            (
                metrics,
                Some(recorder),
                Some(registry.prepare_merge(group)?),
            )
        } else {
            (LedgerMetrics::default(), None, None)
        };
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
            id.extend(brew_common::id::generate_uuid_v7_u128().to_be_bytes());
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
        let mut builder = Db::builder("db", store);
        if let Some(recorder) = recorder {
            builder = builder.with_metrics_recorder(recorder);
        }
        let db = builder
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
        if let Some(publish) = publish {
            publish();
        }
        Ok(Self(Arc::new(Inner {
            metrics,
            status: db.subscribe(),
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
        let result = self.0.db.close().await;
        self.0.close_reason();
        result.map_err(io)?;
        self.0.writer.release().await?;
        self.0.released.store(true, Ordering::Release);
        Ok(())
    }

    async fn pin(&self, isolation: IsolationLevel) -> BrewResult<DbTransaction> {
        let _guard = self.0.publication.write().await;
        self.0.check()?;
        self.0.db.begin(isolation).map_err(io)
    }

    async fn view(&self, txn_id: Option<TxnId>) -> BrewResult<Transaction> {
        let (txn, snapshot) = {
            let _guard = self.0.publication.write().await;
            self.0.check()?;
            let isolation = if txn_id.is_some() {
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
        Ok(Transaction::new(self.0.clone(), txn, txn_id, revision))
    }
}

impl LedgerRead for SlateLedger {
    fn get<'a>(&'a self, key: &'a Key) -> LedgerFuture<'a, Option<Record>> {
        Box::pin(self.0.metrics.observe(Operation::Get, async move {
            codec::validate(key)?;
            self.pin(IsolationLevel::Snapshot)
                .await?
                .get_key_value(codec::encode(key))
                .await
                .map_err(io)?
                .map(transaction::record)
                .transpose()
        }))
    }
    fn scan<'a>(&'a self, options: &'a ScanOptions) -> LedgerFuture<'a, ScanResult> {
        Box::pin(self.0.metrics.observe(Operation::Scan, async move {
            if options.after.is_some() {
                return Err(BrewError::invalid_input("resume on a snapshot"));
            }
            self.view(None).await?.page(options).await
        }))
    }
}

impl Ledger for SlateLedger {
    fn revision(&self) -> LedgerFuture<'_, Option<Revision>> {
        Box::pin(self.0.metrics.observe(Operation::Revision, async move {
            self.pin(IsolationLevel::Snapshot)
                .await?
                .get_key_value(codec::LATEST)
                .await
                .map_err(io)?
                .map(|row| codec::revision(row.seq))
                .transpose()
        }))
    }
    fn snapshot(&self) -> LedgerFuture<'_, Box<dyn LedgerRead>> {
        Box::pin(self.0.metrics.observe(Operation::Snapshot, async move {
            let mut view = self.view(None).await?;
            view.active = Some(self.0.metrics.active(false));
            Ok(Box::new(view) as Box<dyn LedgerRead>)
        }))
    }
    fn begin(&self, txn_id: TxnId) -> LedgerFuture<'_, Box<dyn LedgerTransaction>> {
        Box::pin(self.0.metrics.observe(Operation::Begin, async move {
            if txn_id.is_nil() {
                return Err(BrewError::invalid_input("nil transaction ID"));
            }
            let mut view = self.view(Some(txn_id)).await?;
            view.active = Some(self.0.metrics.active(true));
            Ok(Box::new(view) as Box<dyn LedgerTransaction>)
        }))
    }
    fn decision(&self, id: TxnId) -> LedgerFuture<'_, Option<Decision>> {
        Box::pin(self.0.metrics.observe(Operation::Decision, async move {
            self.pin(IsolationLevel::Snapshot)
                .await?
                .get_key_value(codec::decision_key(id))
                .await
                .map_err(io)?
                .map(|row| codec::outcome(row, None))
                .transpose()
        }))
    }
}

impl std::fmt::Debug for SlateLedger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SlateLedger").finish_non_exhaustive()
    }
}
