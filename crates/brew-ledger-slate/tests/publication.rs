//! Stop a real WAL write between SlateDB's in-memory commit and durable publication.
use brew_common::AttemptId;
use brew_filesystem::{FileSystem, FsCapabilities, MemoryFileSystem, Object, ObjectMeta};
use brew_ledger::{Decision, Key, Ledger, Namespace, WriteOp};
use brew_ledger_slate::SlateLedger;
use std::{
    io::Result,
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::Notify;

struct DelayedWal {
    inner: MemoryFileSystem,
    armed: AtomicBool,
    entered: Notify,
    resume: Notify,
}

impl DelayedWal {
    async fn intercept(&self, key: &str) {
        if key.contains("/wal/") && self.armed.swap(false, Ordering::AcqRel) {
            self.entered.notify_one();
            self.resume.notified().await;
        }
    }
}

#[async_trait::async_trait]
impl FileSystem for DelayedWal {
    fn capabilities(&self) -> FsCapabilities {
        self.inner.capabilities()
    }
    async fn put_immutable(&self, k: &str, v: &[u8]) -> Result<String> {
        self.intercept(k).await;
        self.inner.put_immutable(k, v).await
    }
    async fn overwrite(&self, k: &str, v: &[u8]) -> Result<String> {
        self.intercept(k).await;
        self.inner.overwrite(k, v).await
    }
    async fn compare_and_swap(&self, k: &str, expected: &str, v: &[u8]) -> Result<String> {
        self.inner.compare_and_swap(k, expected, v).await
    }
    async fn get_if_changed(&self, k: &str, v: Option<&str>) -> Result<Option<Object>> {
        self.inner.get_if_changed(k, v).await
    }
    async fn metadata(&self, k: &str) -> Result<ObjectMeta> {
        self.inner.metadata(k).await
    }
    async fn read_range_into(&self, k: &str, r: Range<u64>, dst: &mut [u8]) -> Result<()> {
        self.inner.read_range_into(k, r, dst).await
    }
    async fn list(&self, k: &str) -> Result<Vec<String>> {
        self.inner.list(k).await
    }
    async fn delete(&self, k: &str) -> Result<()> {
        self.inner.delete(k).await
    }
}

#[test]
fn cancelled_caller_cannot_publish_an_unflushed_transaction() {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            tokio::time::timeout(Duration::from_secs(20), exercise())
                .await
                .unwrap()
        });
}

async fn exercise() {
    let fs = Arc::new(DelayedWal {
        inner: MemoryFileSystem::new().await.unwrap(),
        armed: AtomicBool::new(false),
        entered: Notify::new(),
        resume: Notify::new(),
    });
    let db = SlateLedger::create(fs.clone(), "publication")
        .await
        .unwrap();
    let prior = db.snapshot().await.unwrap();
    let id = AttemptId::from_u128(11);
    let key = Key {
        namespace: Namespace::System,
        key: b"key".to_vec(),
    };
    let mut txn = db.begin(id).await.unwrap();
    txn.apply(
        key.clone(),
        WriteOp::Put {
            expected: None,
            value: vec![1],
        },
    )
    .unwrap();
    fs.armed.store(true, Ordering::Release);
    let caller = tokio::spawn(txn.commit());
    fs.entered.notified().await;
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    assert!(prior.get(&key).await.unwrap().is_none());
    let mut current = db.snapshot();
    let mut decision = db.decision(id);
    assert!(futures_util::poll!(&mut current).is_pending());
    assert!(futures_util::poll!(&mut decision).is_pending());
    fs.resume.notify_one();
    let (current, decision) = futures_util::future::join(current, decision).await;
    let Some(Decision::Committed(rev)) = decision.unwrap() else {
        panic!("missing durable decision")
    };
    assert_eq!(
        current.unwrap().get(&key).await.unwrap().unwrap().revision,
        Some(rev)
    );
    assert!(prior.get(&key).await.unwrap().is_none());
    db.close().await.unwrap();
}
