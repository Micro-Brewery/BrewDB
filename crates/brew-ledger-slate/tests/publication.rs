//! Stop a WAL write or an ownership acknowledgement at a controlled boundary.
use brew_common::AttemptId;
use brew_filesystem::{FileSystem, FsCapabilities, MemoryFileSystem, Object, ObjectMeta};
use brew_ledger::{Decision, Key, Ledger, LedgerRead, Namespace, ScanOptions, WriteOp};
use brew_ledger_slate::SlateLedger;
use std::{
    io::Result,
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio::sync::Notify;

struct DelayedStore {
    inner: MemoryFileSystem,
    armed: AtomicBool,
    delay_owner: bool,
    owner_requests: AtomicUsize,
    entered: Notify,
    resume: Notify,
}

impl DelayedStore {
    fn count_request(&self, key: &str) {
        if key.ends_with("/OWNER") {
            self.owner_requests.fetch_add(1, Ordering::Relaxed);
        }
    }

    async fn intercept(&self, key: &str) {
        let selected = if self.delay_owner {
            key.ends_with("/OWNER")
        } else {
            key.contains("/wal/")
        };
        if selected && self.armed.swap(false, Ordering::AcqRel) {
            self.entered.notify_one();
            self.resume.notified().await;
        }
    }
}

#[async_trait::async_trait]
impl FileSystem for DelayedStore {
    fn capabilities(&self) -> FsCapabilities {
        self.inner.capabilities()
    }
    async fn put_immutable(&self, k: &str, v: &[u8]) -> Result<String> {
        self.count_request(k);
        self.intercept(k).await;
        self.inner.put_immutable(k, v).await
    }
    async fn overwrite(&self, k: &str, v: &[u8]) -> Result<String> {
        self.count_request(k);
        self.intercept(k).await;
        self.inner.overwrite(k, v).await
    }
    async fn compare_and_swap(&self, k: &str, expected: &str, v: &[u8]) -> Result<String> {
        self.count_request(k);
        let version = self.inner.compare_and_swap(k, expected, v).await?;
        self.intercept(k).await;
        Ok(version)
    }
    async fn get_if_changed(&self, k: &str, v: Option<&str>) -> Result<Option<Object>> {
        self.count_request(k);
        self.inner.get_if_changed(k, v).await
    }
    async fn metadata(&self, k: &str) -> Result<ObjectMeta> {
        self.count_request(k);
        self.inner.metadata(k).await
    }
    async fn read_range_into(&self, k: &str, r: Range<u64>, dst: &mut [u8]) -> Result<()> {
        self.count_request(k);
        self.inner.read_range_into(k, r, dst).await
    }
    async fn list(&self, k: &str) -> Result<Vec<String>> {
        self.count_request(k);
        self.inner.list(k).await
    }
    async fn delete(&self, k: &str) -> Result<()> {
        self.count_request(k);
        self.inner.delete(k).await
    }
}

fn run(test: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            tokio::time::timeout(Duration::from_secs(20), test)
                .await
                .unwrap()
        });
}

async fn store(delay_owner: bool) -> Arc<DelayedStore> {
    Arc::new(DelayedStore {
        delay_owner,
        owner_requests: AtomicUsize::new(0),
        inner: MemoryFileSystem::new().await.unwrap(),
        armed: AtomicBool::new(false),
        entered: Notify::new(),
        resume: Notify::new(),
    })
}

async fn exercise() {
    let fs = store(false).await;
    let mut registry = brew_common::metrics::MetricsRegistry::new();
    let db = SlateLedger::create_with_metrics(fs.clone(), "publication", &mut registry)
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
    // The detached task may still be updating its counters after releasing
    // the publication barrier. Wait within the test's outer timeout.
    loop {
        let sample = registry
            .collect()
            .unwrap()
            .samples
            .into_iter()
            .find(|s| {
                s.descriptor.name == "ledger.transactions"
                    && s.descriptor.labels.contains(&("result", "committed"))
            })
            .unwrap();
        if sample.value == brew_common::metrics::MetricValue::Counter(1) {
            break;
        }
        tokio::task::yield_now().await;
    }
    db.close().await.unwrap();
}

#[test]
fn cancelled_caller_cannot_publish_an_unflushed_transaction() {
    run(exercise());
}

#[test]
fn stalled_open_cannot_fence_its_successor() {
    run(async {
        let fs = store(true).await;
        SlateLedger::create(fs.clone(), "delayed")
            .await
            .unwrap()
            .close()
            .await
            .unwrap();
        fs.armed.store(true, Ordering::Release);
        let opener = tokio::spawn(SlateLedger::open(fs.clone(), "delayed"));
        fs.entered.notified().await;
        // OWNER changed, but the old opener has not claimed its SlateDB epoch yet.
        let successor = SlateLedger::takeover(fs.clone(), "delayed").await.unwrap();
        fs.resume.notify_one();
        assert!(opener.await.unwrap().is_err());
        assert!(SlateLedger::open(fs.clone(), "delayed").await.is_err());
        let id = AttemptId::from_u128(12);
        let mut tx = successor.begin(id).await.unwrap();
        tx.apply(
            Key {
                namespace: Namespace::System,
                key: b"new".to_vec(),
            },
            WriteOp::Put {
                expected: None,
                value: vec![2],
            },
        )
        .unwrap();
        let result = tx.commit().await.unwrap();
        assert!(matches!(result, Decision::Committed(_)));
        successor.close().await.unwrap();
        let reopened = SlateLedger::open(fs, "delayed").await.unwrap();
        assert_eq!(reopened.decision(id).await.unwrap(), Some(result));
        reopened.close().await.unwrap();
    });
}

#[test]
fn takeover_fences_a_stalled_wal_writer() {
    run(async {
        let fs = store(false).await;
        let first = SlateLedger::create(fs.clone(), "walrace").await.unwrap();
        let id = AttemptId::from_u128(13);
        let key = Key {
            namespace: Namespace::System,
            key: b"pending".to_vec(),
        };
        let mut tx = first.begin(id).await.unwrap();
        tx.apply(
            key.clone(),
            WriteOp::Put {
                expected: None,
                value: vec![3],
            },
        )
        .unwrap();
        fs.armed.store(true, Ordering::Release);
        let pending = tokio::spawn(tx.commit());
        fs.entered.notified().await;
        // The old write has not reached storage. The successor must fence it
        // before deciding that recovery is complete.
        let second = SlateLedger::takeover(fs.clone(), "walrace").await.unwrap();
        fs.resume.notify_one();
        assert!(pending.await.unwrap().is_err());
        let _ = first.close().await;
        assert_eq!(second.decision(id).await.unwrap(), None);
        assert!(second.get(&key).await.unwrap().is_none());
        second.close().await.unwrap();
        let third = SlateLedger::open(fs, "walrace").await.unwrap();
        assert_eq!(third.decision(id).await.unwrap(), None);
        assert!(third.get(&key).await.unwrap().is_none());
        third.close().await.unwrap();
    });
}

#[test]
fn owner_requests_are_limited_to_writer_lifecycle() {
    run(async {
        let fs = store(false).await;
        let ledger = SlateLedger::create(fs.clone(), "hot").await.unwrap();
        let before = fs.owner_requests.load(Ordering::Relaxed);
        assert!(before > 0);
        let key = Key {
            namespace: Namespace::System,
            key: b"key".to_vec(),
        };
        let options = ScanOptions {
            namespace: Namespace::System,
            prefix: vec![],
            after: None,
            limit: 1,
        };
        let mut expected = None;
        for i in 1..=4 {
            let id = AttemptId::from_u128(i);
            let mut tx = ledger.begin(id).await.unwrap();
            assert_eq!(
                tx.get(&key).await.unwrap().and_then(|r| r.revision),
                expected
            );
            assert_eq!(tx.scan(&options).await.unwrap().revision, expected);
            tx.apply(
                key.clone(),
                WriteOp::Put {
                    expected,
                    value: vec![i as u8],
                },
            )
            .unwrap();
            let decision = tx.commit().await.unwrap();
            let Decision::Committed(rev) = decision else {
                panic!("unexpected conflict")
            };
            expected = Some(rev);
            assert_eq!(ledger.decision(id).await.unwrap(), Some(decision));
            assert_eq!(ledger.revision().await.unwrap(), expected);
            let snapshot = ledger.snapshot().await.unwrap();
            for view in [&ledger as &dyn LedgerRead, snapshot.as_ref()] {
                assert_eq!(view.get(&key).await.unwrap().unwrap().revision, expected);
                assert_eq!(view.scan(&options).await.unwrap().revision, expected);
            }
            assert_eq!(fs.owner_requests.load(Ordering::Relaxed), before);
        }
        ledger.close().await.unwrap();
        assert!(fs.owner_requests.load(Ordering::Relaxed) > before);
    });
}

#[test]
fn takeover_recovers_commit_acknowledged_after_owner_cas() {
    run(async {
        let fs = store(true).await;
        let first = SlateLedger::create(fs.clone(), "handoff").await.unwrap();
        fs.armed.store(true, Ordering::Release);
        let takeover = tokio::spawn(SlateLedger::takeover(fs.clone(), "handoff"));
        // compare_and_swap has persisted OWNER but the new writer has not
        // received its tag yet, so it cannot have claimed the SlateDB epoch.
        fs.entered.notified().await;
        let id = AttemptId::from_u128(14);
        let key = Key {
            namespace: Namespace::System,
            key: b"acknowledged".to_vec(),
        };
        let mut tx = first.begin(id).await.unwrap();
        tx.apply(
            key.clone(),
            WriteOp::Put {
                expected: None,
                value: vec![4],
            },
        )
        .unwrap();
        let committed = tx.commit().await.unwrap();
        let Decision::Committed(revision) = committed else {
            panic!("unexpected conflict")
        };
        let record = first.get(&key).await.unwrap().unwrap();
        assert_eq!(record.revision, Some(revision));
        assert_eq!(record.value, [4]);
        let rejected = AttemptId::from_u128(15);
        let mut stale = first.begin(rejected).await.unwrap();
        stale.apply(key.clone(), WriteOp::Delete(revision)).unwrap();
        fs.resume.notify_one();
        let second = takeover.await.unwrap().unwrap();
        assert!(stale.commit().await.is_err());
        assert!(first.get(&key).await.is_err());
        let _ = first.close().await;
        assert!(SlateLedger::open(fs.clone(), "handoff").await.is_err());
        assert_eq!(second.decision(id).await.unwrap(), Some(committed));
        assert_eq!(second.decision(rejected).await.unwrap(), None);
        assert_eq!(second.get(&key).await.unwrap().unwrap(), record);
        second.close().await.unwrap();
        let reopened = SlateLedger::open(fs, "handoff").await.unwrap();
        assert_eq!(reopened.decision(id).await.unwrap(), Some(committed));
        assert_eq!(reopened.decision(rejected).await.unwrap(), None);
        assert_eq!(reopened.get(&key).await.unwrap().unwrap(), record);
        reopened.close().await.unwrap();
    });
}
