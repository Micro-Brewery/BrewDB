//! Pause a native epoch claim across manifest reclamation, below Ledger's
//! separate admission checks. Verify the storage protocol itself rejects it.
use super::SlateFileSystem;
use brew_filesystem::{FileSystem, FsCapabilities, MemoryFileSystem, Object, ObjectMeta};
use slatedb::{Db, admin::Admin, config::EpochClaim};
use std::{
    io::{ErrorKind, Result},
    ops::Range,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::sync::Notify;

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
    async fn put_immutable(&self, key: &str, data: &[u8]) -> Result<String> {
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
    async fn compare_and_swap(&self, k: &str, v: &str, data: &[u8]) -> Result<String> {
        if k == BOUNDARY && self.faults.reject.load(Ordering::SeqCst) {
            self.faults.rejected.store(true, Ordering::SeqCst);
            return Err(ErrorKind::PermissionDenied.into());
        }
        self.inner.compare_and_swap(k, v, data).await
    }
    async fn overwrite(&self, k: &str, data: &[u8]) -> Result<String> {
        self.inner.overwrite(k, data).await
    }
    async fn metadata(&self, k: &str) -> Result<ObjectMeta> {
        self.inner.metadata(k).await
    }
    async fn get_if_changed(&self, k: &str, v: Option<&str>) -> Result<Option<Object>> {
        self.inner.get_if_changed(k, v).await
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
fn manifest_boundary_protects_stalled_writer_and_failed_cas() {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            tokio::time::timeout(Duration::from_secs(30), exercise())
                .await
                .unwrap();
        });
}

async fn exercise() {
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
    crate::run_gc_once(fs.clone(), "test").await.unwrap();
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
    crate::run_gc_once(fs.clone(), "test").await.unwrap();
    assert!(f.rejected.load(Ordering::SeqCst));
    assert_eq!(fs.get(BOUNDARY).await.unwrap().bytes, initial);
    assert_eq!(fs.list(MANIFESTS).await.unwrap(), before);
    f.reject.store(false, Ordering::SeqCst);
    crate::run_gc_once(fs.clone(), "test").await.unwrap();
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
    crate::run_gc_once(fs.clone(), "test").await.unwrap();
    assert!(!fs.list(MANIFESTS).await.unwrap().contains(target));
}
