//! Black-box tests shared by the three stores. Only C9 requires a local process.
use brew_filesystem::{
    FileId, FileSystem, MemoryFileSystem, Object, ObjectMeta, probe_conditional_writes,
};
use std::{
    io::{ErrorKind, Result},
    ops::Range,
    sync::Barrier,
    thread,
    time::{Duration, UNIX_EPOCH},
};

enum Fault<'a> {
    IgnoreCreate,
    IgnoreMatch,
    Reissue,
    DropReply,
    Duplicate,
    LoseWrite,
    Delayed(&'a Barrier, &'a Barrier),
    Stale(&'a Object),
    False304,
    ClockSkew,
}
struct Proxy<'a>(&'a dyn FileSystem, Fault<'a>);
#[async_trait::async_trait]
impl FileSystem for Proxy<'_> {
    fn capabilities(&self) -> brew_filesystem::FsCapabilities {
        self.0.capabilities()
    }
    async fn put_immutable(&self, k: &str, d: &[u8]) -> Result<String> {
        match self.1 {
            Fault::IgnoreCreate => self.0.delete(k).await?,
            // Model an acknowledged but non-persistent write after restart.
            Fault::LoseWrite => return Ok("volatile".into()),
            _ => {}
        }
        let v = self.0.put_immutable(k, d).await?;
        if matches!(self.1, Fault::DropReply) {
            return Err(ErrorKind::TimedOut.into());
        }
        Ok(v)
    }
    async fn compare_and_swap(&self, k: &str, v: &str, d: &[u8]) -> Result<String> {
        match self.1 {
            Fault::Delayed(entered, release) => {
                entered.wait();
                release.wait();
            }
            Fault::IgnoreMatch => {
                return self
                    .0
                    .compare_and_swap(k, &self.0.metadata(k).await?.version, d)
                    .await;
            }
            _ => {}
        }
        let next = self.0.compare_and_swap(k, v, d).await?;
        match self.1 {
            Fault::DropReply => Err(ErrorKind::TimedOut.into()),
            Fault::Reissue => Ok(v.to_owned()),
            Fault::Duplicate => {
                assert!(conflict(self.0.compare_and_swap(k, v, d).await));
                Ok(next)
            }
            _ => Ok(next),
        }
    }
    async fn get_if_changed(&self, k: &str, v: Option<&str>) -> Result<Option<Object>> {
        match self.1 {
            Fault::Stale(old) => Ok(Some(old.clone())),
            Fault::False304 if v.is_some() => Ok(None),
            Fault::ClockSkew => {
                let mut obj = self.0.get(k).await?;
                obj.meta.modified = UNIX_EPOCH;
                Ok(Some(obj))
            }
            _ => self.0.get_if_changed(k, v).await,
        }
    }
    async fn metadata(&self, k: &str) -> Result<ObjectMeta> {
        self.0.metadata(k).await
    }
    async fn read_range_into(&self, k: &str, r: Range<u64>, d: &mut [u8]) -> Result<()> {
        self.0.read_range_into(k, r, d).await
    }
    async fn list(&self, k: &str) -> Result<Vec<String>> {
        self.0.list(k).await
    }
    async fn delete(&self, k: &str) -> Result<()> {
        self.0.delete(k).await
    }
}
// The test driver intentionally uses separate OS threads at the race barriers.
use futures_executor::block_on as wait;
fn conflict(r: Result<String>) -> bool {
    r.is_err_and(|e| e.kind() == ErrorKind::AlreadyExists)
}
fn visible(s: &dyn FileSystem, k: &str, v: &str, d: &[u8]) -> bool {
    wait(s.get(k)).is_ok_and(|obj| obj.bytes == d && obj.meta.version == v)
}
fn polling(s: &dyn FileSystem, k: &str, old: &str, v: &str, d: &[u8]) -> bool {
    matches!(wait(s.get_if_changed(k, Some(v))), Ok(None))
        && matches!(wait(s.get_if_changed(k,Some(old))),Ok(Some(obj)) if obj.bytes==d && obj.meta.version==v)
}
fn clock_ok(old: &Object, new: &Object) -> bool {
    // HTTP Last-Modified has second precision.
    new.meta.modified + Duration::from_secs(1) >= old.meta.modified
}
fn race(a: &dyn FileSystem, b: &dyn FileSystem, k: &str, v: Option<&str>) -> (String, [u8; 1]) {
    let start = Barrier::new(2);
    let write = |s: &dyn FileSystem, d: [u8; 1]| {
        start.wait();
        (
            match v {
                None => wait(s.put_immutable(k, &d)),
                Some(old) => wait(s.compare_and_swap(k, old, &d)),
            },
            d,
        )
    };
    let (left, right) = thread::scope(|scope| {
        let rt = tokio::runtime::Handle::try_current().ok();
        let first = scope.spawn(move || {
            let _entered = rt.as_ref().map(|r| r.enter());
            write(a, [if v.is_some() { 3 } else { 1 }])
        });
        let second = write(b, [if v.is_some() { 4 } else { 2 }]);
        (first.join().unwrap(), second)
    });
    match (left, right) {
        ((Ok(next), d), (Err(e), _)) | ((Err(e), _), (Ok(next), d))
            if e.kind() == ErrorKind::AlreadyExists =>
        {
            (next, d)
        }
        other => panic!("expected one winner and one conflict, got {other:?}"),
    }
}
fn contract(a: &dyn FileSystem, b: &dyn FileSystem) {
    wait(probe_conditional_writes(a)).unwrap();
    for _ in 0..8 {
        let k = FileId::new_v7().to_string();
        let (v, d) = race(a, b, &k, None);
        assert!(visible(a, &k, &v, &d) && visible(b, &k, &v, &d));
        let initial = wait(b.get(&k)).unwrap();
        let (next, data) = race(a, b, &k, Some(&v));
        assert_ne!(v, next);
        assert!(conflict(wait(a.compare_and_swap(&k, &v, b"stale"))));
        assert!(visible(a, &k, &next, &data) && visible(b, &k, &next, &data));
        assert!(clock_ok(&initial, &wait(a.get(&k)).unwrap()));
        assert!(polling(b, &k, &v, &next, &data));
        let final_v = wait(b.compare_and_swap(&k, &next, b"final")).unwrap();
        assert_ne!(v, final_v);
        assert!(visible(a, &k, &final_v, b"final"));
        assert!(conflict(wait(a.compare_and_swap(&k, &v, b"late"))));
        wait(a.delete(&k)).unwrap();
    }
    let k = FileId::new_v7().to_string();
    let v = wait(Proxy(a, Fault::DropReply).ensure_immutable(&k, b"first")).unwrap();
    let entered = Barrier::new(2);
    let release = Barrier::new(2);
    let slow = Proxy(a, Fault::Delayed(&entered, &release));
    let next = thread::scope(|scope| {
        let rt = tokio::runtime::Handle::try_current().ok();
        let (key, version) = (&k, &v);
        let pending = scope.spawn(move || {
            let _entered = rt.as_ref().map(|r| r.enter());
            wait(slow.compare_and_swap(key, version, b"late"))
        });
        entered.wait();
        let result = wait(b.compare_and_swap(&k, &v, b"second"));
        release.wait();
        assert!(conflict(pending.join().unwrap()));
        result.unwrap()
    });
    let last = wait(Proxy(a, Fault::Duplicate).compare_and_swap(&k, &next, b"third")).unwrap();
    assert_eq!(
        wait(Proxy(b, Fault::DropReply).compare_and_swap(&k, &last, b"fourth"))
            .unwrap_err()
            .kind(),
        ErrorKind::TimedOut
    );
    assert!(conflict(wait(a.compare_and_swap(&k, &last, b"retry"))));
    assert_eq!(wait(a.get(&k)).unwrap().bytes, b"fourth");
    wait(a.delete(&k)).unwrap();
}
#[test]
fn broken_backends_are_detected() {
    let s = wait(MemoryFileSystem::new()).unwrap();
    for fault in [
        Fault::IgnoreCreate,
        Fault::IgnoreMatch,
        Fault::Reissue,
        Fault::LoseWrite,
    ] {
        assert_eq!(
            wait(probe_conditional_writes(&Proxy(&s, fault)))
                .unwrap_err()
                .kind(),
            ErrorKind::Unsupported
        );
    }
    let v = wait(Proxy(&s, Fault::LoseWrite).put_immutable("lost", b"x")).unwrap();
    assert!(!visible(&s, "lost", &v, b"x"));
    let old = wait(s.put_immutable("key", b"old")).unwrap();
    let initial = wait(s.get("key")).unwrap();
    let new = wait(s.compare_and_swap("key", &old, b"new")).unwrap();
    assert!(!visible(
        &Proxy(&s, Fault::Stale(&initial)),
        "key",
        &new,
        b"new"
    ));
    assert!(!polling(
        &Proxy(&s, Fault::False304),
        "key",
        &old,
        &new,
        b"new"
    ));
    assert!(!clock_ok(
        &initial,
        &wait(Proxy(&s, Fault::ClockSkew).get("key")).unwrap()
    ));
}
#[test]
fn memory() {
    let s = wait(MemoryFileSystem::new()).unwrap();
    contract(&s, &s);
}
#[cfg(unix)]
#[test]
fn local() {
    let root = std::env::temp_dir().join(FileId::new_v7().to_string());
    let open = || wait(brew_filesystem::LocalFileSystem::at(&root)).unwrap();
    contract(&open(), &open());
    std::fs::remove_dir_all(root).unwrap();
}
#[cfg(feature = "s3")]
#[test]
fn s3() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let _entered = rt.enter();
    let open = || {
        wait(brew_filesystem::S3FileSystem::from_env(
            &std::env::var("BREW_TEST_BUCKET").unwrap(),
        ))
        .unwrap()
    };
    contract(&open(), &open());
}
