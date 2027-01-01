//! Check physical manifest deletion and boundary CAS through real BrewDB mounts.
use super::{SlateLedger, run_gc_once};
use brew_common::AttemptId;
use brew_filesystem::{FileId, FileSystem, LocalFileSystem};
use brew_ledger::{Decision, Key, Ledger, LedgerRead, Namespace, WriteOp};
use std::{sync::Arc, time::Duration};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

fn run(test: impl Future<Output = Result>) -> Result {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(async { tokio::time::timeout(Duration::from_secs(90), test).await? })
}

#[test]
fn local_manifest_gc() -> Result {
    let root = std::env::temp_dir().join(format!("ledger-gc-{}", FileId::new_v7()));
    let result = run(async { check(Arc::new(LocalFileSystem::at(&root).await?)).await });
    std::fs::remove_dir_all(root)?;
    result
}

#[cfg(feature = "s3")]
#[test]
fn s3_manifest_gc() -> Result {
    run(async {
        let bucket = std::env::var("BREW_TEST_BUCKET")?;
        check(Arc::new(
            brew_filesystem::S3FileSystem::from_env(&bucket).await?,
        ))
        .await
    })
}

async fn check(fs: Arc<dyn FileSystem>) -> Result {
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
    fn capabilities(&self) -> brew_filesystem::FsCapabilities {
        self.fs.capabilities()
    }
    async fn get_if_changed(
        &self,
        key: &str,
        tag: Option<&str>,
    ) -> std::io::Result<Option<brew_filesystem::Object>> {
        self.fs.get_if_changed(key, tag).await
    }
    async fn read_range_into(
        &self,
        key: &str,
        range: std::ops::Range<u64>,
        dst: &mut [u8],
    ) -> std::io::Result<()> {
        self.fs.read_range_into(key, range, dst).await
    }
    async fn metadata(&self, key: &str) -> std::io::Result<brew_filesystem::ObjectMeta> {
        self.fs.metadata(key).await
    }
    async fn list(&self, key: &str) -> std::io::Result<Vec<String>> {
        self.fs.list(key).await
    }
    async fn put_immutable(&self, key: &str, data: &[u8]) -> std::io::Result<String> {
        self.fs.put_immutable(key, data).await
    }
    async fn compare_and_swap(&self, key: &str, tag: &str, data: &[u8]) -> std::io::Result<String> {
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
        return run(async {
            let fs = ExitOnDelete {
                fs: LocalFileSystem::at(env::current_dir()?).await?,
                gate: tokio::sync::Mutex::new(()),
            };
            run_gc_once(Arc::new(fs), "ledger").await?;
            Err("collector did not reach the deletion cut point".into())
        });
    }
    let root = env::temp_dir().join(format!("ledger-interrupt-{}", FileId::new_v7()));
    let result = run(async {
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
                "gc_tests::interrupted_manifest_sweep_resumes_after_reopen",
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
