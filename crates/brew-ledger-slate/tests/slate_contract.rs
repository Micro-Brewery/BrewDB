//! Check SlateDB primitives before choosing the persistent Ledger layout.
use object_store::local::LocalFileSystem;
use slatedb::{
    Db, ErrorKind,
    IsolationLevel::SerializableSnapshot,
    config::{DurabilityLevel, ReadOptions, Settings},
};
use std::{
    env, fs,
    path::{Path, PathBuf},
    process::{self, Command},
    sync::Arc,
    time::Duration,
};

type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;

struct Scratch(PathBuf);

impl Scratch {
    fn new(test: &str) -> Result<Self> {
        let path = env::temp_dir().join(format!("brew-slate-{test}-{}", process::id()));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn run(task: impl Future<Output = Result>) -> Result {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(async { tokio::time::timeout(Duration::from_secs(30), task).await? })
}

async fn open(root: &Path) -> Result<Db> {
    let store = LocalFileSystem::new_with_prefix(root)?.with_fsync(true);
    // Control the durable boundary explicitly, without depending on elapsed time.
    Ok(Db::builder("probe", Arc::new(store))
        .with_settings(Settings {
            flush_interval: None,
            garbage_collector_options: None,
            ..Settings::default()
        })
        .build()
        .await?)
}

async fn verify_pair(db: &Db) -> Result<u64> {
    let durable = ReadOptions::new().with_durability_filter(DurabilityLevel::Remote);
    let mut seq = None;
    for (key, expected) in [("record", "value"), ("decision", "committed")] {
        let entry = db.get_key_value_with_options(key, &durable).await?.unwrap();
        assert_eq!(entry.value, expected);
        assert_eq!(entry.seq, *seq.get_or_insert(entry.seq));
    }
    Ok(seq.unwrap())
}

#[test]
fn durable_pair_survives_writer_exit() -> Result {
    const CHILD: &str = "BREW_SLATE_WRITER";
    const DURABLE: i32 = 42;
    if env::var_os(CHILD).is_some() {
        return run(async {
            let db = open(&env::current_dir()?).await?;
            let txn = db.begin(SerializableSnapshot)?;
            txn.put("record", "value")?;
            txn.put("decision", "committed")?;
            let handle = txn.commit().await?.unwrap();
            let durable = ReadOptions::new().with_durability_filter(DurabilityLevel::Remote);
            for key in ["record", "decision"] {
                assert!(db.get(key).await?.is_some());
                assert!(db.get_with_options(key, &durable).await?.is_none());
            }
            db.flush().await?;
            handle.await_durable().await?;
            assert_eq!(verify_pair(&db).await?, handle.seqnum());
            fs::write("expected.seq", handle.seqnum().to_le_bytes())?;
            // Skip Db::close and destructors. The parent reopens the same directory.
            process::exit(DURABLE);
        });
    }

    let dir = Scratch::new("durable")?;
    let status = Command::new(env::current_exe()?)
        .args([
            "--exact",
            "durable_pair_survives_writer_exit",
            "--nocapture",
        ])
        .current_dir(&dir.0)
        .env(CHILD, "1")
        .status()?;
    assert_eq!(status.code(), Some(DURABLE));
    run(async {
        let db = open(&dir.0).await?;
        assert_eq!(
            verify_pair(&db).await?.to_le_bytes().as_slice(),
            fs::read(dir.0.join("expected.seq"))?
        );
        db.close().await?;
        Ok(())
    })
}

#[test]
fn serializable_reads_guard_absence_and_prefix_membership() -> Result {
    let dir = Scratch::new("conflict")?;
    run(async {
        let db = open(&dir.0).await?;
        let initial = db.put("schema/a", "first").await?;
        db.flush().await?;
        initial.await_durable().await?;
        let page = db.begin(SerializableSnapshot)?;
        {
            let mut iter = page.scan_prefix(b"schema/", ..).await?;
            assert_eq!(iter.next().await?.unwrap().key, "schema/a");
            // Stop at the page boundary without exhausting the iterator.
        }
        let point = db.begin(SerializableSnapshot)?;
        assert!(point.get("catalog/a").await?.is_none());
        let range = db.begin(SerializableSnapshot)?;
        assert!(
            range
                .scan_prefix(b"catalog/", ..)
                .await?
                .next()
                .await?
                .is_none()
        );
        let other = db.begin(SerializableSnapshot)?;
        assert!(
            other
                .scan_prefix(b"mount/", ..)
                .await?
                .next()
                .await?
                .is_none()
        );

        let concurrent = db.begin(SerializableSnapshot)?;
        concurrent.put("catalog/a", "new")?;
        concurrent.put("schema/z", "later")?;
        let writer = concurrent.commit().await?.unwrap();
        db.flush().await?;
        writer.await_durable().await?;
        for (txn, key) in [
            (point, "point-result"),
            (range, "range-result"),
            (page, "page-result"),
        ] {
            txn.put(key, "stale")?;
            assert!(matches!(txn.commit().await, Err(e) if e.kind() == ErrorKind::Transaction));
            assert!(db.get(key).await?.is_none());
        }
        other.put("other-result", "ok")?;
        let handle = other.commit().await?.unwrap();
        db.flush().await?;
        handle.await_durable().await?;
        db.close().await?;
        Ok(())
    })
}
