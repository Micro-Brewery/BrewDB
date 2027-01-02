//! Kill an isolated local writer at exact boundaries inside Inner::publish.
use super::{Inner, WriteHandle};
use crate::{SlateLedger, settings};
use brew_filesystem::LocalFileSystem;
use brew_ledger::{Decision, Key, Ledger, LedgerRead, Namespace, Record, TxnId, WriteOp};
use std::{
    env, fs,
    io::Read,
    os::unix::process::ExitStatusExt,
    path::Path,
    process::{Command, Stdio},
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};

const CHILD: &str = "BREW_LEDGER_RECOVERY_STAGE";
pub(super) const BEFORE_COMMIT: &str = "before_commit";
const BEFORE_FLUSH: &str = "before_flush";
pub(super) const DURABLE: &str = "durable";
// Set only by the child, which runs just this test.
static STAGE: OnceLock<String> = OnceLock::new();

pub(super) fn before_flush(inner: &Inner, handle: &WriteHandle) {
    if STAGE.get().map(String::as_str) == Some(BEFORE_FLUSH) {
        assert!(inner.db.status().durable_seq < handle.seqnum());
        pause(BEFORE_FLUSH, handle.seqnum());
    }
}

pub(super) fn pause(stage: &str, seq: u64) {
    if STAGE.get().map(String::as_str) == Some(stage) {
        fs::write("seq", seq.to_le_bytes()).unwrap();
        fs::rename("seq", "ready").unwrap();
        // The parent keeps the pipe open until SIGKILL. EOF means it died.
        std::io::stdin().read_exact(&mut [0]).unwrap();
        panic!("unexpected resume");
    }
}

fn keys() -> [Key; 2] {
    ["alpha", "beta"].map(|k| Key {
        namespace: Namespace::System,
        key: k.as_bytes().to_vec(),
    })
}

async fn submit(db: &SlateLedger, txn_id: TxnId) -> Decision {
    let mut txn = db.begin(txn_id).await.unwrap();
    for key in keys() {
        let value = key.key.clone();
        txn.apply(
            key,
            WriteOp::Put {
                expected: None,
                value,
            },
        )
        .unwrap();
    }
    txn.commit().await.unwrap()
}

async fn verify(db: &SlateLedger, txn_id: TxnId, decision: Option<Decision>) {
    assert_eq!(db.decision(txn_id).await.unwrap(), decision);
    let revision = decision.map(|d| match d {
        Decision::Committed(r) => r,
        Decision::Conflict => panic!("unexpected conflict"),
    });
    assert_eq!(db.revision().await.unwrap(), revision);
    for key in keys() {
        assert_eq!(
            db.get(&key).await.unwrap(),
            revision.map(|r| Record {
                revision: Some(r),
                value: key.key.clone()
            })
        );
    }
}

fn kill_writer(dir: &Path, stage: &str) -> u64 {
    let mut child = Command::new(env::current_exe().unwrap())
        .args([
            "--exact",
            "transaction::recovery::crash_boundaries",
            "--nocapture",
        ])
        .current_dir(dir)
        .env(CHILD, stage)
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    let ready = dir.join("ready");
    let deadline = Instant::now() + Duration::from_secs(30);
    while !ready.exists() && Instant::now() < deadline {
        if let Some(status) = child.try_wait().unwrap() {
            panic!("writer exited before {stage}: {status}");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    child.kill().unwrap();
    assert_eq!(child.wait().unwrap().signal(), Some(9));
    u64::from_le_bytes(fs::read(ready).unwrap().try_into().unwrap())
}

#[test]
fn crash_boundaries() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let txn_id = TxnId::from_u128(1);
    if let Ok(stage) = env::var(CHILD) {
        rt.block_on(async {
            let mount = LocalFileSystem::at(&env::current_dir().unwrap())
                .await
                .unwrap();
            let mut config = settings();
            if stage == BEFORE_FLUSH {
                // Creation flushes IDENTITY explicitly. Keep this tiny batch in
                // memory so the native commit cannot race a periodic WAL flush.
                config.flush_interval = None;
            }
            let db = SlateLedger::connect(Arc::new(mount), "ledger", true, false, config, None)
                .await
                .unwrap();
            STAGE.set(stage).unwrap();
            submit(&db, txn_id).await;
            panic!("writer passed the selected boundary");
        });
    }

    for stage in [BEFORE_COMMIT, BEFORE_FLUSH, DURABLE] {
        let dir = env::temp_dir().join(format!(
            "brew-{stage}-{}",
            brew_common::id::generate_uuid_v7_u128()
        ));
        fs::create_dir(&dir).unwrap();
        let seq = kill_writer(&dir, stage);
        let recover = async {
            let mount = Arc::new(LocalFileSystem::at(&dir).await.unwrap());
            let db = SlateLedger::open(mount, "ledger").await.unwrap();
            let expected = (stage == DURABLE)
                .then(|| Decision::Committed(crate::codec::revision(seq).unwrap()));
            verify(&db, txn_id, expected).await;
            let published = submit(&db, txn_id).await;
            if let Some(original) = expected {
                assert_eq!(published, original);
            }
            assert_eq!(submit(&db, txn_id).await, published);
            verify(&db, txn_id, Some(published)).await;
            db.close().await.unwrap();
        };
        rt.block_on(async { tokio::time::timeout(Duration::from_secs(30), recover).await })
            .expect("recovery or retry hung");
        fs::remove_dir_all(dir).unwrap();
    }
}
