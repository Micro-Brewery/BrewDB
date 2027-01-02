//! A test-only adapter loses replies on the boundary between Ledger and the session.
#![cfg(unix)]

use brew_common::{BrewError, DatabaseId, ErrorKind};
use brew_filesystem::LocalFileSystem;
use brew_ledger::{
    Decision as LedgerDecision, Key, Ledger, LedgerRead, LedgerTransaction, Namespace, WriteOp,
};
use brew_ledger_slate::SlateLedger;
use brew_txn::{
    Access, Decision, SessionState, Transaction, TransactionContext, TransactionManager, TxnFuture,
    TxnId, TxnState,
};
use std::{
    env, fs,
    future::poll_fn,
    io::Read,
    os::unix::process::ExitStatusExt,
    process::{Command, Stdio},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::Poll,
    time::{Duration, Instant},
};

const CHILD: &str = "BREW_TXN_LOST_REPLY";

struct Manager {
    db: SlateLedger,
    // Pause at the reply boundary so the caller can drop its commit future.
    paused: Arc<AtomicBool>,
}

impl TransactionManager for Manager {
    fn database_id(&self) -> DatabaseId {
        DatabaseId::from_u128(1)
    }

    fn begin(&self, txn: TxnId) -> TxnFuture<'_, Box<dyn Transaction>> {
        Box::pin(async move {
            Ok(Box::new(Writer {
                inner: self
                    .db
                    .begin(brew_ledger::TxnId::from_u128(txn.as_u128()))
                    .await?,
                paused: self.paused.clone(),
                send: true,
            }) as Box<dyn Transaction>)
        })
    }

    fn resolve(&self, txn: TxnId) -> TxnFuture<'_, Option<Decision>> {
        Box::pin(async move {
            Ok(self
                .db
                .decision(brew_ledger::TxnId::from_u128(txn.as_u128()))
                .await?
                .map(|decision| match decision {
                    LedgerDecision::Committed(_) => Decision::Committed,
                    LedgerDecision::Conflict => Decision::Aborted,
                }))
        })
    }
}

struct Writer {
    inner: Box<dyn LedgerTransaction>,
    paused: Arc<AtomicBool>,
    send: bool,
}

impl Transaction for Writer {
    fn commit(self: Box<Self>) -> TxnFuture<'static, ()> {
        Box::pin(async move {
            if self.send {
                // Both successful and conflicting decisions are persisted.
                self.inner.commit().await?;
            }
            self.paused.store(true, Ordering::Release);
            tokio::task::yield_now().await;
            Err(BrewError::io_error("reply lost"))
        })
    }

    fn rollback(self: Box<Self>) -> TxnFuture<'static, ()> {
        panic!("an unknown outcome must not trigger rollback")
    }
}

fn key() -> Key {
    Key {
        namespace: Namespace::Database(DatabaseId::from_u128(1)),
        key: b"row".to_vec(),
    }
}

async fn lose_reply(manager: &Manager, value: u8, send: bool) -> TxnId {
    let mut ctx = TransactionContext::new();
    ctx.begin().unwrap();
    let txn = ctx.txn_id().unwrap();
    let writer = ctx
        .transaction(manager, Access::PersistentWrite)
        .await
        .unwrap()
        .downcast_mut::<Writer>()
        .unwrap();
    writer.send = send;
    writer
        .inner
        .apply(
            key(),
            WriteOp::Put {
                expected: None,
                value: vec![value],
            },
        )
        .unwrap();
    manager.paused.store(false, Ordering::Release);
    {
        let mut wait = std::pin::pin!(ctx.commit());
        poll_fn(|cx| {
            assert!(wait.as_mut().poll(cx).is_pending());
            if manager.paused.load(Ordering::Acquire) {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
    }
    assert_eq!(ctx.txn_state(), Some(TxnState::Committing));
    let err = ctx.commit().await.unwrap_err();
    assert_eq!(err.kind(), ErrorKind::CommitOutcomeUnknown);
    assert_eq!(err.metadata().txn_id, Some(txn.as_u128()));
    assert_eq!(ctx.txn_state(), Some(TxnState::OutcomeUnknown));
    assert_eq!(ctx.state(), SessionState::Idle);
    assert_eq!(ctx.writer_id(), Some(manager.database_id()));
    assert_eq!(ctx.txn_id(), Some(txn));
    assert!(ctx.rollback().await.is_err());
    assert_eq!(ctx.txn_state(), Some(TxnState::OutcomeUnknown));
    txn
}

#[test]
fn resolve_lost_replies_after_process_restart() {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    if env::var_os(CHILD).is_some() {
        rt.block_on(async {
            let mount = LocalFileSystem::at(&env::current_dir().unwrap())
                .await
                .unwrap();
            let manager = Manager {
                db: SlateLedger::create(Arc::new(mount), "ledger")
                    .await
                    .unwrap(),
                paused: Arc::default(),
            };
            let committed = lose_reply(&manager, 1, true).await;
            let conflict = lose_reply(&manager, 2, true).await;
            // Lose the request before it reaches Ledger. No decision exists.
            let missing = lose_reply(&manager, 3, false).await;
            fs::write("txns", format!("{committed}\n{conflict}\n{missing}")).unwrap();
            fs::rename("txns", "ready").unwrap();
            std::io::stdin().read_exact(&mut [0]).unwrap();
            panic!("unexpected resume");
        });
    }
    let dir = env::temp_dir().join(format!("brew-txn-{}", TxnId::new_v7()));
    fs::create_dir(&dir).unwrap();
    let mut child = Command::new(env::current_exe().unwrap())
        .args([
            "--exact",
            "resolve_lost_replies_after_process_restart",
            "--nocapture",
        ])
        .current_dir(&dir)
        .env(CHILD, "1")
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    let ready = dir.join("ready");
    let deadline = Instant::now() + Duration::from_secs(30);
    while !ready.exists() && Instant::now() < deadline {
        if let Some(status) = child.try_wait().unwrap() {
            panic!("writer exited early: {status}");
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    child.kill().unwrap();
    assert_eq!(child.wait().unwrap().signal(), Some(9));
    let txns = fs::read_to_string(ready).unwrap();
    let recover = async {
        let mount = LocalFileSystem::at(&dir).await.unwrap();
        let manager = Manager {
            db: SlateLedger::open(Arc::new(mount), "ledger").await.unwrap(),
            paused: Arc::default(),
        };
        let mut ids = txns.lines().map(|id| id.parse::<TxnId>().unwrap());
        for expected in [Some(Decision::Committed), Some(Decision::Aborted), None] {
            let id = ids.next().unwrap();
            assert_eq!(manager.resolve(id).await.unwrap(), expected);
        }
        assert_eq!(manager.db.get(&key()).await.unwrap().unwrap().value, [1]);
        manager.db.close().await.unwrap();
    };
    rt.block_on(async { tokio::time::timeout(Duration::from_secs(30), recover).await })
        .unwrap();
    fs::remove_dir_all(dir).unwrap();
}
