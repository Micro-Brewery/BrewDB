//! Session semantics independent of any metadata or storage backend.
use brew_common::{BrewError, BrewResult, DatabaseId, ErrorKind};
use brew_txn::{
    Access::{PersistentWrite, Read, TemporaryWrite},
    Decision, SessionState, Transaction, TransactionContext, TransactionManager, TxnFuture, TxnId,
    TxnState,
};
use std::{
    sync::{Arc, Mutex},
    task::{Context, Waker},
    time::Duration,
};

fn run(task: impl Future<Output = BrewResult<()>>) -> BrewResult<()> {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap()
        .block_on(async {
            tokio::time::timeout(Duration::from_secs(5), task)
                .await
                .unwrap()
        })
}

fn drop_waiter(task: impl Future<Output = BrewResult<()>>) {
    let mut waiter = std::pin::pin!(task);
    assert!(
        waiter
            .as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
}

#[derive(Clone)]
struct Probe {
    id: DatabaseId,
    events: Arc<Mutex<Vec<&'static str>>>,
    fail_cleanup: bool,
    commit_error: Option<ErrorKind>,
}

impl Probe {
    fn new(id: u128) -> Self {
        Self {
            id: DatabaseId::from_u128(id),
            events: Arc::default(),
            fail_cleanup: false,
            commit_error: None,
        }
    }

    fn record(&self, event: &'static str) {
        self.events.lock().unwrap().push(event);
    }

    fn check(&self, expected: &[&str]) {
        assert_eq!(self.events.lock().unwrap().as_slice(), expected);
    }
}

impl TransactionManager for Probe {
    fn database_id(&self) -> DatabaseId {
        self.id
    }

    fn begin(&self, _: TxnId) -> TxnFuture<'_, Box<dyn Transaction>> {
        self.record("begin");
        Box::pin(async { Ok(Box::new(self.clone()) as Box<dyn Transaction>) })
    }

    fn resolve(&self, _: TxnId) -> TxnFuture<'_, Option<Decision>> {
        panic!("a known result needs no resolution")
    }
}

impl Transaction for Probe {
    fn commit(self: Box<Self>) -> TxnFuture<'static, ()> {
        Box::pin(async move {
            self.record("commit");
            tokio::task::yield_now().await;
            if let Some(kind) = self.commit_error {
                return Err(BrewError::new(kind, "commit failed").with_txn_id(42));
            }
            self.record("published");
            Ok(())
        })
    }

    fn rollback(self: Box<Self>) -> TxnFuture<'static, ()> {
        Box::pin(async move {
            self.record("rollback");
            tokio::task::yield_now().await;
            if self.fail_cleanup {
                return Err(BrewError::io_error("rollback failed"));
            }
            Ok(())
        })
    }
}

#[test]
fn lazy_enlistment_and_temporary_writes_share_one_explicit_scope() -> BrewResult<()> {
    run(async {
        let mut ctx = TransactionContext::new();
        let (db, temporary, reader) = (Probe::new(1), Probe::new(2), Probe::new(3));
        ctx.begin()?;
        let id = ctx.txn_id().unwrap();
        ctx.begin_statement()?;
        ctx.transaction(&db, Read).await?;
        temporary.check(&[]);
        ctx.transaction(&temporary, TemporaryWrite).await?;
        assert_eq!(ctx.writer_id(), None);
        ctx.finish_statement(Ok(())).await?;
        ctx.begin_statement()?;
        assert_eq!(ctx.txn_id(), Some(id));
        ctx.transaction(&reader, Read).await?;
        ctx.transaction(&db, PersistentWrite).await?;
        assert_eq!(ctx.writer_id(), Some(db.id));
        ctx.finish_statement(Ok(())).await?;
        db.check(&["begin"]);
        temporary.check(&["begin"]);
        ctx.commit().await?;
        db.check(&["begin", "commit", "published"]);
        temporary.check(&["begin", "commit", "published"]);
        reader.check(&["begin", "rollback"]);
        assert_eq!(ctx.state(), SessionState::Idle);
        Ok(())
    })
}

#[test]
fn second_writer_fails_before_enlistment_and_unwinds_all_databases() -> BrewResult<()> {
    run(async {
        let mut ctx = TransactionContext::new();
        let (first, other, reader) = (Probe::new(1), Probe::new(2), Probe::new(3));
        ctx.begin()?;
        ctx.begin_statement()?;
        ctx.transaction(&first, PersistentWrite).await?;
        ctx.transaction(&reader, Read).await?;
        assert!(ctx.transaction(&other, PersistentWrite).await.is_err());
        other.check(&[]);
        first.check(&["begin", "rollback"]);
        reader.check(&["begin", "rollback"]);
        assert_eq!(ctx.state(), SessionState::Failed);
        assert_eq!(ctx.txn_state(), Some(TxnState::Aborted));
        assert!(ctx.begin_statement().is_err());
        assert_eq!(
            ctx.commit().await.unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        assert_eq!(ctx.state(), SessionState::Idle);
        first.check(&["begin", "rollback"]);
        Ok(())
    })
}

#[test]
fn statement_failure_releases_resources_even_when_cleanup_fails() -> BrewResult<()> {
    run(async {
        for explicit in [true, false] {
            let mut ctx = TransactionContext::new();
            let mut broken = Probe::new(1);
            broken.fail_cleanup = true;
            let other = Probe::new(2);
            if explicit {
                ctx.begin()?;
            }
            ctx.begin_statement()?;
            ctx.transaction(&broken, Read).await?;
            ctx.transaction(&other, PersistentWrite).await?;
            let err = if explicit {
                BrewError::binding("missing column")
            } else {
                BrewError::cancelled("cancelled")
            };
            let kind = err.kind();
            assert_eq!(
                ctx.finish_statement(Err(err)).await.unwrap_err().kind(),
                kind
            );
            broken.check(&["begin", "rollback"]);
            other.check(&["begin", "rollback"]);
            assert_eq!(ctx.cleanup_error().unwrap().kind(), ErrorKind::IoError);
            if explicit {
                assert_eq!(ctx.state(), SessionState::Failed);
                assert!(ctx.begin_statement().is_err());
                ctx.rollback().await?;
            }
            assert_eq!(ctx.state(), SessionState::Idle);
            ctx.begin_statement()?;
            assert!(ctx.cleanup_error().is_none());
            ctx.finish_statement(Ok(())).await?;
        }
        Ok(())
    })
}

#[test]
fn dropped_autocommit_waiter_resumes_the_same_publication() -> BrewResult<()> {
    run(async {
        let mut ctx = TransactionContext::new();
        let db = Probe::new(1);
        ctx.begin_statement()?;
        ctx.transaction(&db, PersistentWrite).await?;
        let txn = ctx.txn_id().unwrap();
        assert!(ctx.begin_statement().is_err());
        assert_eq!(ctx.txn_id(), Some(txn));
        drop_waiter(ctx.finish_statement(Ok(())));
        db.check(&["begin", "commit"]);
        assert_eq!(ctx.txn_state(), Some(TxnState::Committing));
        assert!(ctx.rollback().await.is_err());
        assert!(ctx.begin_statement().is_err());
        ctx.commit().await?;
        db.check(&["begin", "commit", "published"]);
        assert_eq!(ctx.state(), SessionState::Idle);
        assert_eq!(ctx.txn_state(), Some(TxnState::Committed));
        assert_eq!(ctx.txn_id(), Some(txn));
        Ok(())
    })
}

#[test]
fn second_temporary_database_is_rejected_even_if_already_read() -> BrewResult<()> {
    run(async {
        let mut ctx = TransactionContext::new();
        let (a, b) = (Probe::new(1), Probe::new(2));
        ctx.begin_statement()?;
        ctx.transaction(&a, Read).await?;
        ctx.transaction(&b, TemporaryWrite).await?;
        let Err(err) = ctx.transaction(&a, TemporaryWrite).await else {
            panic!("unexpected second temporary writer")
        };
        assert_eq!(err.kind(), ErrorKind::Unsupported);
        assert_eq!(ctx.state(), SessionState::Idle);
        a.check(&["begin", "rollback"]);
        b.check(&["begin", "rollback"]);
        Ok(())
    })
}

#[test]
fn temporary_writes_wait_for_durable_success() -> BrewResult<()> {
    run(async {
        for (kind, terminal) in [
            (ErrorKind::WriteConflict, TxnState::Aborted),
            (ErrorKind::Fenced, TxnState::OutcomeUnknown),
            (ErrorKind::CommitOutcomeUnknown, TxnState::OutcomeUnknown),
        ] {
            let mut ctx = TransactionContext::new();
            let (temp, mut writer) = (Probe::new(1), Probe::new(2));
            writer.commit_error = Some(kind);
            ctx.begin_statement()?;
            ctx.transaction(&temp, TemporaryWrite).await?;
            ctx.transaction(&writer, PersistentWrite).await?;
            let err = ctx.finish_statement(Ok(())).await.unwrap_err();
            if terminal == TxnState::OutcomeUnknown {
                assert_eq!(err.kind(), ErrorKind::CommitOutcomeUnknown);
                assert_eq!(ctx.writer_id(), Some(writer.id));
            } else {
                assert_eq!(err.kind(), kind);
            }
            assert_eq!(err.metadata().txn_id, ctx.txn_id().map(TxnId::as_u128));
            let source = err
                .source_arc()
                .unwrap()
                .downcast_ref::<BrewError>()
                .unwrap();
            assert_eq!(source.metadata().txn_id, Some(42));
            assert_eq!(ctx.txn_state(), Some(terminal));
            assert_eq!(ctx.state(), SessionState::Idle);
            writer.check(&["begin", "commit"]);
            temp.check(&["begin", "rollback"]);
        }
        Ok(())
    })
}

#[test]
fn temporary_failure_does_not_reverse_a_durable_commit() -> BrewResult<()> {
    run(async {
        let mut ctx = TransactionContext::new();
        let (mut temp, writer, reader) = (Probe::new(1), Probe::new(2), Probe::new(3));
        temp.commit_error = Some(ErrorKind::IoError);
        ctx.begin_statement()?;
        ctx.transaction(&temp, TemporaryWrite).await?;
        ctx.transaction(&writer, PersistentWrite).await?;
        ctx.transaction(&reader, Read).await?;
        drop_waiter(ctx.finish_statement(Ok(())));
        drop_waiter(ctx.commit());
        writer.check(&["begin", "commit", "published"]);
        temp.check(&["begin", "commit"]);
        drop_waiter(ctx.commit());
        reader.check(&["begin", "rollback"]);
        ctx.commit().await?;
        assert_eq!(ctx.txn_state(), Some(TxnState::Committed));
        assert_eq!(ctx.cleanup_error().unwrap().kind(), ErrorKind::IoError);
        writer.check(&["begin", "commit", "published"]);
        temp.check(&["begin", "commit"]);
        reader.check(&["begin", "rollback"]);
        Ok(())
    })
}

#[test]
fn dropped_read_cleanup_waiter_preserves_durable_success() -> BrewResult<()> {
    run(async {
        let mut ctx = TransactionContext::new();
        let (writer, mut reader) = (Probe::new(1), Probe::new(2));
        reader.fail_cleanup = true;
        ctx.begin_statement()?;
        ctx.transaction(&writer, PersistentWrite).await?;
        ctx.transaction(&reader, Read).await?;
        drop_waiter(ctx.finish_statement(Ok(())));
        drop_waiter(ctx.commit());
        reader.check(&["begin", "rollback"]);
        ctx.commit().await?;
        assert_eq!(ctx.txn_state(), Some(TxnState::Committed));
        assert_eq!(ctx.cleanup_error().unwrap().kind(), ErrorKind::IoError);
        writer.check(&["begin", "commit", "published"]);
        reader.check(&["begin", "rollback"]);
        Ok(())
    })
}

#[test]
fn pre_engine_rejection_preserves_the_scope_but_cancellation_aborts_it() -> BrewResult<()> {
    run(async {
        let mut ctx = TransactionContext::new();
        let db = Probe::new(1);
        ctx.begin()?;
        ctx.begin_statement()?;
        ctx.transaction(&db, PersistentWrite).await?;
        let auth = BrewError::new(ErrorKind::Authentication, "pre-engine rejection");
        assert_eq!(
            ctx.finish_statement(Err(auth)).await.unwrap_err().kind(),
            ErrorKind::Authentication
        );
        assert_eq!(ctx.state(), SessionState::InTransaction);
        db.check(&["begin"]);
        ctx.begin_statement()?;
        let cancelled = BrewError::cancelled("execution cancelled");
        assert_eq!(
            ctx.finish_statement(Err(cancelled))
                .await
                .unwrap_err()
                .kind(),
            ErrorKind::Cancelled
        );
        assert_eq!(ctx.state(), SessionState::Failed);
        db.check(&["begin", "rollback"]);
        ctx.rollback().await?;
        assert_eq!(ctx.state(), SessionState::Idle);
        Ok(())
    })
}
