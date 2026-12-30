use std::sync::Barrier;

use brew_common::DatabaseId;
use brew_runtime::{
    BlockId, BufferManager, BufferManagerConfig, FileHandle, FileId, FileIdentity, FileOpenOptions,
    FileSystem, IoBackend, IoCompletion, IoManager, IoManagerConfig, IoOp, IoOutcome, IoPriority,
    IoSubmission, IoToken, MemoryManager, MemoryManagerConfig, flush_current_thread_slab,
};

use super::*;

struct Delayed {
    submitted: mpsc::Sender<IoSubmission>,
    completed: Mutex<mpsc::Receiver<IoCompletion>>,
    cancelled: mpsc::Sender<IoToken>,
}

impl IoBackend for Delayed {
    fn backend_name(&self) -> &'static str {
        "delayed"
    }
    fn supports_direct_io(&self) -> bool {
        false
    }
    fn submit_batch(&self, ops: Vec<IoSubmission>) -> BrewResult<usize> {
        let count = ops.len();
        for op in ops {
            self.submitted.send(op).unwrap();
        }
        Ok(count)
    }
    fn poll_completions(&self, out: &mut Vec<IoCompletion>, micros: u64) -> BrewResult<usize> {
        match self
            .completed
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_micros(micros))
        {
            Ok(done) => {
                out.push(done);
                Ok(1)
            }
            Err(_) => Ok(0),
        }
    }
    fn cancel(&self, token: IoToken) -> BrewResult<()> {
        self.cancelled.send(token).unwrap();
        Ok(()) // Accepted, but the simulated kernel still owns the buffer.
    }
}

struct Spill(Arc<FileHandle>);

impl Drop for Spill {
    fn drop(&mut self) {
        std::fs::remove_file(self.0.path()).unwrap();
    }
}

#[derive(PartialEq)]
enum Outcome {
    Success,
    Cancel,
    WriteError,
}

fn delayed_io(outcome: Outcome) {
    let pool = pool(1);
    let mm = MemoryManager::new(MemoryManagerConfig::default()).unwrap();
    let cache = BufferManager::new(BufferManagerConfig::default(), &mm).unwrap();
    let (submitted, pending) = mpsc::channel();
    let (complete, completed) = mpsc::channel();
    let (cancelled, cancels) = mpsc::channel();
    let backend = Arc::new(Delayed {
        submitted,
        completed: Mutex::new(completed),
        cancelled,
    });
    let io = Arc::new(IoManager::with_backend(IoManagerConfig::default(), &mm, backend).unwrap());

    let query = QueryId::new_v7();
    let identity = FileIdentity::new(DatabaseId::new_v7(), FileId::new_v7(), 1);
    let path = std::env::temp_dir().join(format!("brew-pipeline-{query}"));
    let file = FileSystem::local(false, 4096)
        .unwrap()
        .open(
            path.to_str().unwrap(),
            FileOpenOptions::temp_spill(identity),
        )
        .unwrap();
    let spill = Arc::new(Spill(file));
    let handle = Arc::downgrade(&spill.0);
    let block = BlockId::from_file_identity(identity, 0);
    let (send, writes) = mpsc::channel();
    let (wake, waits) = mpsc::channel();
    let manager = io.clone();
    let buffer = cache.clone();
    let source = scan(move |ctx, n| {
        if n != 0 {
            return Ok(SourceResult::Finished);
        }
        let (permit, aligned) = manager.try_acquire_admission(4096, 4096, IoPriority::Normal)?;
        // Inject a pending spill write with the same buffer and handle
        // ownership as an asynchronous backend submission.
        let write = IoOp::Write {
            handle: spill.0.clone(),
            offset: 0,
            buf: aligned,
            len: 4096,
        };
        send.send(ctx.track_io((write, permit, spill.clone()))?)
            .unwrap();
        let pin = buffer.insert_and_pin(ctx.query_id(), block, vec![7; 4096])?;
        let wait = ctx.submit_io((spill.clone(), pin), Some(&manager), |guard| {
            manager.try_submit_read_async(&spill.0, 0, 4096, IoPriority::Normal, move |res| {
                if let Err(err) = res {
                    guard.fail(err);
                } else {
                    drop(res);
                    drop(guard);
                }
            })
        })?;
        wake.send(wait.waker_slot.clone()).unwrap();
        Ok(SourceResult::Blocked(wait))
    });
    let sink = Arc::new(Collect::default());
    let run =
        schedule(pipeline(source), sink.clone()).execute(&pool, query, TaskPriority::Analytical);
    let waker = waits.recv_timeout(TIMEOUT).unwrap();
    suspended(&waker);
    let read = pending.recv_timeout(TIMEOUT).unwrap();
    let write = writes.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(pool.metrics_snapshot().active_workers, 0);
    assert_eq!(run.inflight_io(), 2);
    // A hot cache hit completes on the only compute thread before either I/O.
    let hot = cache.clone();
    let cached = scan(move |_, _| {
        let pin = hot.pin(query, block)?.unwrap();
        assert_eq!(pin.as_bytes()[0], 7);
        Ok(SourceResult::Finished)
    });
    schedule(pipeline(cached), Arc::new(Collect::default()))
        .execute(&pool, QueryId::new_v7(), TaskPriority::Interactive)
        .wait_timeout(TIMEOUT)
        .unwrap()
        .unwrap();
    let submissions = pool.metrics_snapshot().submitted_total;
    if outcome == Outcome::Cancel {
        run.cancel_token().cancel("client disconnected");
        assert_eq!(cancels.recv_timeout(TIMEOUT).unwrap(), read.token);
        assert_eq!(waker.state(), TaskState::Done);
    }
    assert!(run.wait_timeout(Duration::from_millis(200)).is_none());
    assert_eq!(run.inflight_io(), 2);
    assert_eq!(waker.inflight_io(), 2);
    assert_eq!(cache.query_pinned_bytes(query), 4096);
    assert_eq!(io.metrics_snapshot().inflight_total_ops, 2);
    assert_eq!(handle.upgrade().unwrap().logical_len().unwrap(), 0);
    assert!(path.exists());
    assert!(mm.used_bytes() >= 3 * 4096);
    let IoOp::Write { buf, .. } = &write.resources().0 else {
        panic!()
    };
    assert_eq!(buf.addr() % 4096, 0);
    if outcome == Outcome::WriteError {
        write.fail(BrewError::io_error("injected spill write failure"));
        assert_eq!(cancels.recv_timeout(TIMEOUT).unwrap(), read.token);
    } else {
        drop(write);
    }
    assert_eq!(run.inflight_io(), 1);
    assert_eq!(waker.inflight_io(), 1);
    assert!(path.exists());
    let IoOp::Read {
        buf,
        handle: read_handle,
        ..
    } = read.op
    else {
        panic!()
    };
    drop(read_handle);
    complete
        .send(IoCompletion {
            token: read.token,
            outcome: Ok(IoOutcome::Read { buf, bytes_read: 0 }),
        })
        .unwrap();
    let result = run.wait_timeout(TIMEOUT).unwrap();
    if outcome == Outcome::Success {
        result.unwrap();
        assert_eq!(sink.finalizes.load(SeqCst), 1);
    } else {
        let expected = if outcome == Outcome::Cancel {
            ErrorKind::Cancelled
        } else {
            ErrorKind::IoError
        };
        assert_eq!(result.unwrap_err().kind(), expected);
        assert_eq!(sink.finalizes.load(SeqCst), 0);
        assert_eq!(pool.metrics_snapshot().submitted_total, submissions);
    }
    assert_eq!(run.inflight_io(), 0);
    assert_eq!(waker.inflight_io(), 0);
    assert_eq!(cache.query_pinned_bytes(query), 0);
    assert_eq!(io.metrics_snapshot().inflight_total_ops, 0);
    assert!(!path.exists());
    // The dispatcher may still be returning from the callback.
    let deadline = Instant::now() + TIMEOUT;
    while handle.upgrade().is_some() {
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    }
    cache.invalidate(block);
    io.drain_buffer_pool();
    flush_current_thread_slab();
    assert_eq!(mm.used_bytes(), 0);
}

#[test]
fn slow_read_releases_only_worker_for_hot_cache_hit() {
    delayed_io(Outcome::Success);
}

#[test]
fn cancelled_read_and_spill_hold_resources_until_late_completion() {
    delayed_io(Outcome::Cancel);
}

#[test]
fn failed_spill_aborts_read_and_preserves_first_error() {
    delayed_io(Outcome::WriteError);
}

#[test]
fn completion_and_cancellation_race() {
    let pool = pool(2);
    let barrier = Arc::new(Barrier::new(2));
    let peer = barrier.clone();
    let (tx, rx) = mpsc::channel::<IoCompletionGuard<()>>();
    let callback = std::thread::spawn(move || {
        while let Ok(guard) = rx.recv_timeout(TIMEOUT) {
            peer.wait();
            drop(guard);
        }
    });
    let (send, waits) = mpsc::channel();
    let source = scan(move |ctx, n| {
        if n == 0 {
            let wait = ctx.submit_io((), None, |guard| {
                tx.send(guard).unwrap();
                Ok(IoToken::new(1))
            })?;
            send.send(wait.waker_slot.clone()).unwrap();
            return Ok(SourceResult::Blocked(wait));
        }
        // If completion wins, cancellation must also drain a subsequent wait.
        Ok(SourceResult::Blocked(
            ctx.prepare_suspend(WaitCause::ExternalInput)?,
        ))
    });
    let graph = schedule(pipeline(source), Arc::new(Collect::default()));
    for _ in 0..1000 {
        let run = graph.execute(&pool, QueryId::new_v7(), TaskPriority::Analytical);
        let waker = waits.recv_timeout(TIMEOUT).unwrap();
        suspended(&waker);
        barrier.wait();
        run.cancel_token().cancel("stop");
        assert_eq!(
            run.wait_timeout(TIMEOUT).unwrap().unwrap_err().kind(),
            ErrorKind::Cancelled
        );
        assert_eq!(run.inflight_io(), 0);
        assert_eq!(waker.state(), TaskState::Done);
    }
    drop(graph);
    callback.join().unwrap();
}

#[test]
fn inline_completion_and_rejected_submission_leave_no_guards() {
    let pool = pool(1);
    for reject in [false, true] {
        let source = scan(move |ctx, n| {
            if n != 0 {
                return Ok(SourceResult::Finished);
            }
            let wait = ctx.submit_io((), None, |guard| {
                drop(guard);
                if reject {
                    Err(BrewError::io_error("submit"))
                } else {
                    Ok(IoToken::new(42))
                }
            })?;
            assert_eq!(wait.waker_slot.state(), TaskState::WokenWhileSuspending);
            Ok(SourceResult::Blocked(wait))
        });
        let run = schedule(pipeline(source), Arc::new(Collect::default())).execute(
            &pool,
            QueryId::new_v7(),
            TaskPriority::Analytical,
        );
        let result = run.wait_timeout(TIMEOUT).unwrap();
        assert_eq!(result.is_err(), reject);
        assert_eq!(run.inflight_io(), 0);
    }
}

#[test]
fn cancellation_before_token_publication_still_reaches_backend() {
    let pool = pool(1);
    let mm = MemoryManager::new(MemoryManagerConfig::default()).unwrap();
    let (submitted, _) = mpsc::channel();
    let (_complete, completed) = mpsc::channel();
    let (cancelled, cancels) = mpsc::channel();
    let backend = Arc::new(Delayed {
        submitted,
        completed: Mutex::new(completed),
        cancelled,
    });
    let io = Arc::new(IoManager::with_backend(IoManagerConfig::default(), &mm, backend).unwrap());
    let (send, pending) = mpsc::channel();
    let source = scan(move |ctx, _| {
        let wait = ctx.submit_io((), Some(&io), |guard| {
            send.send(guard).unwrap();
            ctx.cancel_token().cancel("cancel inside submission");
            Ok(IoToken::new(7))
        })?;
        Ok(SourceResult::Blocked(wait))
    });
    let run = schedule(pipeline(source), Arc::new(Collect::default())).execute(
        &pool,
        QueryId::new_v7(),
        TaskPriority::Analytical,
    );
    assert_eq!(cancels.recv_timeout(TIMEOUT).unwrap(), IoToken::new(7));
    assert_eq!(run.inflight_io(), 1);
    drop(pending.recv_timeout(TIMEOUT).unwrap());
    assert_eq!(
        run.wait_timeout(TIMEOUT).unwrap().unwrap_err().kind(),
        ErrorKind::Cancelled
    );
}

#[test]
fn exhausted_read_admission_fails_without_waiting() {
    let mm = MemoryManager::new(MemoryManagerConfig::default()).unwrap();
    let (submitted, _) = mpsc::channel();
    let (_complete, completed) = mpsc::channel();
    let (cancelled, _) = mpsc::channel();
    let backend = Arc::new(Delayed {
        submitted,
        completed: Mutex::new(completed),
        cancelled,
    });
    let io = IoManager::with_backend(IoManagerConfig::default(), &mm, backend).unwrap();
    let mut permits = Vec::new();
    while let Some(permit) = io.try_acquire_permit(IoPriority::Normal) {
        permits.push(permit);
    }
    let identity = FileIdentity::new(DatabaseId::new_v7(), FileId::new_v7(), 1);
    let path = std::env::temp_dir().join(format!("brew-admission-{}", QueryId::new_v7()));
    let spill = Spill(
        FileSystem::local(false, 4096)
            .unwrap()
            .open(
                path.to_str().unwrap(),
                FileOpenOptions::temp_spill(identity),
            )
            .unwrap(),
    );
    let err = io
        .try_submit_read_async(&spill.0, 0, 4096, IoPriority::Normal, |_| {
            panic!("unsubmitted")
        })
        .unwrap_err();
    assert_eq!(err.kind(), ErrorKind::ResourceExhausted);
    assert_eq!(io.metrics_snapshot().backpressure_wait_total, 0);
}
