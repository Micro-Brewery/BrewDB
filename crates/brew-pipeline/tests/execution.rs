use std::any::Any;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex, Weak, mpsc};
use std::time::{Duration, Instant};

use brew_common::{
    BrewError, BrewResult, ConfigOptions, ConfigSource, ConfigStore, ErrorKind, QueryConfig,
    QueryId,
};
use brew_pipeline::*;
use brew_runtime::current_thread::{CurrentThread, WorkerId};
use brew_runtime::{TaskPriority, WorkerPool, WorkerPoolConfig};
use brew_vector::{Chunk, Form, ScalarValue, Vector};

const TIMEOUT: Duration = Duration::from_secs(5);

fn pool(worker_threads: usize) -> WorkerPool {
    WorkerPool::new(WorkerPoolConfig {
        threads: worker_threads,
        ..Default::default()
    })
    .unwrap()
}

fn suspended(waker: &TaskWaker) {
    let deadline = Instant::now() + TIMEOUT;
    while waker.state() != TaskState::Suspended {
        assert!(Instant::now() < deadline, "{:?}", waker.state());
        std::thread::yield_now();
    }
}

fn chunk(n: u32) -> BrewResult<Chunk> {
    Chunk::new(2, vec![Vector::new_constant(ScalarValue::UInt32(n), 2)?])
}

fn value(input: &Chunk) -> u32 {
    assert_eq!(input.active_row_count(), 2);
    let Form::Constant(ScalarValue::UInt32(v)) = input.column(0).unwrap().form() else {
        panic!()
    };
    *v
}

struct Scan<F>(F);
impl<F> Source for Scan<F>
where
    F: Fn(&TaskContext, usize) -> BrewResult<SourceResult> + Send + Sync,
{
    fn name(&self) -> &'static str {
        "scan"
    }
    fn init_global(&self, _: &ExecutionContext) -> BrewResult<GlobalState> {
        Ok(Arc::new(AtomicUsize::new(0)))
    }
    fn next_chunk(
        &self,
        ctx: &TaskContext,
        global: &dyn Any,
        _: &mut dyn Any,
    ) -> BrewResult<SourceResult> {
        (self.0)(
            ctx,
            global
                .downcast_ref::<AtomicUsize>()
                .unwrap()
                .fetch_add(1, SeqCst),
        )
    }
}

fn scan(
    f: impl Fn(&TaskContext, usize) -> BrewResult<SourceResult> + Send + Sync + 'static,
) -> Arc<dyn Source> {
    Arc::new(Scan(f))
}

fn once() -> Arc<dyn Source> {
    scan(|_, n| {
        Ok(if n == 0 {
            SourceResult::HaveMore(chunk(1)?)
        } else {
            SourceResult::Finished
        })
    })
}

fn pipeline(source: Arc<dyn Source>) -> Pipeline {
    Pipeline::new(source, vec![], 1).unwrap()
}

fn schedule(pipeline: Pipeline, sink: Arc<dyn Sink>) -> PipelineSchedule {
    let mut builder = PipelineBuilder::default();
    builder.add_stage(vec![pipeline], sink, vec![]).unwrap();
    builder.build().unwrap()
}

#[derive(Default)]
struct Collect {
    rows: Mutex<Vec<u32>>,
    combines: AtomicUsize,
    finalizes: AtomicUsize,
}

impl Sink for Collect {
    fn name(&self) -> &'static str {
        "collect"
    }
    fn sink(
        &self,
        _: &TaskContext,
        _: &dyn Any,
        _: &mut dyn Any,
        input: &Chunk,
    ) -> BrewResult<SinkResult> {
        self.rows.lock().unwrap().push(value(input));
        Ok(SinkResult::NeedMoreInput)
    }
    fn combine(&self, _: &TaskContext, _: &dyn Any, _: LocalState) -> BrewResult<()> {
        self.combines.fetch_add(1, SeqCst);
        Ok(())
    }
    fn finalize(&self, _: &ExecutionContext, _: GlobalState) -> BrewResult<FinalizeResult> {
        self.finalizes.fetch_add(1, SeqCst);
        Ok(FinalizeResult::Finished)
    }
}

#[test]
fn slice_budget_is_validated_and_frozen_for_a_suspended_execution() {
    let mut options = ConfigOptions::new();
    let pool = pool(1);
    let (tx, rx) = mpsc::channel();
    let source = scan(move |ctx, n| {
        if n == 0 {
            let wait = ctx.prepare_suspend(WaitCause::ExternalInput)?;
            tx.send(wait.waker_slot.clone()).unwrap();
            return Ok(SourceResult::Blocked(wait));
        }
        if n > 8 {
            return Ok(SourceResult::Finished);
        }
        Ok(SourceResult::HaveMore(chunk(n as u32)?))
    });
    let sink = Arc::new(Collect::default());
    let graph = schedule(pipeline(source), sink.clone());
    let execute = |snapshot| {
        graph.execute_with_config(
            &pool,
            QueryId::new_v7(),
            TaskPriority::Analytical,
            &QueryConfig::from_arc(snapshot),
        )
    };
    assert!(execute(Arc::new(options.clone())).is_err());
    options
        .register_extension(PipelineConfig::default())
        .unwrap();
    let key = "pipeline.chunks_per_slice";
    assert_eq!(
        options
            .extension::<PipelineConfig>()
            .unwrap()
            .chunks_per_slice,
        8
    );
    for value in ["0", "-1", "18446744073709551616"] {
        assert!(options.set(key, value).is_err());
    }
    options
        .apply_env_vars([("BREWDB_PIPELINE__CHUNKS_PER_SLICE", "1")])
        .unwrap();
    let store = ConfigStore::new(options).unwrap();
    let first = execute(store.snapshot()).unwrap();
    let waker = rx.recv_timeout(TIMEOUT).unwrap();
    suspended(&waker);
    let next = store.apply_dynamic_system(&[(key, "8")]).unwrap();
    assert_eq!(next.effective_source(key), ConfigSource::DynamicSystem);
    assert!(store.apply_dynamic_system(&[(key, "0")]).is_err());
    waker.wake();
    first.wait_timeout(TIMEOUT).unwrap().unwrap();
    // Start + blocked poll + 8 pulls + 8 sink drains + EOF + finalize.
    assert_eq!(pool.metrics_snapshot().submitted_total, 20);
    let second = execute(next).unwrap();
    let waker = rx.recv_timeout(TIMEOUT).unwrap();
    suspended(&waker);
    waker.wake();
    second.wait_timeout(TIMEOUT).unwrap().unwrap();
    // Start + blocked poll + yield on pull eight + final drain/EOF + finalize.
    assert_eq!(pool.metrics_snapshot().submitted_total, 20 + 5);
    assert!(
        sink.rows
            .lock()
            .unwrap()
            .iter()
            .copied()
            .eq((1..=8).chain(1..=8))
    );
    assert_eq!(
        store
            .reset_dynamic_system(key)
            .unwrap()
            .extension::<PipelineConfig>()
            .unwrap()
            .chunks_per_slice,
        1
    );
}

#[test]
fn default_slice_budget_bounds_fan_out_without_new_pulls() {
    struct FanOut;
    impl Operator for FanOut {
        fn name(&self) -> &'static str {
            "fan-out"
        }
        fn init_local(&self, _: &ExecutionContext, _: &dyn Any) -> BrewResult<LocalState> {
            Ok(Box::new(0usize))
        }
        fn execute(
            &self,
            _: &TaskContext,
            _: &dyn Any,
            local: &mut dyn Any,
            input: &Chunk,
            output: &mut Chunk,
        ) -> BrewResult<OperatorResult> {
            let n = local.downcast_mut::<usize>().unwrap();
            *n += 1;
            *output = input.clone();
            Ok(if *n < 16 {
                OperatorResult::HaveMoreOutput
            } else {
                OperatorResult::NeedMoreInput
            })
        }
    }
    let pool = pool(1);
    let sink = Arc::new(Collect::default());
    let graph = schedule(
        Pipeline::new(once(), vec![Arc::new(FanOut)], 1).unwrap(),
        sink.clone(),
    );
    graph
        .execute(&pool, QueryId::new_v7(), TaskPriority::Interactive)
        .wait_timeout(TIMEOUT)
        .unwrap()
        .unwrap();
    assert_eq!(sink.rows.lock().unwrap().len(), 16);
    // Start + two full drain slices + EOF + finalize.
    assert_eq!(pool.metrics_snapshot().submitted_total, 5);
}

struct Expand;
impl Operator for Expand {
    fn name(&self) -> &'static str {
        "expand"
    }
    fn init_local(&self, _: &ExecutionContext, _: &dyn Any) -> BrewResult<LocalState> {
        Ok(Box::new(0u32))
    }
    fn execute(
        &self,
        ctx: &TaskContext,
        _: &dyn Any,
        local: &mut dyn Any,
        input: &Chunk,
        output: &mut Chunk,
    ) -> BrewResult<OperatorResult> {
        let step = local.downcast_mut::<u32>().unwrap();
        *step += 1;
        if *step == 2 {
            let token = ctx.prepare_suspend(WaitCause::ExternalInput)?;
            assert_eq!(token.waker_slot.state(), TaskState::Suspending);
            token.waker_slot.wake();
            token.waker_slot.wake();
            assert_eq!(token.waker_slot.state(), TaskState::WokenWhileSuspending);
            return Ok(OperatorResult::Blocked(token));
        }
        *output = chunk(value(input) * 10 + *step)?;
        if *step == 1 {
            return Ok(OperatorResult::HaveMoreOutput);
        }
        *step = 0;
        Ok(OperatorResult::NeedMoreInput)
    }
}

#[test]
fn nested_expansion_retains_inputs_across_early_wakes_and_reexecution() {
    let pool = pool(2);
    let out = Arc::new(Collect::default());
    let p = Pipeline::new(once(), vec![Arc::new(Expand), Arc::new(Expand)], 1).unwrap();
    let graph = schedule(p, out.clone());
    for _ in 0..2 {
        graph
            .execute(&pool, QueryId::new_v7(), TaskPriority::Analytical)
            .wait_timeout(TIMEOUT)
            .unwrap()
            .unwrap();
        assert_eq!(
            std::mem::take(&mut *out.rows.lock().unwrap()),
            [111, 113, 131, 133]
        );
    }
    assert_eq!(out.combines.load(SeqCst), 2);
    assert_eq!(out.finalizes.load(SeqCst), 2);
}

#[test]
fn finished_discards_pending_upstream_but_drains_final_output() {
    struct TakeFirst;
    impl Operator for TakeFirst {
        fn name(&self) -> &'static str {
            "take first"
        }

        fn execute(
            &self,
            _: &TaskContext,
            _: &dyn Any,
            _: &mut dyn Any,
            input: &Chunk,
            output: &mut Chunk,
        ) -> BrewResult<OperatorResult> {
            *output = input.clone();
            Ok(OperatorResult::Finished)
        }
    }

    let pool = pool(1);
    let out = Arc::new(Collect::default());
    let source = scan(|_, n| {
        assert_eq!(n, 0, "pulled from source after Finished");
        Ok(SourceResult::HaveMore(chunk(1)?))
    });
    // The first Expand still has 13 pending. Only 11 reaches the second
    // Expand, which blocks and resumes between its two outputs.
    let ops: Vec<Arc<dyn Operator>> = vec![Arc::new(Expand), Arc::new(TakeFirst), Arc::new(Expand)];
    let graph = schedule(Pipeline::new(source, ops, 1).unwrap(), out.clone());
    graph
        .execute(&pool, QueryId::new_v7(), TaskPriority::Analytical)
        .wait_timeout(TIMEOUT)
        .unwrap()
        .unwrap();
    assert_eq!(*out.rows.lock().unwrap(), [111, 113]);
    assert_eq!(out.combines.load(SeqCst), 1);
    assert_eq!(out.finalizes.load(SeqCst), 1);
}

struct PausedSink(mpsc::Sender<(Arc<TaskWaker>, usize)>);

impl Sink for PausedSink {
    fn name(&self) -> &'static str {
        "paused"
    }
    fn init_local(&self, _: &ExecutionContext, _: &dyn Any) -> BrewResult<LocalState> {
        Ok(Box::new(Vec::<usize>::new()))
    }
    fn sink(
        &self,
        ctx: &TaskContext,
        _: &dyn Any,
        local: &mut dyn Any,
        input: &Chunk,
    ) -> BrewResult<SinkResult> {
        let workers = local.downcast_mut::<Vec<usize>>().unwrap();
        assert_eq!(value(input), 1);
        if workers.len() == 2 {
            assert_ne!(workers[0], workers[1]);
            return Ok(SinkResult::NeedMoreInput);
        }
        workers.push(ctx.worker_id());
        let token = ctx.prepare_suspend(WaitCause::OutputBackpressure)?;
        self.0
            .send((token.waker_slot.clone(), ctx.worker_id()))
            .unwrap();
        Ok(SinkResult::Blocked(token))
    }
}

#[test]
fn migrate_local_cursor_and_ignore_old_waker_during_next_wait() {
    let pool = pool(2);
    let (tx, rx) = mpsc::channel();
    let run = schedule(pipeline(once()), Arc::new(PausedSink(tx))).execute(
        &pool,
        QueryId::new_v7(),
        TaskPriority::Analytical,
    );
    let (first, original) = rx.recv_timeout(TIMEOUT).unwrap();
    suspended(&first);
    // Occupy both workers with test gates and release only the other worker.
    let (tx, rx_gate) = mpsc::channel();
    for _ in 0..2 {
        let tx = tx.clone();
        pool.submit_fn(QueryId::new_v7(), TaskPriority::Interactive, move |lease| {
            let (release, gate) = mpsc::channel();
            tx.send((lease.worker_id(), release)).unwrap();
            gate.recv_timeout(TIMEOUT).unwrap();
        })
        .unwrap();
    }
    let gates = [
        rx_gate.recv_timeout(TIMEOUT).unwrap(),
        rx_gate.recv_timeout(TIMEOUT).unwrap(),
    ];
    let old = usize::from(gates[0].0 != original);
    gates[1 - old].1.send(()).unwrap();
    first.wake();
    let (second, worker) = rx.recv_timeout(TIMEOUT).unwrap();
    assert_ne!(worker, original);
    suspended(&second);
    gates[old].1.send(()).unwrap();
    first.wake();
    assert_eq!(second.state(), TaskState::Suspended);
    second.wake();
    run.wait_timeout(TIMEOUT).unwrap().unwrap();
}

struct Build {
    finalized: mpsc::Sender<(Arc<TaskWaker>, IoCompletionGuard<GlobalState>)>,
    calls: AtomicUsize,
}

impl Sink for Build {
    fn name(&self) -> &'static str {
        "shared build"
    }
    fn init_global(&self, _: &ExecutionContext) -> BrewResult<GlobalState> {
        Ok(Arc::new(AtomicUsize::new(0)))
    }
    fn sink(
        &self,
        _: &TaskContext,
        _: &dyn Any,
        _: &mut dyn Any,
        _: &Chunk,
    ) -> BrewResult<SinkResult> {
        Ok(SinkResult::NeedMoreInput)
    }
    fn combine(&self, _: &TaskContext, global: &dyn Any, _: LocalState) -> BrewResult<()> {
        global
            .downcast_ref::<AtomicUsize>()
            .unwrap()
            .fetch_add(1, SeqCst);
        Ok(())
    }
    fn finalize(&self, ctx: &ExecutionContext, global: GlobalState) -> BrewResult<FinalizeResult> {
        assert_eq!(
            global.downcast_ref::<AtomicUsize>().unwrap().load(SeqCst),
            3
        );
        if self.calls.fetch_add(1, SeqCst) == 0 {
            let wait = ctx.prepare_suspend(WaitCause::ExternalInput)?;
            self.finalized
                .send((wait.waker_slot.clone(), ctx.track_io(global)?))
                .unwrap();
            return Ok(FinalizeResult::Blocked(wait));
        }
        Ok(FinalizeResult::Finished)
    }
}

fn paused(tx: mpsc::Sender<Arc<TaskWaker>>) -> Pipeline {
    pipeline(scan(move |ctx, n| {
        if n == 0 {
            let wait = ctx.prepare_suspend(WaitCause::ExternalInput)?;
            tx.send(wait.waker_slot.clone()).unwrap();
            return Ok(SourceResult::Blocked(wait));
        }
        Ok(SourceResult::Finished)
    }))
}

#[test]
fn shared_sink_fan_in_waits_for_finalize_and_reclaims_before_probe_finishes() {
    let pool = pool(2);
    let mut builder = PipelineBuilder::default();
    let (tx, blocked) = mpsc::channel();
    let (finalized, rx) = mpsc::channel();
    let build = Arc::new(Build {
        finalized,
        calls: AtomicUsize::new(0),
    });
    let left = builder
        .add_stage(
            vec![Pipeline::new(once(), vec![], 4).unwrap(), paused(tx)],
            build.clone(),
            vec![],
        )
        .unwrap();
    let other = Arc::new(Collect::default());
    let right = builder
        .add_stage(vec![pipeline(once())], other.clone(), vec![])
        .unwrap();
    let (started, probe) = mpsc::channel();
    builder
        .add_stage(
            vec![paused(started)],
            Arc::new(Collect::default()),
            vec![left, right],
        )
        .unwrap();
    let run = builder
        .build()
        .unwrap()
        .execute(&pool, QueryId::new_v7(), TaskPriority::Analytical);
    let branch = blocked.recv_timeout(TIMEOUT).unwrap();
    suspended(&branch);
    assert_eq!(build.calls.load(SeqCst), 0);
    branch.wake();
    let (finalize, guard) = rx.recv_timeout(TIMEOUT).unwrap();
    suspended(&finalize);
    assert!(probe.try_recv().is_err());
    let weak: Weak<dyn Any + Send + Sync> = Arc::downgrade(guard.resources());
    finalize.wake();
    let wake = probe.recv_timeout(TIMEOUT).unwrap();
    suspended(&wake);
    assert_eq!(other.finalizes.load(SeqCst), 1);
    assert_eq!(build.calls.load(SeqCst), 2);
    assert!(weak.upgrade().is_some());
    drop(guard);
    let deadline = Instant::now() + TIMEOUT;
    while weak.upgrade().is_some() {
        assert!(Instant::now() < deadline);
    }
    assert!(run.wait_timeout(Duration::ZERO).is_none());
    wake.wake();
    run.wait_timeout(TIMEOUT).unwrap().unwrap();
}

#[test]
fn reject_invalid_graph_and_closed_pool() {
    let mut b = PipelineBuilder::default();
    let sink = Arc::new(Collect::default());
    assert!(PipelineBuilder::default().build().is_err());
    assert!(Pipeline::new(once(), vec![], 0).is_err());
    assert!(b.add_stage(vec![], sink.clone(), vec![]).is_err());
    let id = b
        .add_stage(vec![pipeline(once())], sink.clone(), vec![])
        .unwrap();
    assert!(
        b.add_stage(vec![pipeline(once())], sink, vec![id, id])
            .is_err()
    );
    let pool = pool(1);
    pool.shutdown();
    assert!(
        b.build()
            .unwrap()
            .execute(&pool, QueryId::new_v7(), TaskPriority::Interactive)
            .wait()
            .is_err()
    );
}

#[test]
fn error_cancels_suspended_peer_and_skips_finalize_and_dependents() {
    let pool = pool(1);
    let (tx, rx) = mpsc::channel();
    let bad = pipeline(scan(|ctx, _| {
        let status = CurrentThread::status();
        assert_eq!(status.query_id, Some(ctx.query_id()));
        assert_eq!(status.worker_id, Some(WorkerId(0)));
        assert!(status.task_id.is_some());
        Err(BrewError::io_error("read failed"))
    }));
    let sink = Arc::new(Collect::default());
    let mut b = PipelineBuilder::default();
    let id = b
        .add_stage(vec![paused(tx), bad], sink.clone(), vec![])
        .unwrap();
    b.add_stage(vec![pipeline(once())], sink.clone(), vec![id])
        .unwrap();
    let run = b
        .build()
        .unwrap()
        .execute(&pool, QueryId::new_v7(), TaskPriority::Analytical);
    let wake = rx.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(
        run.wait_timeout(TIMEOUT).unwrap().unwrap_err().kind(),
        ErrorKind::IoError
    );
    wake.wake();
    assert_eq!(wake.state(), TaskState::Done);
    assert_eq!(sink.finalizes.load(SeqCst), 0);
    assert!(sink.rows.lock().unwrap().is_empty());
    assert_eq!(CurrentThread::status(), Default::default());
}

#[test]
fn background_yields_at_chunk_boundary() {
    let pool = Arc::new(pool(1));
    let out = Arc::new(Collect::default());
    let queue = pool.submitter();
    let observed = Arc::new(AtomicUsize::new(0));
    let count = observed.clone();
    let source = scan(move |ctx, n| {
        let status = CurrentThread::status();
        assert_eq!(status.query_id, Some(ctx.query_id()));
        assert_eq!(status.worker_id, Some(WorkerId(0)));
        assert!(status.task_id.is_some());
        if n == 0 {
            let count = count.clone();
            queue.submit(Arc::new(Interactive(count, QueryId::new_v7())))?;
        } else {
            assert_eq!(count.load(SeqCst), 1);
        }
        Ok(if n < 40 {
            SourceResult::HaveMore(chunk(n as u32)?)
        } else {
            SourceResult::Finished
        })
    });
    struct Interactive(Arc<AtomicUsize>, QueryId);
    impl brew_runtime::RunnableTask for Interactive {
        fn query_id(&self) -> QueryId {
            self.1
        }
        fn priority(&self) -> TaskPriority {
            TaskPriority::Interactive
        }
        fn run_slice(&self, _: &brew_runtime::WorkerLease) {
            assert_eq!(CurrentThread::status().query_id, Some(self.1));
            assert_eq!(CurrentThread::status().task_id, None);
            self.0.fetch_add(1, SeqCst);
        }
    }
    schedule(pipeline(source), out.clone())
        .execute(&pool, QueryId::new_v7(), TaskPriority::Background)
        .wait_timeout(TIMEOUT)
        .unwrap()
        .unwrap();
    pool.shutdown_graceful();
    assert!(pool.metrics_snapshot().bg_yields_total > 0);
    assert_eq!(pool.metrics_snapshot().active_bg_workers, 0);
    assert_eq!(*out.rows.lock().unwrap(), (0..40).collect::<Vec<_>>());
}

#[test]
fn panic_after_registering_a_wait_releases_task_and_lease() {
    let pool = pool(1);
    let (send, receive) = mpsc::channel();
    let source = scan(move |ctx, _| {
        let wait = ctx.prepare_suspend(WaitCause::ExternalInput)?;
        send.send(wait.waker_slot).unwrap();
        panic!("injected source failure")
    });
    let run = schedule(pipeline(source), Arc::new(Collect::default())).execute(
        &pool,
        QueryId::new_v7(),
        TaskPriority::Analytical,
    );
    let waker = receive.recv_timeout(TIMEOUT).unwrap();
    assert_eq!(
        run.wait_timeout(TIMEOUT).unwrap().unwrap_err().kind(),
        ErrorKind::Internal
    );
    waker.wake();
    assert_eq!(waker.state(), TaskState::Done);
    assert_eq!(pool.metrics_snapshot().active_workers, 0);
}

#[test]
fn resume_rejected_after_pool_shutdown_drains_execution() {
    let pool = pool(1);
    let (send, receive) = mpsc::channel();
    let run = schedule(paused(send), Arc::new(Collect::default())).execute(
        &pool,
        QueryId::new_v7(),
        TaskPriority::Analytical,
    );
    let waker = receive.recv_timeout(TIMEOUT).unwrap();
    suspended(&waker);
    pool.shutdown();
    waker.wake();
    assert_eq!(
        run.wait_timeout(TIMEOUT).unwrap().unwrap_err().kind(),
        ErrorKind::Cancelled
    );
    assert_eq!(waker.state(), TaskState::Done);
}

mod io {
    use std::sync::Barrier;

    use brew_common::DatabaseId;
    use brew_filesystem::{FileHandle, FileId, FileIdentity, LocalFileSystem};
    use brew_runtime::{
        BlockId, BufferManager, BufferManagerConfig, IoBackend, IoCompletion, IoManager,
        IoManagerConfig, IoOp, IoOutcome, IoPriority, IoSubmission, IoToken, MemoryManager,
        MemoryManagerConfig, flush_current_thread_slab,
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
        let mm = MemoryManager::new(MemoryManagerConfig::default(), usize::MAX).unwrap();
        let cache = BufferManager::new(BufferManagerConfig::default(), &mm).unwrap();
        let (submitted, pending) = mpsc::channel();
        let (complete, completed) = mpsc::channel();
        let (cancelled, cancels) = mpsc::channel();
        let backend = Arc::new(Delayed {
            submitted,
            completed: Mutex::new(completed),
            cancelled,
        });
        let io =
            Arc::new(IoManager::with_backend(IoManagerConfig::default(), &mm, backend).unwrap());

        let query = QueryId::new_v7();
        let identity = FileIdentity::new(DatabaseId::new_v7(), FileId::new_v7(), 1);
        let path = std::env::temp_dir().join(format!("brew-pipeline-{query}"));
        let file = LocalFileSystem::local(false, 4096)
            .unwrap()
            .open(
                path.to_str().unwrap(),
                brew_runtime::OpenPurpose::TempSpill.options(identity),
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
            let (permit, aligned) =
                manager.try_acquire_admission(4096, 4096, IoPriority::Normal)?;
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
        let run = schedule(pipeline(source), sink.clone()).execute(
            &pool,
            query,
            TaskPriority::Analytical,
        );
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
        assert!(mm.root_tracker().reserved_bytes() >= 3 * 4096);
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
        assert_eq!(mm.root_tracker().reserved_bytes(), 0);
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
        let mm = MemoryManager::new(MemoryManagerConfig::default(), usize::MAX).unwrap();
        let (submitted, _) = mpsc::channel();
        let (_complete, completed) = mpsc::channel();
        let (cancelled, cancels) = mpsc::channel();
        let backend = Arc::new(Delayed {
            submitted,
            completed: Mutex::new(completed),
            cancelled,
        });
        let io =
            Arc::new(IoManager::with_backend(IoManagerConfig::default(), &mm, backend).unwrap());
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
        let mm = MemoryManager::new(MemoryManagerConfig::default(), usize::MAX).unwrap();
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
            LocalFileSystem::local(false, 4096)
                .unwrap()
                .open(
                    path.to_str().unwrap(),
                    brew_runtime::OpenPurpose::TempSpill.options(identity),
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
}

#[test]
fn managed_pin_survives_slice_and_releases_on_last_remote_drop() {
    use brew_runtime::{Allocation, Allocator, MemoryManager};
    use brew_vector::{Buffer, BufferPin};

    #[derive(Debug)]
    struct Pin(Allocation);

    // SAFETY: The private wrapper freezes the allocation for its whole lifetime.
    unsafe impl BufferPin for Pin {
        fn as_bytes(&self) -> &[u8] {
            self.0.as_slice()
        }
    }

    let mm = MemoryManager::new(Default::default(), usize::MAX).unwrap();
    let query = mm.create_query_tracker(QueryId::new_v7(), None).unwrap();
    let mut block = Allocator::new(query)
        .allocate(std::alloc::Layout::new::<[u64; 4]>())
        .unwrap();
    block.as_mut_slice()[8..16].copy_from_slice(&42u64.to_ne_bytes());
    let addr = block.as_slice().as_ptr() as usize;
    let pin = Arc::new(Pin(block));
    assert!(Buffer::<u64>::from_pin(pin.clone(), 1, 1).is_err());
    let values = Buffer::<u64>::from_pin(pin, 0, 4).unwrap();
    let view = values.slice(1, 1).unwrap();
    assert_eq!(view.as_slice().as_ptr() as usize, addr + 8);
    let copy = view.detach_pin();
    drop(values);
    assert_eq!(mm.root_tracker().allocation_stats().live_bytes, 32);
    std::thread::spawn(move || assert_eq!(view.as_slice(), &[42]))
        .join()
        .unwrap();
    assert_eq!(mm.root_tracker().allocation_stats().live_bytes, 0);
    assert_eq!(copy.as_slice(), &[42]);
    brew_runtime::flush_current_thread_slab();
    assert_eq!(mm.root_tracker().reserved_bytes(), 0);
}
