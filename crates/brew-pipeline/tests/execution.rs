use std::any::Any;
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex, Weak, mpsc};
use std::time::{Duration, Instant};

use brew_common::{BrewError, BrewResult, ErrorKind, QueryId};
use brew_pipeline::*;
use brew_runtime::{TaskPriority, WorkerPool, WorkerPoolConfig};
use brew_vector::{Chunk, Form, ScalarValue, Vector};

const TIMEOUT: Duration = Duration::from_secs(5);

fn pool(worker_threads: usize) -> WorkerPool {
    WorkerPool::new(WorkerPoolConfig {
        worker_threads,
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
    let bad = pipeline(scan(|_, _| Err(BrewError::io_error("read failed"))));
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
}

#[test]
fn background_yields_at_chunk_boundary() {
    let pool = Arc::new(pool(1));
    let out = Arc::new(Collect::default());
    let queue = pool.submitter();
    let observed = Arc::new(AtomicUsize::new(0));
    let count = observed.clone();
    let source = scan(move |_, n| {
        if n == 0 {
            let count = count.clone();
            queue.submit(Arc::new(Interactive(count)))?;
        } else {
            assert_eq!(count.load(SeqCst), 1);
        }
        Ok(if n < 40 {
            SourceResult::HaveMore(chunk(n as u32)?)
        } else {
            SourceResult::Finished
        })
    });
    struct Interactive(Arc<AtomicUsize>);
    impl brew_runtime::RunnableTask for Interactive {
        fn query_id(&self) -> QueryId {
            QueryId::new_v7()
        }
        fn priority(&self) -> TaskPriority {
            TaskPriority::Interactive
        }
        fn run_slice(&self, _: &brew_runtime::WorkerLease) {
            self.0.fetch_add(1, SeqCst);
        }
    }
    schedule(pipeline(source), out.clone())
        .execute(&pool, QueryId::new_v7(), TaskPriority::Background)
        .wait_timeout(TIMEOUT)
        .unwrap()
        .unwrap();
    assert!(pool.metrics_snapshot().bg_yields_total > 0);
    assert_eq!(*out.rows.lock().unwrap(), (0..40).collect::<Vec<_>>());
}

#[path = "execution/io.rs"]
mod io;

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
