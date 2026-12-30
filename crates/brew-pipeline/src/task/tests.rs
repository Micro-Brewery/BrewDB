use std::any::Any;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::mpsc;
use std::sync::{Arc, Barrier};
use std::time::Duration;

use brew_common::{BrewResult, QueryId};
use brew_runtime::{TaskPriority, WorkerPool, WorkerPoolConfig};
use brew_vector::{Chunk, Form, ScalarValue, Vector};

use crate::{
    Pipeline, PipelineBuilder, Sink, SinkResult, Source, SourceResult, TaskContext, TaskWaker,
    WaitCause,
};

const ROUNDS: u32 = 100_000;
struct Batches {
    next: AtomicU32,
    consumed: AtomicU32,
    barrier: Arc<Barrier>,
    notify: mpsc::Sender<Arc<TaskWaker>>,
}

impl Source for Batches {
    fn name(&self) -> &'static str {
        "numbered batches"
    }
    fn next_chunk(
        &self,
        _: &TaskContext,
        _: &dyn Any,
        _: &mut dyn Any,
    ) -> BrewResult<SourceResult> {
        let n = self.next.fetch_add(1, Ordering::Relaxed);
        if n == ROUNDS {
            return Ok(SourceResult::Finished);
        }
        let col = Vector::new_constant(ScalarValue::UInt32(n), 1)?;
        Ok(SourceResult::HaveMore(Chunk::new(1, vec![col])?))
    }
}

impl Sink for Batches {
    fn name(&self) -> &'static str {
        "backpressure"
    }
    fn init_local(
        &self,
        _: &crate::ExecutionContext,
        _: &dyn Any,
    ) -> BrewResult<crate::LocalState> {
        Ok(Box::new(false))
    }
    fn sink(
        &self,
        ctx: &TaskContext,
        _: &dyn Any,
        local: &mut dyn Any,
        input: &Chunk,
    ) -> BrewResult<SinkResult> {
        let pending = local.downcast_mut::<bool>().unwrap();
        *pending = !*pending;
        if *pending {
            let wait = ctx.prepare_suspend(WaitCause::OutputBackpressure)?;
            wait.waker_slot
                .before_commit
                .set(self.barrier.clone())
                .unwrap();
            self.notify.send(wait.waker_slot.clone()).unwrap();
            return Ok(SinkResult::Blocked(wait));
        }
        let Form::Constant(ScalarValue::UInt32(n)) = input.column(0).unwrap().form() else {
            panic!()
        };
        assert_eq!(*n, self.consumed.fetch_add(1, Ordering::Relaxed));
        Ok(SinkResult::NeedMoreInput)
    }
}

#[test]
fn race_commit_suspend_against_wake_100k() {
    let pool = WorkerPool::new(WorkerPoolConfig {
        worker_threads: 2,
        ..Default::default()
    })
    .unwrap();
    let (tx, rx) = mpsc::channel();
    let barrier = Arc::new(Barrier::new(2));
    let batches = Arc::new(Batches {
        next: AtomicU32::new(0),
        consumed: AtomicU32::new(0),
        barrier: barrier.clone(),
        notify: tx,
    });
    let mut builder = PipelineBuilder::default();
    builder
        .add_stage(
            vec![Pipeline::new(batches.clone(), vec![], 1).unwrap()],
            batches.clone(),
            vec![],
        )
        .unwrap();
    let run = builder
        .build()
        .unwrap()
        .execute(&pool, QueryId::new_v7(), TaskPriority::Analytical);
    for round in 0..ROUNDS {
        let waker = rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap_or_else(|_| panic!("lost wake before round {round}"));
        // Worker has returned its lease and is about to commit suspension.
        barrier.wait();
        waker.wake();
        waker.wake();
    }
    run.wait_timeout(Duration::from_secs(5)).unwrap().unwrap();
    pool.shutdown();
    let metrics = pool.metrics_snapshot();
    // Stage initialization, first slice, one resume per round, finalize.
    assert_eq!(metrics.submitted_total, u64::from(ROUNDS) + 3);
    assert_eq!(metrics.completed_total, metrics.submitted_total);
    assert_eq!(metrics.panics_total, 0);
    assert_eq!(batches.consumed.load(Ordering::Acquire), ROUNDS);
    eprintln!(
        "{ROUNDS} barrier races, {ROUNDS} ordered batches, {} slices, no lost or duplicate wakes",
        metrics.completed_total
    );
}
