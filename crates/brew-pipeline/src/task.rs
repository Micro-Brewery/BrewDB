use std::cell::OnceCell;
use std::collections::HashMap;
use std::fmt;
use std::ops::Deref;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::time::Duration;

use brew_common::{BrewError, BrewResult, QueryId, error};
use brew_runtime::{
    IoManager, IoToken, RunnableTask, TaskPriority, WorkerLease, WorkerPool, WorkerSubmitter,
};

use crate::schedule::{Step, Work};

/// Scheduling state of a whole task. An operator's `Blocked` result leads
/// to a suspension attempt, which can race with the registered callback.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum TaskState {
    /// Registered in the execution but never submitted.
    Idle,
    /// A single submission owns the right to start the next slice.
    Ready,
    /// A worker owns the task's local state for this slice.
    Running,
    /// Entered before exposing a waker. The worker still owns the handoff.
    Suspending,
    /// Lease returned. A wakeup can now enqueue the task directly.
    Suspended,
    /// The callback arrived early. Only the worker may enqueue the next slice.
    WokenWhileSuspending,
    /// Execution has stopped. Outstanding I/O can still hold resources.
    Done,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WaitCause {
    SlowIo(IoToken),
    ExternalInput,
    OutputBackpressure,
}

#[derive(Debug)]
pub struct WaitToken {
    pub cause: WaitCause,
    pub waker_slot: Arc<TaskWaker>,
}

/// One registration, one notification. An old callback cannot wake the
/// next suspension even if the task cycles back to Suspended.
#[derive(Debug)]
pub struct TaskWaker {
    task: Weak<PipelineTask>,
    notified: AtomicBool,
    #[cfg(test)]
    before_commit: std::sync::OnceLock<Arc<std::sync::Barrier>>,
}

impl TaskWaker {
    pub fn wake(&self) {
        if !self.notified.swap(true, Ordering::AcqRel)
            && let Some(task) = self.task.upgrade()
        {
            task.notify();
        }
    }

    pub fn state(&self) -> TaskState {
        self.task.upgrade().map_or(TaskState::Done, |t| t.state())
    }

    /// Outstanding callbacks for this task, including after cancellation.
    pub fn inflight_io(&self) -> u32 {
        self.task
            .upgrade()
            .map_or(0, |t| t.inflight_io.load(Ordering::Acquire))
    }
}

/// Execution-wide cancellation. The first failure or explicit cancellation wins.
#[derive(Debug)]
pub struct CancelToken {
    cancelled: AtomicBool,
    run: Weak<Run>,
}

impl CancelToken {
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Relaxed)
    }

    pub fn cancel(&self, reason: impl Into<String>) {
        if let Some(run) = self.run.upgrade() {
            run.fail(BrewError::cancelled(reason));
        }
    }
}

#[derive(Debug)]
pub struct ExecutionContext<'a> {
    registration: OnceCell<Arc<TaskWaker>>,
    task: &'a PipelineTask,
}

impl ExecutionContext<'_> {
    pub fn query_id(&self) -> QueryId {
        self.task.run.query
    }

    pub fn cancel_token(&self) -> &Arc<CancelToken> {
        &self.task.run.cancel
    }

    pub(crate) fn check_cancelled(&self) -> BrewResult<()> {
        if self.cancel_token().is_cancelled() {
            return Err(BrewError::cancelled("pipeline cancelled"));
        }
        Ok(())
    }

    pub(crate) fn chunks_per_slice(&self) -> usize {
        self.task.run.chunks_per_slice
    }

    pub(crate) fn worker_count(&self) -> u32 {
        self.task.run.workers
    }

    fn enter_suspending(&self) -> BrewResult<Arc<TaskWaker>> {
        self.check_cancelled()?;
        if !self
            .task
            .transition(TaskState::Running, TaskState::Suspending)
        {
            return Err(BrewError::internal("duplicate wait registration"));
        }
        let waker = Arc::new(TaskWaker {
            task: self.task.this.clone(),
            notified: AtomicBool::new(false),
            #[cfg(test)]
            before_commit: std::sync::OnceLock::new(),
        });
        self.registration.set(waker.clone()).unwrap();
        Ok(waker)
    }

    /// Call before registering with a channel. Return the same token via
    /// Blocked even if the channel wakes synchronously during registration.
    pub fn prepare_suspend(&self, cause: WaitCause) -> BrewResult<WaitToken> {
        Ok(WaitToken {
            cause,
            waker_slot: self.enter_suspending()?,
        })
    }

    /// Retain resources for an independent operation until its completion
    /// callback drops the guard. Commit-critical operations are never aborted.
    pub fn track_io<T: Send + 'static>(&self, resources: T) -> BrewResult<IoCompletionGuard<T>> {
        let task = self.task.this.upgrade().expect("executing task");
        let mut progress = task.run.progress.lock().unwrap();
        self.check_cancelled()?;
        let id = progress.next_id();
        progress.io.insert(id, None);
        task.inflight_io.fetch_add(1, Ordering::AcqRel);
        drop(progress);
        Ok(IoCompletionGuard {
            task,
            id,
            resources: Some(resources),
            wake: None,
        })
    }

    /// Register before submission, including for inline completions. Move
    /// the guard into the callback and publish its result before dropping it.
    /// Pass the engine-owned manager for cancellable operations only.
    pub fn submit_io<T: Send + 'static>(
        &self,
        resources: T,
        manager: Option<&Arc<IoManager>>,
        submit: impl FnOnce(IoCompletionGuard<T>) -> BrewResult<IoToken>,
    ) -> BrewResult<WaitToken> {
        let waker_slot = self.enter_suspending()?;
        let mut guard = self.track_io(resources)?;
        let id = guard.id;
        guard.wake = Some(waker_slot.clone());
        let token = submit(guard)?;
        if let Some(manager) = manager {
            let mut progress = self.task.run.progress.lock().unwrap();
            // Completion can remove this registration before submit returns.
            if let Some(entry) = progress.io.get_mut(&id) {
                if self.cancel_token().is_cancelled() {
                    drop(progress);
                    let _ = manager.cancel(token);
                } else {
                    *entry = Some((Arc::downgrade(manager), token));
                }
            }
        }
        Ok(WaitToken {
            cause: WaitCause::SlowIo(token),
            waker_slot,
        })
    }
}

#[derive(Debug)]
pub struct TaskContext<'a> {
    execution: ExecutionContext<'a>,
    lease: &'a WorkerLease,
}

impl<'a> Deref for TaskContext<'a> {
    type Target = ExecutionContext<'a>;
    fn deref(&self) -> &Self::Target {
        &self.execution
    }
}

impl TaskContext<'_> {
    pub fn worker_id(&self) -> usize {
        self.lease.worker_id()
    }

    pub fn should_yield(&self) -> bool {
        self.lease.should_yield()
    }
}

/// Keep file handles, pins, reservation owners and any shared state alive
/// until the backend has stopped accessing them, including after cancellation.
#[derive(Debug)]
#[must_use]
pub struct IoCompletionGuard<T> {
    task: Arc<PipelineTask>,
    id: usize,
    resources: Option<T>,
    wake: Option<Arc<TaskWaker>>,
}

impl<T> IoCompletionGuard<T> {
    pub fn resources(&self) -> &T {
        self.resources.as_ref().unwrap()
    }

    /// Report an asynchronous failure before publishing completion.
    pub fn fail(self, error: BrewError) {
        // This operation has completed. Only its peers need cancellation.
        if let Some(cancel) = self.task.run.progress.lock().unwrap().io.get_mut(&self.id) {
            *cancel = None;
        }
        self.task.run.fail(error);
    }
}

impl<T> Drop for IoCompletionGuard<T> {
    fn drop(&mut self) {
        drop(self.resources.take());
        self.task.inflight_io.fetch_sub(1, Ordering::AcqRel);
        let run = &self.task.run;
        let mut progress = run.progress.lock().unwrap();
        progress.io.remove(&self.id);
        run.signal_if_finished(&progress);
        drop(progress);
        if let Some(waker) = self.wake.take() {
            waker.wake();
        }
    }
}

#[derive(Default)]
struct Progress {
    next: usize,
    tasks: HashMap<usize, Arc<PipelineTask>>,
    io: HashMap<usize, Option<(Weak<IoManager>, IoToken)>>,
    error: Option<BrewError>,
}

impl Progress {
    fn next_id(&mut self) -> usize {
        self.next += 1;
        self.next
    }
    fn finished(&self) -> bool {
        self.tasks.is_empty() && self.io.is_empty()
    }
    fn result(&self) -> BrewResult<()> {
        self.error.clone().map_or(Ok(()), Err)
    }
}

struct Run {
    query: QueryId,
    priority: TaskPriority,
    workers: u32,
    chunks_per_slice: usize,
    pool: WorkerSubmitter,
    cancel: Arc<CancelToken>,
    progress: Mutex<Progress>,
    finished: Condvar,
}

impl Run {
    fn signal_if_finished(&self, progress: &Progress) {
        if progress.finished() {
            self.finished.notify_all();
        }
    }

    fn fail(&self, error: BrewError) {
        let mut progress = self.progress.lock().unwrap();
        if progress.error.is_some() || progress.finished() {
            return;
        }
        progress.error = Some(error);
        self.cancel.cancelled.store(true, Ordering::Release);
        let tasks: Vec<_> = progress.tasks.values().cloned().collect();
        let io: Vec<_> = progress.io.values_mut().filter_map(Option::take).collect();
        drop(progress);
        for task in tasks {
            task.cancel();
        }
        for (manager, token) in io {
            if let Some(manager) = manager.upgrade() {
                let _ = manager.cancel(token);
            }
        }
    }

    // Register siblings together before submission. A completing parent stays
    // registered through this handoff so waiters cannot observe a false zero.
    fn schedule(self: &Arc<Self>, work: Vec<Work>) {
        if work.is_empty() {
            return;
        }
        let mut progress = self.progress.lock().unwrap();
        if progress.error.is_some() {
            return;
        }
        let mut tasks = Vec::with_capacity(work.len());
        for item in work {
            let id = progress.next_id();
            let task = Arc::new_cyclic(|this| PipelineTask {
                id,
                this: this.clone(),
                run: self.clone(),
                state: AtomicU8::new(TaskState::Idle as u8),
                inflight_io: AtomicU32::new(0),
                slot: Mutex::new(Slot {
                    work: Some(item),
                    result: None,
                }),
            });
            progress.tasks.insert(id, task.clone());
            tasks.push(task);
        }
        drop(progress);
        for task in tasks {
            assert!(task.transition(TaskState::Idle, TaskState::Ready));
            task.enqueue();
        }
    }
}

/// Keep the owning worker pool alive through execution. Dropping this
/// handle requests cancellation. Only callers outside the compute pool wait.
pub struct Execution(Arc<Run>);

impl fmt::Debug for Execution {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Execution")
            .field("query", &self.0.query)
            .finish_non_exhaustive()
    }
}

impl Execution {
    pub(crate) fn start(
        pool: &WorkerPool,
        query: QueryId,
        priority: TaskPriority,
        chunks_per_slice: usize,
        roots: Vec<Work>,
    ) -> Self {
        let run = Arc::new_cyclic(|weak| Run {
            query,
            priority,
            chunks_per_slice,
            workers: u32::try_from(pool.worker_count()).unwrap_or(u32::MAX),
            pool: pool.submitter(),
            cancel: Arc::new(CancelToken {
                cancelled: AtomicBool::new(false),
                run: weak.clone(),
            }),
            progress: Mutex::default(),
            finished: Condvar::new(),
        });
        run.schedule(roots);
        Self(run)
    }

    pub fn cancel_token(&self) -> &Arc<CancelToken> {
        &self.0.cancel
    }

    pub fn inflight_io(&self) -> usize {
        self.0.progress.lock().unwrap().io.len()
    }

    pub fn wait(&self) -> BrewResult<()> {
        let progress = self.0.progress.lock().unwrap();
        self.0
            .finished
            .wait_while(progress, |p| !p.finished())
            .unwrap()
            .result()
    }

    pub fn wait_timeout(&self, timeout: Duration) -> Option<BrewResult<()>> {
        let progress = self.0.progress.lock().unwrap();
        let (p, _) = self
            .0
            .finished
            .wait_timeout_while(progress, timeout, |p| !p.finished())
            .unwrap();
        p.finished().then(|| p.result())
    }
}

impl Drop for Execution {
    fn drop(&mut self) {
        self.0.cancel.cancel("execution handle dropped");
    }
}

// Mutex only at slice handoff. No lock is held during user code or I/O.
struct Slot {
    work: Option<Work>,
    result: Option<BrewResult<Step>>,
}

struct PipelineTask {
    id: usize,
    this: Weak<Self>,
    run: Arc<Run>,
    state: AtomicU8,
    inflight_io: AtomicU32,
    slot: Mutex<Slot>,
}

impl fmt::Debug for PipelineTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PipelineTask")
            .field("id", &self.id)
            .field("state", &self.state())
            .finish_non_exhaustive()
    }
}

impl PipelineTask {
    fn state(&self) -> TaskState {
        use TaskState::*;
        [
            Idle,
            Ready,
            Running,
            Suspending,
            Suspended,
            WokenWhileSuspending,
            Done,
        ][self.state.load(Ordering::Acquire) as usize]
    }

    fn transition(&self, from: TaskState, to: TaskState) -> bool {
        self.state
            .compare_exchange(from as u8, to as u8, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    fn enqueue(&self) {
        if self.run.cancel.is_cancelled() {
            self.finish();
        } else if let Err(error) = self
            .run
            .pool
            .submit(self.this.upgrade().expect("live task"))
        {
            self.run.fail(error);
            self.finish();
        }
    }

    fn finish(&self) {
        self.state.store(TaskState::Done as u8, Ordering::Release);
        let work = self.slot.lock().unwrap().work.take();
        drop(work);
        let mut progress = self.run.progress.lock().unwrap();
        progress.tasks.remove(&self.id);
        self.run.signal_if_finished(&progress);
    }

    fn cancel(&self) {
        use TaskState::*;
        // Publish cancellation in the same modification order as prepare /
        // commit. If still Running, the next CAS acquires the cancellation.
        self.state.fetch_or(0, Ordering::AcqRel);
        if !self.transition(Suspending, WokenWhileSuspending) && self.transition(Suspended, Done) {
            self.finish();
        }
    }

    fn notify(self: &Arc<Self>) {
        use TaskState::*;
        if self.transition(Suspending, WokenWhileSuspending) {
            return;
        }
        if self.run.cancel.is_cancelled() {
            self.cancel();
        } else if self.transition(Suspended, Ready) {
            self.enqueue();
        }
    }

    fn commit_suspend(&self) {
        use TaskState::*;
        if self.run.cancel.is_cancelled() {
            self.finish();
        } else if !self.transition(Suspending, Suspended) {
            assert!(self.transition(WokenWhileSuspending, Ready));
            self.enqueue();
        }
    }
}

impl RunnableTask for PipelineTask {
    fn query_id(&self) -> QueryId {
        self.run.query
    }

    fn task_id(&self) -> Option<usize> {
        Some(self.id)
    }

    fn priority(&self) -> TaskPriority {
        self.run.priority
    }

    fn run_slice(&self, lease: &WorkerLease) {
        assert!(self.transition(TaskState::Ready, TaskState::Running));
        let mut work = self.slot.lock().unwrap().work.take().unwrap();
        let ctx = TaskContext {
            execution: ExecutionContext {
                task: self,
                registration: OnceCell::new(),
            },
            lease,
        };
        let result = catch_unwind(AssertUnwindSafe(|| {
            ctx.check_cancelled()?;
            let step = work.run(&ctx)?;
            match &step {
                Step::Blocked(wait)
                    if ctx
                        .registration
                        .get()
                        .is_some_and(|w| Arc::ptr_eq(w, &wait.waker_slot))
                        && matches!(
                            self.state(),
                            TaskState::Suspending | TaskState::WokenWhileSuspending
                        ) => {}
                Step::Blocked(_) => return Err(BrewError::internal("unregistered wait token")),
                _ if self.state() != TaskState::Running => {
                    return Err(BrewError::internal("registered wait requires Blocked"));
                }
                _ => {}
            }
            Ok(step)
        }))
        .unwrap_or_else(|_| {
            error!(event_code: "PIPELINE_CALLBACK_PANIC", "pipeline callback panicked");
            Err(BrewError::internal("pipeline callback panicked"))
        });
        let mut slot = self.slot.lock().unwrap();
        slot.work = Some(work);
        slot.result = Some(result);
    }

    fn after_slice(&self) {
        let result = self.slot.lock().unwrap().result.take().unwrap();
        match result {
            Ok(Step::Blocked(_wait)) => {
                #[cfg(test)]
                if let Some(barrier) = _wait.waker_slot.before_commit.get() {
                    barrier.wait();
                }
                self.commit_suspend();
            }
            Ok(Step::Yield) => {
                assert!(self.transition(TaskState::Running, TaskState::Ready));
                self.enqueue();
            }
            Ok(Step::Complete(next)) => {
                self.run.schedule(next);
                self.finish();
            }
            Err(error) => {
                self.run.fail(error);
                self.finish();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::mpsc;
    use std::sync::{Arc, Barrier};
    use std::time::Duration;

    use brew_common::{BrewResult, ConfigOptions, MetricsRegistry, QueryId, info};
    use brew_runtime::logging::{LogConfig, RuntimeLogger};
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
            if self.consumed.load(Ordering::Relaxed) == 0 {
                info!("first batch");
            }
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
        let query = QueryId::new_v7();
        let path = std::env::temp_dir().join(format!("brew-pipeline-{query}.log"));
        let mut options = ConfigOptions::new();
        LogConfig::register(&mut options).unwrap();
        let logger = RuntimeLogger::start(
            &options,
            &mut MetricsRegistry::new(),
            std::fs::File::create(&path).unwrap(),
        )
        .unwrap();
        let pool = WorkerPool::new(WorkerPoolConfig {
            threads: 2,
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
            .execute(&pool, query, TaskPriority::Analytical);
        let mut first_task = None;
        for round in 0..ROUNDS {
            let waker = rx
                .recv_timeout(Duration::from_secs(5))
                .unwrap_or_else(|_| panic!("lost wake before round {round}"));
            if round == 0 {
                first_task = Some(waker.task.upgrade().unwrap().id);
            }
            // Worker has returned its lease and is about to commit suspension.
            barrier.wait();
            waker.wake();
            waker.wake();
        }
        run.wait_timeout(Duration::from_secs(5)).unwrap().unwrap();
        pool.shutdown();
        logger.shutdown().unwrap();
        let text = std::fs::read_to_string(&path).unwrap();
        std::fs::remove_file(path).unwrap();
        let ids = format!(
            r#""query_id":"{query}","task_id":{},"worker_id":"#,
            first_task.unwrap()
        );
        // The same sink call is retried after suspension.
        assert_eq!(text.matches(&ids).count(), 2, "{text}");
        assert_eq!(text.matches("first batch").count(), 2);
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
}
