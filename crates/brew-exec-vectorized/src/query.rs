//! A built query: the pipelines it runs, in the order they have to run, and the queue the rows come
//! out of.
//!
//! This is what replaced the pull tree. A plan used to become a tree of operators whose root was
//! pulled from, and each pipeline breaker in it drained the tree below it on the first pull. The
//! order that produced was right, because a breaker cannot answer until its input is finished, but
//! it was an order the call stack happened to have rather than one anybody wrote down. Here it is
//! written down: [`Query::run`] takes the pipelines in dependency order and runs each of them to
//! completion.
//!
//! # Where the threads are
//!
//! Inside one pipeline and not across them. Each pipeline runs on as many threads as
//! [`Pipeline::degree`] says, which is bounded by what the database's [`Pool`] will lend, by
//! whether every operator in it will run as more than one instance, and by how many morsels its
//! source has. Then the next one starts.
//!
//! Running two pipelines of one query at the same time is the other kind of parallelism and it is
//! not here. The dependency edges say which pairs could overlap, so the information is already
//! written down, and what is missing is a scheduler that holds several pipelines at once rather
//! than a driver that is handed one. It is also worth much less: the shapes in ClickBench are a
//! scan feeding an aggregate feeding a sort, which is a chain, and a chain has nothing to overlap.

use std::collections::VecDeque;
use std::sync::Arc;

use brew_common::metrics::{Document, Driver, Span};
use brew_common::{Cancel, Error, Result};

use brew_pipeline::{Execution, Executor, MaterializedResult, Pipeline, RootReader, RowSink};
use brew_pipeline::{Lease, Pool};
use brew_vector::Chunk;

use brew_expr::BoundSchema;

/// How the root of a read query should deliver its rows.
pub enum ResultTarget<'a> {
    /// Return flat batches. Some protocols also need the ordered prefix on a driver error.
    Caller {
        /// Receive the available prefix once, before the original error is returned.
        before_error: Option<&'a mut dyn FnMut(MaterializedResult)>,
    },
    /// Preserve vector encodings for storage.
    Table,
    /// Deliver flat batches on the caller's thread while workers run.
    Stream {
        /// The receiver selected by the statement owner.
        sink: &'a mut dyn RowSink,
        /// Source columns to describe to the receiver.
        origins: &'a [Option<brew_common::Origin>],
        /// Maximum buffered rows before workers wait.
        bound: usize,
    },
}

impl std::fmt::Debug for ResultTarget<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Caller { .. } => f.write_str("Caller"),
            Self::Table => f.write_str("Table"),
            Self::Stream { bound, .. } => {
                f.debug_struct("Stream").field("bound", bound).finish_non_exhaustive()
            }
        }
    }
}

/// A plan that has been built and is ready to run.
///
/// It borrows the plan and the catalog it was built from, which is what `'a` is. A scan reads its
/// rows out of the catalog's table rather than copying them and an expression reads its constants
/// out of the plan's arena, so a query cannot outlive either.
#[derive(Debug)]
pub struct Query<'a> {
    /// Common dependency execution and per-run driver measurements.
    executor: Executor<'a>,
    /// Where the last pipeline puts its rows.
    reader: Option<RootReader>,
    /// What the query produces.
    schema: BoundSchema,
    /// Whether a pipeline reads a stored table or a file, rather than only statistics kept about
    /// one, constants and the rows of other pipelines.
    reads: bool,
}

impl<'a> Query<'a> {
    /// A query over pipelines that are already in dependency order, each paired with its driver.
    ///
    /// # Errors
    ///
    /// [`ErrorCode::Internal`](brew_common::ErrorCode::Internal) if a pipeline waits for one that
    /// does not come before it. That is a builder bug rather than anything a query can cause, and it
    /// is checked here because running the pipelines in the wrong order reads a buffer nobody has
    /// filled yet and answers with no rows rather than failing.
    pub(crate) fn new(
        pipelines: Vec<Pipeline<'a>>,
        drivers: Vec<Arc<Driver>>,
        reader: Option<RootReader>,
        schema: BoundSchema,
    ) -> Result<Self> {
        Ok(Self { executor: Executor::new(pipelines, drivers)?, reader, schema, reads: true })
    }

    /// The same query, saying whether it reads a stored table or a file.
    pub(crate) fn reading(mut self, reads: bool) -> Self {
        self.reads = reads;
        self
    }

    /// Whether running the query reads a stored table or a file. A query that does not is answered
    /// out of the statistics kept about its tables, or out of constants, and runs in no time.
    #[must_use]
    pub fn reads_tables(&self) -> bool {
        self.reads
    }

    /// The columns this query produces.
    #[must_use]
    pub fn schema(&self) -> &BoundSchema {
        &self.schema
    }

    /// How many pipelines the query runs.
    #[must_use]
    pub fn pipelines(&self) -> usize {
        self.executor.pipelines()
    }

    /// Runs every pipeline, stopping at the first one that fails.
    ///
    /// Each one is timed against its own driver, which is the loop that runs a pipeline rather than
    /// any operator in it. That time is not nothing: on a scan of ten million rows the loop goes
    /// round ten thousand times, and none of it sits inside an operator's own span, so without a
    /// driver it is time the metrics document cannot account for.
    ///
    /// The lease is taken per pipeline and given back at the end of it, so a query whose scan uses
    /// nine threads and whose sort uses one holds nine for as long as the scan and one after that,
    /// and the threads it is not using are there for whatever else the database is running.
    ///
    /// How many threads it borrows and how many instances it runs are two numbers. The instances
    /// are what the source has work for. The borrow is the wider of that and what the sink says it
    /// can finish on, because the finish happens on the same threads with every instance already
    /// joined, and a hash aggregate merging a million groups is not the same width as the scan that
    /// fed it.
    ///
    /// # Errors
    ///
    /// Whatever any operator reports, or [`ErrorCode::Interrupt`](brew_common::ErrorCode::Interrupt)
    /// if the token says to stop. The check is per chunk, in the driver, which is why no operator
    /// here holds a token of its own except the join, whose nested loop can outlive a chunk.
    pub fn run(&self, cancel: &Cancel, pool: &Pool) -> Result<()> {
        self.executor.run(cancel, pool)
    }

    /// Runs every pipeline the same way, on every thread the pool has free however busy the
    /// machine is, which is how a load into a table runs. See [`Pool::lease_all`].
    ///
    /// # Errors
    ///
    /// The same as [`Query::run`].
    pub fn run_loading(&self, cancel: &Cancel, pool: &Pool) -> Result<()> {
        self.executor.run_loading(cancel, pool)
    }

    /// Runs every pipeline on threads that are already lent, which is what a query run from inside
    /// another one's finish has to do, since asking the pool again would wait for itself.
    ///
    /// # Errors
    ///
    /// The same as [`Query::run`].
    pub(crate) fn run_on(&self, cancel: &Cancel, lease: &Lease<'_>) -> Result<()> {
        self.executor.run_on(cancel, lease)
    }

    /// CPU nanoseconds this query burned on threads other than the one that ran it.
    ///
    /// A caller timing the execution reads its own thread's CPU clock, which is the only clock
    /// there is that attributes work to the thread that did it, and which therefore cannot see the
    /// workers. This is what it missed.
    #[must_use]
    pub fn worker_cpu_ns(&self) -> u64 {
        self.executor.worker_cpu_ns()
    }

    /// The most instances any one pipeline of this query ran as.
    ///
    /// Not the setting and not an average. A query whose scan ran on nine threads and whose sort ran
    /// on one reports nine, because the question this answers is what the query was able to use.
    #[must_use]
    pub fn widest(&self) -> usize {
        self.executor.widest()
    }

    /// Say that these rows are going out of the engine, so every column is flat when it arrives.
    ///
    /// A query whose rows go into a table does not call this and gets the forms the operators
    /// produced, which is what storage wants and is why this is asked for rather than always done.
    /// A query whose rows go to a caller calls it before [`Query::run`], and then the flattening
    /// happens on the worker that produced the chunk. Doing it afterwards, on the one thread that
    /// drains the queue, is the same work in the one place in a parallel query where the rest of
    /// the pool has nothing to do but wait for it.
    pub fn for_a_caller(&self) {
        if let Some(reader) = &self.reader {
            reader.flattening();
        }
    }

    /// How long turning the answer into flat columns for a caller took, summed over threads.
    ///
    /// Zero unless [`Query::for_a_caller`] asked for it.
    #[must_use]
    pub fn flattened_ns(&self) -> u64 {
        self.reader.as_ref().map_or(0, RootReader::flattened_ns)
    }

    /// The next chunk of the answer, or `None` when there are no more.
    ///
    /// Only meaningful after [`Query::run`] has returned. The serial driver runs a pipeline to
    /// completion, so everything the query produced is queued by then, and taking a chunk here
    /// removes it from the queue rather than copying it out.
    ///
    /// # Errors
    ///
    /// [`ErrorCode::Internal`](brew_common::ErrorCode::Internal) if a thread panicked while holding
    /// the queue.
    pub fn next_chunk(&self) -> Result<Option<Chunk>> {
        let chunk = self
            .reader
            .as_ref()
            .ok_or_else(|| Error::internal("a query built into a sink has no result reader"))?
            .next_chunk()?;
        if let Some(chunk) = &chunk {
            chunk.validate_external()?;
        }
        Ok(chunk)
    }

    /// Lets [`Query::next_chunk`] give the chunks that the query made in order before it failed.
    ///
    /// # Errors
    ///
    /// The same as [`Query::next_chunk`].
    pub fn failed(&self) -> Result<()> {
        self.reader
            .as_ref()
            .ok_or_else(|| Error::internal("a query built into a sink has no result reader"))?
            .failed()
    }

    /// Consume a prepared query, driving its pipelines and draining its root exactly once.
    /// Streaming returns the output schema with no retained rows.
    ///
    /// # Errors
    /// Driver, delivery and memory errors are final. A best-effort prefix never masks a driver error.
    pub fn execute(
        self,
        execution: Execution<'_>,
        target: ResultTarget<'_>,
        metrics: &mut Document,
    ) -> Result<MaterializedResult> {
        let Execution { cancel, budget, .. } = execution;
        let flat = !matches!(target, ResultTarget::Table);
        if flat {
            // Decode on producing workers. The final check in append_flat also covers chunks
            // that bypassed the root's parallel decode.
            self.for_a_caller();
        }
        let mut result =
            MaterializedResult::new(self.schema.names(), self.schema.types(), budget.memory);
        let driving = Span::start();
        if let ResultTarget::Stream { sink, origins, bound } = target {
            sink.start(&result.names, &result.types, origins)?;
            self.stream(cancel, budget.pool, bound, &mut |chunk| {
                if chunk.is_empty() {
                    return Ok(());
                }
                // flatten: the receiver reads individual values on the caller's thread.
                sink.rows(chunk.into_flat()?)
            })?;
        } else {
            if let Err(error) = self.run(cancel, budget.pool) {
                if let ResultTarget::Caller { before_error: Some(keep) } = target
                    && self.failed().is_ok()
                {
                    // Include the schema even if the first row failed. Stop at the first gap.
                    let _ = self.drain_result(&mut result, true);
                    keep(result);
                }
                return Err(error);
            }
            self.drain_result(&mut result, flat)?;
        }
        let (wall, cpu) = driving.stop();
        metrics.timing.execute_ns = wall;
        metrics.timing.result_ns = self.flattened_ns();
        metrics.resource.cpu_ns =
            metrics.resource.build_cpu_ns.saturating_add(cpu).saturating_add(self.worker_cpu_ns());
        Ok(result)
    }

    fn drain_result(&self, result: &mut MaterializedResult, flat: bool) -> Result<()> {
        while let Some(chunk) = self.next_chunk()? {
            if !chunk.is_empty() {
                if flat {
                    result.append_flat(chunk)?;
                } else {
                    result.append(chunk)?;
                }
            }
        }
        Ok(())
    }

    /// Runs the query and collects everything it produced.
    ///
    /// The convenience the tests and the simple callers want. A caller that cares about holding one
    /// chunk at a time calls [`Query::run`] and [`Query::next_chunk`] itself.
    ///
    /// # Errors
    ///
    /// The same as [`Query::run`].
    pub fn collect(&self, cancel: &Cancel, pool: &Pool) -> Result<Vec<Chunk>> {
        self.run(cancel, pool)?;
        let mut chunks = Vec::new();
        while let Some(chunk) = self.next_chunk()? {
            chunks.push(chunk);
        }
        Ok(chunks)
    }

    /// Runs the query on a thread of its own and gives each chunk to `each` on this thread as it
    /// comes, in the order [`Query::next_chunk`] would give it.
    ///
    /// For a caller that sends the rows on while the query runs. About `bound` rows wait for `each`
    /// at a time: a worker that makes more waits in the root until `each` took the ready ones, so a
    /// slow caller holds the query in place and the result is never all in memory. An error from
    /// `each` stops the query. When the query fails, `each` gets the rows it made in order before
    /// the error, and then the error comes back.
    ///
    /// # Errors
    ///
    /// The error of `each`, or else the error of the run, as [`Query::run`].
    pub fn stream(
        &self,
        cancel: &Cancel,
        pool: &Pool,
        bound: usize,
        each: &mut dyn FnMut(Chunk) -> Result<()>,
    ) -> Result<()> {
        let reader = self
            .reader
            .as_ref()
            .ok_or_else(|| Error::internal("a query built into a sink has no result reader"))?;
        reader.streaming(bound.max(1));
        std::thread::scope(|scope| {
            let driver = std::thread::Builder::new()
                .name("brew-query".to_owned())
                .stack_size(QUERY_STACK)
                .spawn_scoped(scope, || {
                    let before = brew_common::metrics::thread_cpu_ns();
                    let ran = self.run(cancel, pool);
                    reader.end();
                    if let (Some(before), Some(after)) =
                        (before, brew_common::metrics::thread_cpu_ns())
                    {
                        self.executor.account_worker_cpu(after.saturating_sub(before));
                    }
                    ran
                });
            let driver = match driver {
                Ok(driver) => driver,
                Err(error) => {
                    reader.end();
                    return Err(Error::internal(format!(
                        "could not start a query thread: {error}"
                    )));
                }
            };
            let mut given = Ok(());
            let mut chunks = VecDeque::new();
            'reading: loop {
                match reader.wait_chunks(&mut chunks) {
                    Ok(true) => {}
                    Ok(false) => break,
                    Err(error) => {
                        given = Err(error);
                        break;
                    }
                }
                for chunk in chunks.drain(..) {
                    if let Err(error) = chunk.validate_external().and_then(|()| each(chunk)) {
                        given = Err(error);
                        break 'reading;
                    }
                }
            }
            if given.is_err() {
                reader.close();
            }
            let ran = driver
                .join()
                .unwrap_or_else(|_| Err(Error::internal("the thread of a query panicked")));
            given?;
            match ran {
                Ok(()) => {
                    while let Some(chunk) = self.next_chunk()? {
                        each(chunk)?;
                    }
                    Ok(())
                }
                Err(error) => {
                    if reader.failed().is_ok() {
                        while let Ok(Some(chunk)) = self.next_chunk() {
                            if each(chunk).is_err() {
                                break;
                            }
                        }
                    }
                    Err(error)
                }
            }
        })
    }
}

/// The stack of the thread that runs a streamed query, the same as a session thread, because an
/// expression evaluates on it the way it would on the session thread.
const QUERY_STACK: usize = 8 << 20;
