//! Pure morsel-driven pipeline execution runtime and strongly typed state contracts.
//!
//! `brew-pipeline` is intentionally decoupled from SQL, catalogs, logical plans, physical plans,
//! vectorized operator implementations, and JIT compilation. Both `brew-exec-vectorized` and
//! `brew-exec-compiled` lower a `brew_physical_plan::PhysicalPlan` into a [`MetaPipeline`] driven
//! by [`PipelineExecutor`], enabling shared scheduling, cancellation, memory accounting, metrics,
//! and per-pipeline hybrid execution.

#![forbid(unsafe_code)]

use std::fmt::Debug;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use brew_common::{Cancel, Error, Field, LogicalType, Memory, Result};
use brew_expr::datasource::{DataSource, LocalScanCursor, MorselPlan, ScanHints, SourceStatus};
use brew_vector::Chunk;

/// Execution resources and cooperative cancellation context passed into pipeline execution.
#[derive(Debug, Clone)]
pub struct ExecutionContext {
    /// Cooperative cancellation flag checked at morsel boundaries.
    pub cancel: Cancel,
    /// Shared memory tracker for enforcing query memory limits and spill thresholds.
    pub memory: Arc<Memory>,
    /// Maximum worker concurrency available for this query.
    pub max_threads: usize,
}

impl ExecutionContext {
    /// Creates an execution context with explicit cancellation, memory tracker, and thread cap.
    #[must_use]
    pub fn new(cancel: Cancel, memory: Arc<Memory>, max_threads: usize) -> Self {
        Self { cancel, memory, max_threads: max_threads.max(1) }
    }
}

/// Progress outcome of one streaming operator chunk step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OperatorStatus {
    /// Input chunk was fully consumed; caller may supply the next input chunk.
    NeedMoreInput,
    /// More output remains for the current input chunk; call again with the same input.
    HaveMoreOutput,
    /// Operator has terminated early (for example `LIMIT 0` or satisfied `LIMIT`).
    Finished,
    /// Operator is waiting on an asynchronous resource before resuming.
    Blocked,
}

/// Progress outcome of sinking one chunk into a pipeline breaker or result collector.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SinkStatus {
    /// Ready to accept the next chunk.
    NeedMoreInput,
    /// Sink has gathered enough rows and requests early termination of this pipeline.
    Finished,
    /// Sink is waiting on spill I/O or downstream backpressure.
    Blocked,
}

/// Shared execution state for an [`ExecutableSource`] across all worker threads of a pipeline.
pub trait GlobalSourceState: Debug + Send + Sync {
    /// Explicit one-time preparation (for example zone-map pruning and morsel partitioning).
    ///
    /// # Errors
    /// Returns an error if source preparation fails.
    fn prepare(&self, hints: &ScanHints) -> Result<MorselPlan>;

    /// Side-effect-free thread cap observed after [`GlobalSourceState::prepare`].
    fn max_threads(&self) -> usize;
}

/// Worker-local mutable cursor state for an [`ExecutableSource`].
pub trait LocalSourceState: Debug + Send {
    /// Pulls the next chunk of rows into `out`.
    ///
    /// # Errors
    /// Returns an error if reading or decoding fails.
    fn get_data(
        &mut self,
        ctx: &ExecutionContext,
        global: &dyn GlobalSourceState,
        out: &mut Chunk,
    ) -> Result<SourceStatus>;
}

/// Executable pipeline source (base scans, table functions, or finalized breaker buffers).
pub trait ExecutableSource: Debug + Send + Sync {
    /// Diagnostic name of this source stage.
    fn name(&self) -> &'static str;

    /// Output columns emitted by this source.
    fn output_schema(&self) -> &[Field];

    /// Allocates shared global source state for one query execution.
    ///
    /// # Errors
    /// Returns an error if source initialization fails.
    fn init_global(&self, ctx: &ExecutionContext) -> Result<Arc<dyn GlobalSourceState>>;

    /// Allocates worker-local source state for one thread.
    ///
    /// # Errors
    /// Returns an error if local cursor initialization fails.
    fn init_local(
        &self,
        ctx: &ExecutionContext,
        global: &dyn GlobalSourceState,
    ) -> Result<Box<dyn LocalSourceState>>;
}

/// Shared execution state for an [`ExecutableOperator`].
pub trait GlobalOperatorState: Debug + Send + Sync {
    /// Whether this operator may run in parallel across multiple pipeline workers.
    fn parallel(&self) -> bool {
        true
    }

    /// Relative per-row cost weight contributed to source morsel sizing.
    fn row_weight(&self) -> usize {
        1
    }
}

/// Worker-local mutable execution state for an [`ExecutableOperator`].
pub trait LocalOperatorState: Debug + Send {
    /// Processes `input` and writes zero or more rows into `output`.
    ///
    /// # Errors
    /// Returns an error if expression evaluation or row processing fails.
    fn execute(
        &mut self,
        ctx: &ExecutionContext,
        global: &dyn GlobalOperatorState,
        input: &Chunk,
        output: &mut Chunk,
    ) -> Result<OperatorStatus>;
}

/// Executable streaming stage (vectorized operator or JIT-compiled fused stage).
pub trait ExecutableOperator: Debug + Send + Sync {
    /// Diagnostic name of this operator stage.
    fn name(&self) -> &'static str;

    /// Output columns emitted by this streaming operator.
    fn output_schema(&self) -> &[Field];

    /// Allocates shared global operator state for one execution.
    ///
    /// # Errors
    /// Returns an error if global operator initialization fails.
    fn init_global(&self, ctx: &ExecutionContext) -> Result<Arc<dyn GlobalOperatorState>>;

    /// Allocates worker-local operator state for one thread.
    ///
    /// # Errors
    /// Returns an error if local state initialization fails.
    fn init_local(
        &self,
        ctx: &ExecutionContext,
        global: &dyn GlobalOperatorState,
    ) -> Result<Box<dyn LocalOperatorState>>;
}

/// Shared execution state for an [`ExecutableSink`] across all workers of a pipeline.
pub trait GlobalSinkState: Debug + Send + Sync {
    /// Whether workers may push chunks into thread-local sink states concurrently.
    fn parallel(&self) -> bool {
        true
    }

    /// Relative per-row cost weight contributed to source morsel sizing.
    fn row_weight(&self) -> usize {
        1
    }

    /// Desired morsel row size for upstream sources, or 0 for default sizing.
    fn target_morsel_rows(&self) -> usize {
        0
    }

    /// Maximum worker concurrency useful during [`GlobalSinkState::finalize`].
    fn finalize_width(&self, max_threads: usize) -> usize {
        max_threads.max(1)
    }

    /// Completes global aggregation, sorting, or hash-table build after all local states combine.
    ///
    /// # Errors
    /// Returns an error if finalization or spill merge fails.
    fn finalize(&self, ctx: &ExecutionContext) -> Result<()>;
}

/// Worker-local mutable state for an [`ExecutableSink`].
pub trait LocalSinkState: Debug + Send {
    /// Consumes one chunk into this worker's local sink state.
    ///
    /// # Errors
    /// Returns an error if hashing, accumulation, or spilling fails.
    fn sink(
        &mut self,
        ctx: &ExecutionContext,
        global: &dyn GlobalSinkState,
        input: &Chunk,
    ) -> Result<SinkStatus>;

    /// Merges this worker's local sink state into `global` when the worker finishes its morsels.
    ///
    /// # Errors
    /// Returns an error if combining local state into global state fails.
    fn combine(
        self: Box<Self>,
        ctx: &ExecutionContext,
        global: &dyn GlobalSinkState,
    ) -> Result<()>;
}

/// Executable pipeline breaker or result collector (vectorized sink or compiled fused sink).
pub trait ExecutableSink: Debug + Send + Sync {
    /// Diagnostic name of this sink stage.
    fn name(&self) -> &'static str;

    /// Allocates shared global sink state for one execution.
    ///
    /// # Errors
    /// Returns an error if global sink initialization fails.
    fn init_global(&self, ctx: &ExecutionContext) -> Result<Arc<dyn GlobalSinkState>>;

    /// Allocates worker-local sink state for one thread.
    ///
    /// # Errors
    /// Returns an error if local sink initialization fails.
    fn init_local(
        &self,
        ctx: &ExecutionContext,
        global: &dyn GlobalSinkState,
    ) -> Result<Box<dyn LocalSinkState>>;
}

/// Identifier of one [`Pipeline`] inside a [`MetaPipeline`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PipelineKey(pub usize);

/// One linear executable pipeline: `source -> operators[0..] -> sink`.
#[derive(Debug, Clone)]
pub struct Pipeline {
    /// Pipeline identifier within its owning [`MetaPipeline`].
    pub id: PipelineKey,
    /// Pipeline source stage.
    pub source: Arc<dyn ExecutableSource>,
    /// Streaming operator stages in bottom-up execution order (closest to source first).
    pub operators: Vec<Arc<dyn ExecutableOperator>>,
    /// Pipeline sink stage.
    pub sink: Arc<dyn ExecutableSink>,
    /// Upstream pipelines that must complete and finalize before this pipeline starts.
    pub dependencies: Vec<PipelineKey>,
}

/// Builder assembling one linear [`Pipeline`].
#[derive(Debug)]
pub struct PipelineBuilder {
    source: Option<Arc<dyn ExecutableSource>>,
    operators: Vec<Arc<dyn ExecutableOperator>>,
    sink: Arc<dyn ExecutableSink>,
    dependencies: Vec<PipelineKey>,
}

impl PipelineBuilder {
    /// Starts building a pipeline ending at `sink`.
    #[must_use]
    pub fn new(sink: Arc<dyn ExecutableSink>) -> Self {
        Self { source: None, operators: Vec::new(), sink, dependencies: Vec::new() }
    }

    /// Sets the pipeline's source stage.
    pub fn set_source(&mut self, source: Arc<dyn ExecutableSource>) {
        self.source = Some(source);
    }

    /// Appends a streaming operator stage in source-to-sink order.
    pub fn push_operator(&mut self, operator: Arc<dyn ExecutableOperator>) {
        self.operators.push(operator);
    }

    /// Records a dependency on an upstream pipeline that must finalize first.
    pub fn add_dependency(&mut self, dep: PipelineKey) {
        self.dependencies.push(dep);
    }

    /// Completes construction of the pipeline.
    ///
    /// # Errors
    /// Returns an internal error if no [`ExecutableSource`] was set.
    pub fn build(self, id: PipelineKey) -> Result<Pipeline> {
        let source = self
            .source
            .ok_or_else(|| Error::internal("pipeline built without an ExecutableSource"))?;
        Ok(Pipeline {
            id,
            source,
            operators: self.operators,
            sink: self.sink,
            dependencies: self.dependencies,
        })
    }
}

/// Dependency-ordered DAG of executable [`Pipeline`]s produced by a backend lowerer.
#[derive(Debug, Default, Clone)]
pub struct MetaPipeline {
    pipelines: Vec<Pipeline>,
}

impl MetaPipeline {
    /// Creates an empty meta-pipeline DAG.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Appends a finalized [`Pipeline`] and returns its assigned [`PipelineKey`].
    ///
    /// # Errors
    /// Returns an error if the builder lacks a source or references an invalid dependency.
    pub fn add_pipeline(&mut self, builder: PipelineBuilder) -> Result<PipelineKey> {
        let id = PipelineKey(self.pipelines.len());
        let pipeline = builder.build(id)?;
        for &dep in &pipeline.dependencies {
            if dep.0 >= id.0 {
                return Err(Error::internal("pipeline dependency points forward or to itself"));
            }
        }
        self.pipelines.push(pipeline);
        Ok(id)
    }

    /// Returns pipelines in valid topological execution order.
    #[must_use]
    pub fn pipelines(&self) -> &[Pipeline] {
        &self.pipelines
    }
}

/// Shared pipeline execution driver consuming any [`MetaPipeline`] regardless of backend.
#[derive(Debug, Default, Clone, Copy)]
pub struct PipelineExecutor;

impl PipelineExecutor {
    /// Executes every pipeline in topological order using strongly typed state contracts.
    ///
    /// # Errors
    /// Returns an error if any source, operator, sink, combine, or finalize step fails.
    pub fn execute(meta: &MetaPipeline, ctx: &ExecutionContext) -> Result<()> {
        for pipeline in meta.pipelines() {
            Self::execute_pipeline(pipeline, ctx)?;
        }
        Ok(())
    }

    fn execute_pipeline(pipeline: &Pipeline, ctx: &ExecutionContext) -> Result<()> {
        let global_source = pipeline.source.init_global(ctx)?;
        let mut global_ops = Vec::with_capacity(pipeline.operators.len());
        let mut weight = 1usize;
        for op in &pipeline.operators {
            let state = op.init_global(ctx)?;
            weight = weight.saturating_add(state.row_weight());
            global_ops.push(state);
        }
        let global_sink = pipeline.sink.init_global(ctx)?;
        weight = weight.saturating_add(global_sink.row_weight());

        let hints = ScanHints {
            max_threads: ctx.max_threads,
            target_morsel_rows: global_sink.target_morsel_rows(),
            pipeline_weight: weight,
        };
        let _plan = global_source.prepare(&hints)?;

        let mut local_source = pipeline.source.init_local(ctx, global_source.as_ref())?;
        let mut local_ops = Vec::with_capacity(pipeline.operators.len());
        for (op, global) in pipeline.operators.iter().zip(global_ops.iter()) {
            local_ops.push(op.init_local(ctx, global.as_ref())?);
        }
        let mut local_sink = pipeline.sink.init_local(ctx, global_sink.as_ref())?;

        let source_types: Vec<LogicalType> =
            pipeline.source.output_schema().iter().map(|field| field.ty.clone()).collect();
        let op_types: Vec<Vec<LogicalType>> = pipeline
            .operators
            .iter()
            .map(|op| op.output_schema().iter().map(|field| field.ty.clone()).collect())
            .collect();

        'pull: loop {
            ctx.cancel.check()?;
            let mut chunk = Chunk::empty(&source_types);
            match local_source.get_data(ctx, global_source.as_ref(), &mut chunk)? {
                SourceStatus::Finished => break,
                SourceStatus::Blocked => continue,
                SourceStatus::HaveMore => {}
            }
            if chunk.len() == 0 {
                continue;
            }
            if !Self::push_through_operators(
                ctx,
                &global_ops,
                &op_types,
                &mut local_ops,
                0,
                &chunk,
                global_sink.as_ref(),
                local_sink.as_mut(),
            )? {
                break 'pull;
            }
        }

        local_sink.combine(ctx, global_sink.as_ref())?;
        global_sink.finalize(ctx)?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn push_through_operators(
        ctx: &ExecutionContext,
        global_ops: &[Arc<dyn GlobalOperatorState>],
        op_types: &[Vec<LogicalType>],
        local_ops: &mut [Box<dyn LocalOperatorState>],
        index: usize,
        input: &Chunk,
        global_sink: &dyn GlobalSinkState,
        local_sink: &mut dyn LocalSinkState,
    ) -> Result<bool> {
        if index == global_ops.len() {
            return Ok(!matches!(
                local_sink.sink(ctx, global_sink, input)?,
                SinkStatus::Finished
            ));
        }
        loop {
            let mut output = Chunk::empty(&op_types[index]);
            let status =
                local_ops[index].execute(ctx, global_ops[index].as_ref(), input, &mut output)?;
            if output.len() > 0 {
                let keep_going = Self::push_through_operators(
                    ctx,
                    global_ops,
                    op_types,
                    local_ops,
                    index + 1,
                    &output,
                    global_sink,
                    local_sink,
                )?;
                if !keep_going {
                    return Ok(false);
                }
            }
            match status {
                OperatorStatus::NeedMoreInput => return Ok(true),
                OperatorStatus::HaveMoreOutput => continue,
                OperatorStatus::Finished => return Ok(false),
                OperatorStatus::Blocked => continue,
            }
        }
    }
}

/// Zero-overhead adapter bridging any [`DataSource`] into an [`ExecutableSource`].
#[derive(Debug)]
pub struct DataSourceAdapter {
    source: Arc<dyn DataSource>,
}

impl DataSourceAdapter {
    /// Wraps a [`DataSource`] as an [`ExecutableSource`].
    #[must_use]
    pub fn new(source: Arc<dyn DataSource>) -> Self {
        Self { source }
    }

    /// Returns the underlying [`DataSource`].
    #[must_use]
    pub fn source(&self) -> &Arc<dyn DataSource> {
        &self.source
    }
}

#[derive(Debug)]
struct DataSourceGlobalState {
    source: Arc<dyn DataSource>,
    max_threads: AtomicUsize,
}

impl GlobalSourceState for DataSourceGlobalState {
    fn prepare(&self, hints: &ScanHints) -> Result<MorselPlan> {
        let plan = self.source.prepare(hints)?;
        self.max_threads.store(plan.max_threads.max(1), Ordering::Relaxed);
        Ok(plan)
    }

    fn max_threads(&self) -> usize {
        self.max_threads.load(Ordering::Relaxed)
    }
}

#[derive(Debug)]
struct DataSourceLocalState {
    cursor: Box<dyn LocalScanCursor>,
}

impl LocalSourceState for DataSourceLocalState {
    fn get_data(
        &mut self,
        _ctx: &ExecutionContext,
        _global: &dyn GlobalSourceState,
        out: &mut Chunk,
    ) -> Result<SourceStatus> {
        self.cursor.next_chunk(out)
    }
}

impl ExecutableSource for DataSourceAdapter {
    fn name(&self) -> &'static str {
        self.source.name()
    }

    fn output_schema(&self) -> &[Field] {
        self.source.schema()
    }

    fn init_global(&self, _ctx: &ExecutionContext) -> Result<Arc<dyn GlobalSourceState>> {
        Ok(Arc::new(DataSourceGlobalState {
            source: self.source.clone(),
            max_threads: AtomicUsize::new(1),
        }))
    }

    fn init_local(
        &self,
        _ctx: &ExecutionContext,
        _global: &dyn GlobalSourceState,
    ) -> Result<Box<dyn LocalSourceState>> {
        Ok(Box::new(DataSourceLocalState { cursor: self.source.init_local()? }))
    }
}
