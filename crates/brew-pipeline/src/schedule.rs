use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};

use brew_common::{
    BrewError, BrewResult, ConfigExtension, ConfigMutability, QueryConfig, QueryId,
    config_namespace,
};
use brew_runtime::{TaskPriority, WorkerPool};

use crate::executor::PipelineExecutor;
use crate::{
    Execution, FinalizeResult, GlobalState, Operator, Sink, Source, TaskContext, WaitToken,
};

config_namespace! {
    /// Per-execution work budget. A running schedule retains its initial value
    /// across suspensions, yields and worker migration.
    pub struct PipelineConfig,
    prefix = "pipeline",
    validate = PipelineConfig::validate_inner
    {
        /// Yield when either source pulls or drains reach this count in a slice.
        pub chunks_per_slice: usize,
            default = 8,
            mutability = ConfigMutability::DynamicSystem,
            description = "Maximum source pulls or drains per pipeline task slice";
    }
}

impl PipelineConfig {
    fn validate_inner(&self) -> BrewResult<()> {
        if self.chunks_per_slice == 0 {
            return Err(BrewError::invalid_input(
                "pipeline.chunks_per_slice must be positive",
            ));
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct Pipeline {
    pub(crate) source: Arc<dyn Source>,
    pub(crate) operators: Vec<Arc<dyn Operator>>,
    max_active_tasks: u32,
}

impl Pipeline {
    pub fn new(
        source: Arc<dyn Source>,
        operators: Vec<Arc<dyn Operator>>,
        max_active_tasks: u32,
    ) -> BrewResult<Self> {
        if max_active_tasks == 0 {
            return Err(BrewError::invalid_input(
                "pipeline parallelism must be positive",
            ));
        }
        Ok(Self {
            source,
            operators,
            max_active_tasks,
        })
    }
}

impl fmt::Debug for Pipeline {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pipeline")
            .field("source", &self.source.name())
            .field(
                "operators",
                &self
                    .operators
                    .iter()
                    .map(|op| op.name())
                    .collect::<Vec<_>>(),
            )
            .field("max_active_tasks", &self.max_active_tasks)
            .finish()
    }
}

/// All branches combine into one sink and share one finalize event.
pub struct MetaPipeline {
    pipelines: Vec<Pipeline>,
    sink: Arc<dyn Sink>,
    dependencies: Vec<StageId>,
}

impl fmt::Debug for MetaPipeline {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MetaPipeline")
            .field("pipelines", &self.pipelines)
            .field("sink", &self.sink.name())
            .field("dependencies", &self.dependencies)
            .finish()
    }
}

/// Index within a single builder, assigned in topological order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct StageId(usize);

#[derive(Default, Debug)]
pub struct PipelineBuilder {
    stages: Vec<Arc<MetaPipeline>>,
}

impl PipelineBuilder {
    /// Dependencies must already be declared, ruling out cycles by construction.
    pub fn add_stage(
        &mut self,
        pipelines: Vec<Pipeline>,
        sink: Arc<dyn Sink>,
        mut dependencies: Vec<StageId>,
    ) -> BrewResult<StageId> {
        let id = StageId(self.stages.len());
        dependencies.sort_unstable();
        if pipelines.is_empty()
            || pipelines.len() > u32::MAX as usize
            || dependencies.len() > u32::MAX as usize
            || dependencies.iter().any(|dep| *dep >= id)
            || dependencies.windows(2).any(|pair| pair[0] == pair[1])
        {
            return Err(BrewError::invalid_input(
                "invalid pipeline count or stage dependencies",
            ));
        }
        self.stages.push(Arc::new(MetaPipeline {
            pipelines,
            sink,
            dependencies,
        }));
        Ok(id)
    }

    pub fn build(self) -> BrewResult<PipelineSchedule> {
        if self.stages.is_empty() {
            return Err(BrewError::invalid_input("empty pipeline schedule"));
        }
        Ok(PipelineSchedule(self.stages))
    }
}

#[derive(Debug)]
pub struct PipelineSchedule(Vec<Arc<MetaPipeline>>);

impl PipelineSchedule {
    /// Execute with the default work budget when there is no query configuration.
    pub fn execute(&self, pool: &WorkerPool, query: QueryId, priority: TaskPriority) -> Execution {
        self.start(
            pool,
            query,
            priority,
            PipelineConfig::default().chunks_per_slice,
        )
    }

    /// Read the typed query snapshot once, before scheduling any work.
    /// Register PipelineConfig with ConfigOptions before materializing the query.
    pub fn execute_with_config(
        &self,
        pool: &WorkerPool,
        query: QueryId,
        priority: TaskPriority,
        config: &QueryConfig,
    ) -> BrewResult<Execution> {
        let pipeline = config.extension::<PipelineConfig>().ok_or_else(|| {
            BrewError::invalid_input("pipeline.chunks_per_slice is not registered")
        })?;
        pipeline.validate()?;
        Ok(self.start(pool, query, priority, pipeline.chunks_per_slice))
    }

    /// Each execution gets fresh event counters and operator state. Only
    /// downstream edges own events, so finished stages can be reclaimed early.
    fn start(
        &self,
        pool: &WorkerPool,
        query: QueryId,
        priority: TaskPriority,
        chunks_per_slice: usize,
    ) -> Execution {
        let mut downstream = vec![Vec::new(); self.0.len()];
        let mut roots = Vec::new();
        for (idx, stage) in self.0.iter().enumerate().rev() {
            let event = Arc::new(Event {
                stage: stage.clone(),
                downstream: std::mem::take(&mut downstream[idx]),
                pending_dependencies: AtomicU32::new(stage.dependencies.len() as u32),
                pending_pipelines: AtomicU32::new(stage.pipelines.len() as u32),
            });
            if stage.dependencies.is_empty() {
                roots.push(Work::Start(event));
            } else {
                for dep in &stage.dependencies {
                    downstream[dep.0].push(event.clone());
                }
            }
        }
        Execution::start(pool, query, priority, chunks_per_slice, roots)
    }
}

/// Per-execution countdowns. The last dependency starts this stage and
/// the last completed branch schedules its sink's finalization.
pub(crate) struct Event {
    stage: Arc<MetaPipeline>,
    pending_dependencies: AtomicU32,
    pending_pipelines: AtomicU32,
    downstream: Vec<Arc<Event>>,
}

/// Shared by all executors of one pipeline. Only the sink state is also
/// shared with the other branches in the stage.
pub(crate) struct Branch {
    pub(crate) pipeline: Pipeline,
    pub(crate) source: GlobalState,
    pub(crate) operators: Vec<GlobalState>,
    pub(crate) sink: GlobalState,
    pending_tasks: AtomicU32,
    event: Arc<Event>,
}

impl Branch {
    pub(crate) fn sink(&self) -> &dyn Sink {
        self.event.stage.sink.as_ref()
    }

    pub(crate) fn combined(&self) -> Step {
        if self.pending_tasks.fetch_sub(1, Ordering::AcqRel) == 1
            && self.event.pending_pipelines.fetch_sub(1, Ordering::AcqRel) == 1
        {
            Step::Complete(vec![Work::Finalize(self.event.clone(), self.sink.clone())])
        } else {
            Step::Complete(Vec::new())
        }
    }
}

pub(crate) enum Work {
    Start(Arc<Event>),
    Execute(PipelineExecutor),
    Finalize(Arc<Event>, GlobalState),
}

pub(crate) enum Step {
    Yield,
    Blocked(WaitToken),
    Complete(Vec<Work>),
}

impl Work {
    pub(crate) fn run(&mut self, ctx: &TaskContext) -> BrewResult<Step> {
        match self {
            Self::Start(event) => {
                let sink = event.stage.sink.init_global(ctx)?;
                let mut tasks = Vec::new();
                for pipeline in &event.stage.pipelines {
                    ctx.check_cancelled()?;
                    let count = pipeline.max_active_tasks.min(ctx.worker_count());
                    let branch = Arc::new(Branch {
                        pipeline: pipeline.clone(),
                        source: pipeline.source.init_global(ctx)?,
                        operators: pipeline
                            .operators
                            .iter()
                            .map(|op| op.init_global(ctx))
                            .collect::<BrewResult<_>>()?,
                        sink: sink.clone(),
                        pending_tasks: AtomicU32::new(count),
                        event: event.clone(),
                    });
                    for _ in 0..count {
                        tasks.push(Self::Execute(PipelineExecutor::new(branch.clone())));
                    }
                }
                Ok(Step::Complete(tasks))
            }
            Self::Execute(executor) => executor.run(ctx),
            Self::Finalize(event, sink) => match event.stage.sink.finalize(ctx, sink.clone())? {
                FinalizeResult::Blocked(token) => Ok(Step::Blocked(token)),
                FinalizeResult::Finished => {
                    let mut ready = Vec::new();
                    for next in &event.downstream {
                        if next.pending_dependencies.fetch_sub(1, Ordering::AcqRel) == 1 {
                            ready.push(Self::Start(next.clone()));
                        }
                    }
                    Ok(Step::Complete(ready))
                }
            },
        }
    }
}
