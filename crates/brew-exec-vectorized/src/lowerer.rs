//! Vectorized execution backend lowering [`PhysicalPlan`] into [`MetaPipeline`].
//!
//! `brew-exec-vectorized` sits beside `brew-exec-compiled` as an equal sibling backend above
//! `brew-physical-planner` and `brew-pipeline`. Concrete vectorized operators (scan, filter, project,
//! hash aggregate, hash join, sort, top-N, window) register via [`VectorizedOperatorLowerer`]
//! rather than a monolithic match tree, and migrate here from legacy `brew-exec` in Phase 3.


use std::fmt::Debug;
use std::sync::Arc;

use brew_common::{Error, Result};
use brew_physical_planner::{PhysicalOperator, PhysicalPlan, TableScan};
use brew_pipeline::{
    DataSourceAdapter, ExecutableOperator, ExecutableSink, ExecutableSource, MetaPipeline,
    PipelineBuilder, PipelineKey,
};

/// Result of lowering one [`PhysicalOperator`] into executable `brew-pipeline` stages.
#[derive(Debug)]
pub enum LoweredStage {
    /// Leaf or finalized-breaker source stage.
    Source(Arc<dyn ExecutableSource>),
    /// Streaming operator stage applied over the lowered child pipeline.
    Streaming(Arc<dyn ExecutableOperator>),
    /// Pipeline breaker: upstream child drains into `sink`, downstream reads from `source`.
    Breaker {
        /// Sink terminating the upstream child pipeline.
        sink: Arc<dyn ExecutableSink>,
        /// Source reading the finalized breaker state in the downstream pipeline.
        source: Arc<dyn ExecutableSource>,
    },
}

/// Extensible rule lowering a concrete [`PhysicalOperator`] into vectorized [`LoweredStage`]s.
pub trait VectorizedOperatorLowerer: Debug + Send + Sync {
    /// Canonical lowercase rule name.
    fn name(&self) -> &'static str;

    /// Attempts to lower `operator`, returning `Ok(None)` if this rule does not handle it.
    ///
    /// # Errors
    /// Returns an error if the operator matches but cannot be lowered.
    fn try_lower(&self, operator: &dyn PhysicalOperator) -> Result<Option<LoweredStage>>;
}

/// Built-in lowerer translating [`TableScan`] backed by a [`brew_storage::datasource::DataSource`] directly into [`DataSourceAdapter`].
#[derive(Debug, Default, Clone, Copy)]
pub struct ScanLowerer;

impl VectorizedOperatorLowerer for ScanLowerer {
    fn name(&self) -> &'static str {
        "scan"
    }

    fn try_lower(&self, operator: &dyn PhysicalOperator) -> Result<Option<LoweredStage>> {
        let Some(scan) = operator.downcast_ref::<TableScan>() else {
            return Ok(None);
        };
        let Some(source) = scan.data_source() else {
            return Ok(None);
        };
        Ok(Some(LoweredStage::Source(Arc::new(DataSourceAdapter::new(Arc::clone(source))))))
    }
}

/// Vectorized backend converting a [`PhysicalPlan`] into an executable [`MetaPipeline`].
#[derive(Debug, Clone)]
pub struct VectorizedLowerer {
    rules: Vec<Arc<dyn VectorizedOperatorLowerer>>,
}

impl Default for VectorizedLowerer {
    fn default() -> Self {
        Self::with_builtins()
    }
}

impl VectorizedLowerer {
    /// Creates a vectorized lowerer with built-in operator lowering rules installed.
    #[must_use]
    pub fn with_builtins() -> Self {
        Self { rules: vec![Arc::new(ScanLowerer)] }
    }

    /// Registers an additional operator lowerer (later registrations take precedence).
    pub fn register(&mut self, rule: Arc<dyn VectorizedOperatorLowerer>) {
        self.rules.push(rule);
    }

    /// Lowers `plan` into a [`MetaPipeline`] ending at `root_sink`.
    ///
    /// # Errors
    /// Returns an error if any physical operator lacks a registered lowerer or has invalid arity.
    pub fn lower(
        &self,
        plan: &PhysicalPlan,
        root_sink: Arc<dyn ExecutableSink>,
    ) -> Result<MetaPipeline> {
        let mut meta = MetaPipeline::new();
        let root_idx = plan.operators().len().checked_sub(1).ok_or_else(|| {
            Error::internal("cannot lower an empty PhysicalPlan")
        })?;
        let _ = self.lower_subtree(plan, root_idx, root_sink, &mut meta)?;
        Ok(meta)
    }

    fn lower_subtree(
        &self,
        plan: &PhysicalPlan,
        root_idx: usize,
        sink: Arc<dyn ExecutableSink>,
        meta: &mut MetaPipeline,
    ) -> Result<PipelineKey> {
        let mut builder = PipelineBuilder::new(sink);
        let mut operators_top_down = Vec::new();
        self.walk_linear(plan, root_idx, &mut builder, &mut operators_top_down, meta)?;
        for op in operators_top_down.into_iter().rev() {
            builder.push_operator(op);
        }
        meta.add_pipeline(builder)
    }

    fn walk_linear(
        &self,
        plan: &PhysicalPlan,
        node_idx: usize,
        builder: &mut PipelineBuilder,
        operators_top_down: &mut Vec<Arc<dyn ExecutableOperator>>,
        meta: &mut MetaPipeline,
    ) -> Result<()> {
        let node = plan.operators()[node_idx].node.as_ref();
        let stage = self.match_rule(node)?;
        match stage {
            LoweredStage::Source(source) => {
                builder.set_source(source);
                Ok(())
            }
            LoweredStage::Streaming(op) => {
                let &child_idx = node.inputs().first().ok_or_else(|| {
                    Error::internal(format!(
                        "streaming physical operator `{}` has no child",
                        node.name()
                    ))
                })?;
                operators_top_down.push(op);
                self.walk_linear(plan, child_idx, builder, operators_top_down, meta)
            }
            LoweredStage::Breaker { sink, source } => {
                let &child_idx = node.inputs().first().ok_or_else(|| {
                    Error::internal(format!(
                        "pipeline breaker `{}` has no child",
                        node.name()
                    ))
                })?;
                let child_id = self.lower_subtree(plan, child_idx, sink, meta)?;
                builder.add_dependency(child_id);
                builder.set_source(source);
                Ok(())
            }
        }
    }

    fn match_rule(&self, node: &dyn PhysicalOperator) -> Result<LoweredStage> {
        for rule in self.rules.iter().rev() {
            if let Some(stage) = rule.try_lower(node)? {
                return Ok(stage);
            }
        }
        Err(Error::not_implemented(format!(
            "no VectorizedOperatorLowerer registered for physical operator `{}`",
            node.name()
        )))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use brew_common::{Cancel, Field, LogicalType, Memory, Value};
    use brew_storage::datasource::{DataSource, LocalScanCursor, MorselPlan, ScanHints, SourceStatus};
    use brew_expr::ExprArena;
    use brew_physical_planner::{Operator, PhysicalPlan, TableScan};
    use brew_pipeline::meta::GlobalSinkState;
    use brew_pipeline::{ExecutionContext, LocalSinkState, PipelineExecutor, SinkStatus};
    use brew_vector::{Chunk, Vector};

    use super::*;

    #[derive(Debug)]
    struct StaticSource {
        schema: Vec<Field>,
        chunks: Vec<Chunk>,
    }

    #[derive(Debug)]
    struct StaticCursor {
        chunks: Vec<Chunk>,
        pos: usize,
    }

    impl LocalScanCursor for StaticCursor {
        fn next_chunk(&mut self, out: &mut Chunk) -> Result<SourceStatus> {
            if self.pos >= self.chunks.len() {
                return Ok(SourceStatus::Finished);
            }
            *out = self.chunks[self.pos].clone();
            self.pos += 1;
            Ok(SourceStatus::HaveMore)
        }
    }

    impl DataSource for StaticSource {
        fn name(&self) -> &'static str {
            "static"
        }

        fn schema(&self) -> &[Field] {
            &self.schema
        }

        fn prepare(&self, hints: &ScanHints) -> Result<MorselPlan> {
            Ok(MorselPlan {
                morsel_count: Some(self.chunks.len()),
                estimated_rows: None,
                max_threads: hints.max_threads.min(1),
            })
        }

        fn init_local(&self) -> Result<Box<dyn LocalScanCursor>> {
            Ok(Box::new(StaticCursor { chunks: self.chunks.clone(), pos: 0 }))
        }
    }

    #[derive(Debug)]
    struct CollectSink {
        out: Arc<Mutex<Vec<Chunk>>>,
    }

    #[derive(Debug)]
    struct CollectGlobal;

    impl GlobalSinkState for CollectGlobal {
        fn finalize(&self, _ctx: &ExecutionContext) -> Result<()> {
            Ok(())
        }
    }

    #[derive(Debug)]
    struct CollectLocal {
        target: Arc<Mutex<Vec<Chunk>>>,
        chunks: Vec<Chunk>,
    }

    impl LocalSinkState for CollectLocal {
        fn sink(
            &mut self,
            _ctx: &ExecutionContext,
            _global: &dyn GlobalSinkState,
            input: &Chunk,
        ) -> Result<SinkStatus> {
            self.chunks.push(input.clone());
            Ok(SinkStatus::NeedMoreInput)
        }

        fn combine(
            self: Box<Self>,
            _ctx: &ExecutionContext,
            _global: &dyn GlobalSinkState,
        ) -> Result<()> {
            self.target.lock().expect("lock").extend(self.chunks);
            Ok(())
        }
    }

    impl ExecutableSink for CollectSink {
        fn name(&self) -> &'static str {
            "CollectSink"
        }

        fn init_global(&self, _ctx: &ExecutionContext) -> Result<Arc<dyn GlobalSinkState>> {
            Ok(Arc::new(CollectGlobal))
        }

        fn init_local(
            &self,
            _ctx: &ExecutionContext,
            _global: &dyn GlobalSinkState,
        ) -> Result<Box<dyn LocalSinkState>> {
            Ok(Box::new(CollectLocal { target: self.out.clone(), chunks: Vec::new() }))
        }
    }

    #[test]
    fn lowers_physical_plan_and_executes_via_brew_pipeline() {
        let schema = vec![Field::new("id", LogicalType::BigInt)];
        let vec = Vector::from_values(
            LogicalType::BigInt,
            &[Value::BigInt(10), Value::BigInt(20), Value::BigInt(30)],
        )
        .expect("vector");
        let chunk = Chunk::new(vec![vec]).expect("chunk");
        let source = Arc::new(StaticSource { schema, chunks: vec![chunk] });
        let scan = Arc::new(TableScan::from_data_source(source, 0).expect("scan"));
        let plan = PhysicalPlan::new(vec![Operator { logical: 0, node: scan }], &ExprArena::default())
            .expect("valid physical plan");
        assert!(plan.explain().contains("Scan (static)"));

        let out = Arc::new(Mutex::new(Vec::new()));
        let sink: Arc<dyn ExecutableSink> = Arc::new(CollectSink { out: out.clone() });
        let lowerer = VectorizedLowerer::with_builtins();
        let meta = lowerer.lower(&plan, sink).expect("lower");

        let ctx = ExecutionContext::new(Cancel::new(), Arc::new(Memory::unlimited()), 1);
        PipelineExecutor::execute(&meta, &ctx).expect("execute");

        let rows: usize = out.lock().expect("lock").iter().map(Chunk::len).sum();
        assert_eq!(rows, 3);
    }
}
