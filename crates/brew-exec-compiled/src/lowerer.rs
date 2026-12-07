//! Compiled query execution backend lowering [`PhysicalPlan`] into [`MetaPipeline`].
//!
//! `brew-exec-compiled` is a sibling of `brew-exec-vectorized` with zero dependency on vectorized
//! operator implementations. It consumes `brew_physical_planner::PhysicalPlan` directly and produces
//! compiled stages runnable on `brew_pipeline::PipelineExecutor`, reading base scans through
//! `brew_expr::datasource::DataSource`. The 9 legacy `brew-qc-*` crates consolidate into internal
//! submodules (`ir`, `interp`, `clif`, `direct`, `rt`, `gen`) here in Phase 5, retiring
//! `brew-qc-plan` and `brew-qc-pipe`.

#![forbid(unsafe_code)]

use std::fmt;
use std::sync::Arc;

use brew_physical_planner::PhysicalPlan;
use brew_pipeline::{ExecutableSink, MetaPipeline};

/// Reason the compiled backend declined a physical plan or sub-pipeline, triggering clean fallback
/// to `brew-exec-vectorized` without failing the query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompileRefusal {
    /// Operator, expression, or type category refused.
    pub what: String,
    /// Human-readable reason logged for refusal tracking.
    pub why: String,
}

impl CompileRefusal {
    /// Creates a new refusal record.
    #[must_use]
    pub fn new(what: impl Into<String>, why: impl Into<String>) -> Self {
        Self { what: what.into(), why: why.into() }
    }
}

impl fmt::Display for CompileRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {}", self.what, self.why)
    }
}

/// Compilation tier selection for `brew-exec-compiled`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum CompileTier {
    /// Choose compilation tier adaptively at runtime.
    #[default]
    Auto,
    /// Bytecode / QIR interpreter tier.
    Interp,
    /// Single-pass direct machine-code emitter.
    Direct,
    /// Cranelift optimizing JIT tier.
    Clif,
}

/// Compiled execution backend lowering [`PhysicalPlan`] into a [`MetaPipeline`].
#[derive(Debug, Default, Clone, Copy)]
pub struct CompiledLowerer {
    tier: CompileTier,
}

impl CompiledLowerer {
    /// Creates a compiled backend configured for `tier`.
    #[must_use]
    pub const fn new(tier: CompileTier) -> Self {
        Self { tier }
    }

    /// Returns the configured compilation tier.
    #[must_use]
    pub const fn tier(&self) -> CompileTier {
        self.tier
    }

    /// Attempts to lower `plan` into compiled [`MetaPipeline`] stages ending at `root_sink`.
    ///
    /// # Errors
    /// Returns [`CompileRefusal`] when a physical operator or feature is not yet supported by the
    /// compiler, signaling the engine to run that pipeline via `brew-exec-vectorized`.
    pub fn try_lower(
        &self,
        plan: &PhysicalPlan,
        _root_sink: Arc<dyn ExecutableSink>,
    ) -> Result<MetaPipeline, CompileRefusal> {
        Err(CompileRefusal::new(
            plan.root().node.name(),
            "compiled lowering through unified PhysicalPlan is wired in Phase R7",
        ))
    }
}

#[cfg(test)]
mod tests {
    use brew_common::{Field, LogicalType, Result};
    use brew_expr::datasource::{DataSource, LocalScanCursor, MorselPlan, ScanHints, SourceStatus};
    use brew_expr::ExprArena;
    use brew_physical_planner::{DataSourceScan, Operator, PhysicalPlan};
    use brew_pipeline::meta::GlobalSinkState;
    use brew_pipeline::{ExecutionContext, LocalSinkState, SinkStatus};
    use brew_vector::Chunk;

    use super::*;

    #[derive(Debug)]
    struct EmptySource {
        schema: Vec<Field>,
    }

    #[derive(Debug)]
    struct EmptyCursor;

    impl LocalScanCursor for EmptyCursor {
        fn next_chunk(&mut self, _out: &mut Chunk) -> Result<SourceStatus> {
            Ok(SourceStatus::Finished)
        }
    }

    impl DataSource for EmptySource {
        fn name(&self) -> &'static str {
            "empty"
        }

        fn schema(&self) -> &[Field] {
            &self.schema
        }

        fn prepare(&self, _hints: &ScanHints) -> Result<MorselPlan> {
            Ok(MorselPlan { morsel_count: Some(0), estimated_rows: Some(0), max_threads: 1 })
        }

        fn init_local(&self) -> Result<Box<dyn LocalScanCursor>> {
            Ok(Box::new(EmptyCursor))
        }
    }

    #[derive(Debug)]
    struct NullSink;

    #[derive(Debug)]
    struct NullGlobal;

    impl GlobalSinkState for NullGlobal {
        fn finalize(&self, _ctx: &ExecutionContext) -> Result<()> {
            Ok(())
        }
    }

    #[derive(Debug)]
    struct NullLocal;

    impl LocalSinkState for NullLocal {
        fn sink(
            &mut self,
            _ctx: &ExecutionContext,
            _global: &dyn GlobalSinkState,
            _input: &Chunk,
        ) -> Result<SinkStatus> {
            Ok(SinkStatus::NeedMoreInput)
        }

        fn combine(
            self: Box<Self>,
            _ctx: &ExecutionContext,
            _global: &dyn GlobalSinkState,
        ) -> Result<()> {
            Ok(())
        }
    }

    impl ExecutableSink for NullSink {
        fn name(&self) -> &'static str {
            "NullSink"
        }

        fn init_global(&self, _ctx: &ExecutionContext) -> Result<Arc<dyn GlobalSinkState>> {
            Ok(Arc::new(NullGlobal))
        }

        fn init_local(
            &self,
            _ctx: &ExecutionContext,
            _global: &dyn GlobalSinkState,
        ) -> Result<Box<dyn LocalSinkState>> {
            Ok(Box::new(NullLocal))
        }
    }

    #[test]
    fn refuses_cleanly_until_phase_5_consolidation() {
        let source = Arc::new(EmptySource { schema: vec![Field::new("x", LogicalType::BigInt)] });
        let scan = Arc::new(DataSourceScan::new(source, 0).expect("scan"));
        let plan =
            PhysicalPlan::new(vec![Operator { logical: 0, node: scan }], &ExprArena::default())
                .expect("plan");
        let lowerer = CompiledLowerer::new(CompileTier::Auto);
        let refusal = lowerer.try_lower(&plan, Arc::new(NullSink)).expect_err("refusal");
        assert_eq!(refusal.what, "DataSourceScan");
    }
}
