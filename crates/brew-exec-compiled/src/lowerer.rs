//! Compiled query execution facade lowering [`PhysicalPlan`] into compiled queries and
//! validating pipeline eligibility.
//!
//! `brew-exec-compiled` is a sibling of `brew-exec-vectorized` with zero dependency on vectorized
//! operator implementations. It consumes `brew_physical_planner::PhysicalPlan` directly via
//! [`CompiledLowerer::compile`] and [`crate::compile_physical`].

#![forbid(unsafe_code)]

use std::fmt;
use std::sync::Arc;

use brew_catalog::Catalog;
use brew_common::Cancel;
use brew_logical_planner::Plan;
use brew_physical_planner::PhysicalPlan;
use brew_pipeline::{ExecutableSink, MetaPipeline};

use crate::driver::{Compiled, CompiledHost, Options, Tier, compile_physical};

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

impl From<crate::Refusal> for CompileRefusal {
    fn from(refusal: crate::Refusal) -> Self {
        Self { what: refusal.what, why: refusal.why }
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

impl From<CompileTier> for Tier {
    fn from(tier: CompileTier) -> Self {
        match tier {
            CompileTier::Auto => Tier::Auto,
            CompileTier::Interp => Tier::Interp,
            CompileTier::Direct => Tier::Direct,
            CompileTier::Clif => Tier::Clif,
        }
    }
}

/// Compiled execution backend lowering [`PhysicalPlan`] into compiled queries.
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

    /// Compiles a validated [`PhysicalPlan`] into a runnable [`Compiled`] query using this
    /// lowerer's configured tier.
    ///
    /// # Errors
    /// Returns [`CompileRefusal`] when a physical operator, type, or expression is not supported
    /// by the compiled backend, signaling clean fallback to `brew-exec-vectorized`.
    pub fn compile(
        &self,
        plan: &Plan,
        physical: &PhysicalPlan,
        catalog: Option<&Catalog>,
        host: Option<&dyn CompiledHost>,
        cancel: &Cancel,
    ) -> Result<Compiled, CompileRefusal> {
        let options = Options { tier: self.tier.into(), ..Options::default() };
        compile_physical(plan, physical, catalog, host, cancel, options).map_err(Into::into)
    }

    /// Attempts to lower a standalone [`PhysicalPlan`] into a [`MetaPipeline`] ending at
    /// `root_sink`.
    ///
    /// Standalone `DataSourceScan` plans without a logical expression arena are refused cleanly so
    /// callers fall back to `brew-exec-vectorized`.
    ///
    /// # Errors
    /// Returns [`CompileRefusal`] naming the declined operator.
    pub fn try_lower(
        &self,
        plan: &PhysicalPlan,
        _root_sink: Arc<dyn ExecutableSink>,
    ) -> Result<MetaPipeline, CompileRefusal> {
        Err(CompileRefusal::new(
            plan.root().node.name(),
            "standalone MetaPipeline lowering without logical expression context declines to vectorized",
        ))
    }
}

#[cfg(test)]
mod tests {
    use brew_common::{Field, LogicalType, Result};
    use brew_expr::ExprArena;
    use brew_storage::datasource::{DataSource, LocalScanCursor, MorselPlan, ScanHints, SourceStatus};
    use brew_logical_planner::Plan;
    use brew_physical_planner::{
        DataSourceScan, Operator, PhysicalPlan, SourceBinding, SourceId, SourceResolver,
        TableReference, plan_physical,
    };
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

    struct StubSources;
    impl SourceResolver for StubSources {
        fn resolve(&mut self, _: &TableReference, fields: &[Field]) -> Result<SourceBinding> {
            Ok(SourceBinding { source: SourceId(0), columns: (0..fields.len()).map(Some).collect() })
        }
    }

    #[test]
    fn standalone_meta_pipeline_refuses_cleanly_to_vectorized() {
        let source = Arc::new(EmptySource { schema: vec![Field::new("x", LogicalType::BigInt)] });
        let scan = Arc::new(DataSourceScan::new(source, 0).expect("scan"));
        let plan =
            PhysicalPlan::new(vec![Operator { logical: 0, node: scan }], &ExprArena::default())
                .expect("plan");
        let lowerer = CompiledLowerer::new(CompileTier::Auto);
        let refusal = lowerer.try_lower(&plan, Arc::new(NullSink)).expect_err("refusal");
        assert_eq!(refusal.what, "DataSourceScan");
    }

    #[test]
    fn compiles_validated_physical_plan_directly() {
        let logical = Plan::parse(
            "Project #1 [\"+\"(#0.0::INTEGER, 10::INTEGER)::INTEGER AS out]\n  Filter (#0.0::INTEGER > 1::INTEGER)::BOOLEAN\n    Values #0 [a::INTEGER] rows=[[1::INTEGER], [2::INTEGER], [3::INTEGER]]",
        )
        .expect("logical plan");
        let physical =
            plan_physical(&logical, logical.root(), &mut StubSources).expect("physical plan");
        let cancel = Cancel::new();
        let lowerer = CompiledLowerer::new(CompileTier::Interp);
        let compiled =
            lowerer.compile(&logical, &physical, None, None, &cancel).expect("compiled");
        let explained = compiled.explain();
        assert!(explained.contains("pipeline"), "{explained}");
        assert!(!compiled.query().module.funcs.is_empty());
    }

    #[test]
    fn refuses_unsupported_physical_operator_with_structured_refusal() {
        let logical =
            Plan::parse("Distinct on=[]\n  Values #0 [a::INTEGER] rows=[[1::INTEGER]]")
                .expect("logical plan");
        let physical =
            plan_physical(&logical, logical.root(), &mut StubSources).expect("physical plan");
        let cancel = Cancel::new();
        let lowerer = CompiledLowerer::new(CompileTier::Interp);
        let refusal = lowerer
            .compile(&logical, &physical, None, None, &cancel)
            .expect_err("unsupported operator refused");
        assert_eq!(refusal.what, "Distinct");
    }
}
