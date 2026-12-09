//! Execution-time build context passed when lowering plans into vectorized pipelines.

use brew_common::metrics::Report;
use brew_common::seam::Settings;
use brew_logical_planner::optimizer::pass::Context as OptimizerContext;
use brew_storage::TableResolver;

/// Read-only planning phase timings and optimizer context passed to `physical::Explain`.
#[derive(Debug, Clone, Copy)]
pub struct ExplainMetadata<'a> {
    /// Optimizer pass context holding cardinality facts and pass decisions.
    pub context: &'a OptimizerContext,
    /// Parse phase duration in nanoseconds.
    pub parse_ns: u64,
    /// Bind phase duration in nanoseconds.
    pub bind_ns: u64,
    /// Rewrite phase duration in nanoseconds.
    pub rewrite_ns: u64,
    /// Optimize phase duration in nanoseconds.
    pub optimize_ns: u64,
}

impl ExplainMetadata<'_> {
    /// Total planning duration across parse, bind, rewrite, and optimize phases.
    #[must_use]
    pub const fn planning_ns(&self) -> u64 {
        self.parse_ns
            .saturating_add(self.bind_ns)
            .saturating_add(self.rewrite_ns)
            .saturating_add(self.optimize_ns)
    }
}

/// Execution-time context passed to [`super::build_with_context`] when lowering a logical/physical
/// plan into vectorized pipelines.
///
/// Keeps table resolution ([`TableResolver`]) cleanly separated from statement-level runtime
/// settings, cancellation, memory budgets, seam choices, and read-only planner metadata.
#[derive(Debug)]
pub struct BuildContext<'a, 'b> {
    /// Table and virtual system-table resolver.
    pub resolver: &'b dyn TableResolver<'a>,
    /// Cancellation, memory budget, and session snapshot shared with the compiled backend.
    pub execution: brew_pipeline::Execution<'b>,
    /// Operator seam settings controlling execution strategies.
    pub seams: &'b Settings,
    /// Per-query operator timing and pipeline report.
    pub report: &'b Report,
    /// Optional read-only planning metadata consumed by `physical::Explain` operators.
    pub explain: Option<ExplainMetadata<'b>>,
}

impl<'a, 'b> BuildContext<'a, 'b> {
    /// Creates a build context with no `EXPLAIN` metadata attached.
    #[must_use]
    pub fn new(
        resolver: &'b dyn TableResolver<'a>,
        execution: brew_pipeline::Execution<'b>,
        seams: &'b Settings,
        report: &'b Report,
    ) -> Self {
        Self { resolver, execution, seams, report, explain: None }
    }

    /// Attaches read-only planning metadata for `physical::Explain` operators.
    #[must_use]
    pub fn with_explain(mut self, metadata: Option<ExplainMetadata<'b>>) -> Self {
        self.explain = metadata;
        self
    }
}
