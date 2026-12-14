//! Execution-time build context passed when lowering plans into vectorized pipelines.

use brew_common::metrics::Report;
use brew_common::seam::Settings;
pub use brew_physical_planner::operators::runtime::explain::ExplainMetadata;
use brew_storage::TableResolver;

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
