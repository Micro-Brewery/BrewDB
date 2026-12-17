//! Execution-time build context passed when lowering plans into vectorized pipelines.

use brew_common::metrics::{Document, Report, Span};
use brew_common::seam::Settings;
pub use brew_physical_planner::operators::explain::ExplainMetadata;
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

    /// Prepare a read query, reusing the physical plan when another backend already planned it.
    /// Include any shared planning time in the cost of the selected vectorized query.
    ///
    /// # Errors
    /// Planning and cursor preparation errors are final.
    pub fn prepare(
        self,
        plan: &'a brew_logical_planner::Plan,
        physical: Option<&brew_physical_planner::PhysicalPlan>,
        metrics: &mut Document,
    ) -> brew_common::Result<crate::Query<'a>> {
        let mode = match physical {
            Some(physical) => super::RootMode::Planned(physical, Default::default()),
            None => super::RootMode::Execute,
        };
        self.prepare_root(plan, mode, metrics)
    }

    pub(super) fn prepare_root(
        self,
        plan: &'a brew_logical_planner::Plan,
        mode: super::RootMode<'_, 'a>,
        metrics: &mut Document,
    ) -> brew_common::Result<crate::Query<'a>> {
        let building = Span::start();
        let query = super::build_root(plan, self, mode)?;
        let (wall, cpu) = building.stop();
        metrics.timing.physical_ns = metrics.timing.physical_ns.saturating_add(wall);
        metrics.resource.build_cpu_ns = metrics.resource.build_cpu_ns.saturating_add(cpu);
        Ok(query)
    }
}
