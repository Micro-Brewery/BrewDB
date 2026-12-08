//! Engine-owned bridge supplying `brew-exec-compiled` with base scans, synopsis summaries,
//! and top-N cutoffs via `brew-exec-vectorized` without coupling the two execution backends.

use std::any::Any;
use std::sync::Arc;

use brew_catalog::Catalog;
use brew_common::{Result, Value};
use brew_exec_compiled::{CompiledHost, ScanHandoff, TopCutoff};
use brew_exec_vectorized::{Handoff, TopCut};
use brew_logical_planner::{NodeRef, Plan};

#[derive(Debug)]
struct VectorizedTopCutoff(TopCut);

impl TopCutoff for VectorizedTopCutoff {
    fn reached(&self, value: &Value) {
        self.0.reached(value);
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Default [`CompiledHost`] backed by `brew-exec-vectorized` base scans and storage synopses.
#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct VectorizedScanHost;

static HOST: VectorizedScanHost = VectorizedScanHost;

/// Returns the engine's default [`CompiledHost`] implementation.
#[must_use]
pub fn compiled_host() -> &'static dyn CompiledHost {
    &HOST
}

impl CompiledHost for VectorizedScanHost {
    fn walks_siblings(&self, plan: &Plan, catalog: &Catalog) -> bool {
        brew_exec_vectorized::walks_siblings(plan, catalog)
    }

    fn summarized(
        &self,
        plan: &Plan,
        catalog: &Catalog,
        aggregate_node: NodeRef,
    ) -> Result<Option<Vec<Value>>> {
        brew_exec_vectorized::summarized(plan, catalog, aggregate_node)
    }

    fn top_cutoff(&self, plan: &Plan, top_node: NodeRef) -> Option<Box<dyn TopCutoff>> {
        TopCut::of(plan, top_node).map(|cut| Box::new(VectorizedTopCutoff(cut)) as Box<dyn TopCutoff>)
    }

    fn run_scan<'p>(
        &self,
        scan: &'p Plan,
        pruned: bool,
        catalog: &'p Catalog,
        execution: brew_pipeline::Execution<'p>,
        seams: &'p brew_common::seam::Settings,
        sink: Arc<dyn brew_pipeline::GlobalSinkState + 'p>,
        cutoff: Option<&dyn TopCutoff>,
        handoffs: &[ScanHandoff<'_>],
    ) -> Result<()> {
        let top_cut =
            cutoff.and_then(|cut| cut.as_any().downcast_ref::<VectorizedTopCutoff>()).map(|w| &w.0);
        let mut built_handoffs = Vec::with_capacity(handoffs.len());
        for spec in handoffs {
            let handoff = Handoff::for_scan(
                scan,
                catalog,
                execution.session,
                spec.scan_node,
                spec.column,
                spec.secondary,
            );
            handoff.fill(spec.ty, spec.keys)?;
            built_handoffs.push(handoff);
        }
        let query = brew_exec_vectorized::build_handed_into(
            scan,
            catalog,
            execution.cancel,
            execution.budget.memory,
            seams,
            execution.session,
            sink,
            pruned,
            top_cut,
            &built_handoffs,
        )?;
        query.run(execution.cancel, execution.budget.pool)
    }
}
