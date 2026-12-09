//! Engine-owned bridge supplying `brew-exec-compiled` with base scans, storage statistics,
//! late-materialization fetches, synopsis summaries, and top-N cutoffs via `brew-exec-vectorized`
//! without coupling the compiled backend to `brew-exec-vectorized`, `brew-catalog`, or
//! `brew-logical-planner`.

use std::any::Any;
use std::sync::Arc;

use brew_catalog::QualifiedName;
use brew_common::{Cancel, Error, LogicalType, Result, Value};
use brew_exec_compiled::{
    ColumnStats, Compiled, CompiledHost, Options, Refusal, ScanHandoff, TopCutoff, compile_physical,
};
use brew_exec_vectorized::{Handoff, TopCut};
use brew_logical_planner as logical;
use brew_logical_planner::{NodeRef, Plan};
use brew_physical_planner::TableReference;
use brew_vector::Chunk;

use crate::state::DatabaseState;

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

/// Per-query [`CompiledHost`] binding the active logical [`Plan`] and [`DatabaseState`] so
/// `brew-exec-compiled` stays completely decoupled from both crates.
#[derive(Debug, Clone, Copy)]
pub struct VectorizedScanHost<'a> {
    plan: &'a Plan,
    state: &'a DatabaseState,
}

/// Constructs a per-query [`VectorizedScanHost`] for running compiled queries.
#[must_use]
pub fn compiled_host<'a>(plan: &'a Plan, state: &'a DatabaseState) -> VectorizedScanHost<'a> {
    VectorizedScanHost { plan, state }
}

/// Plans `plan` through `brew-physical-planner` and compiles it with `brew-exec-compiled`.
///
/// # Errors
/// Returns [`Refusal`] when physical planning or compiled lowering/codegen declines the query.
pub fn compile_plan(
    plan: &Plan,
    state: Option<&DatabaseState>,
    cancel: &Cancel,
    options: Options,
) -> std::result::Result<Compiled, Refusal> {
    let physical = brew_physical_planner::plan_physical(plan, plan.root()).map_err(|err| {
        Refusal::new(plan.node(plan.root()).keyword(), err.message().to_owned())
    })?;
    let host = state.map(|state| compiled_host(plan, state));
    let host_ref = host.as_ref().map(|h| h as &dyn CompiledHost);
    compile_physical(&physical, plan, host_ref, cancel, options)
}

impl CompiledHost for VectorizedScanHost<'_> {
    fn walks_siblings(&self) -> bool {
        brew_exec_vectorized::walks_siblings(self.plan, &self.state)
    }

    fn summarized_for_scan(&self, scan_node: NodeRef) -> Result<Option<Vec<Value>>> {
        let Some(aggregate) = summed(self.plan, scan_node) else {
            return Ok(None);
        };
        brew_exec_vectorized::summarized(self.plan, &self.state, aggregate)
    }

    fn scan_rows(&self, scan_node: NodeRef) -> Option<usize> {
        let logical::Get { catalog: c, schema, table, .. } =
            self.plan.node(scan_node).downcast_ref::<logical::Get>().copied()?;
        let name = QualifiedName::new(
            self.plan.string(c),
            self.plan.string(schema),
            self.plan.string(table),
        );
        self.state
            .table_storage(&name)
            .ok()?
            .statistics()
            .row_count()?
            .value()
            .copied()
            .and_then(|n| usize::try_from(n).ok())
    }

    fn top_cutoff_for_scan(&self, scan_node: NodeRef) -> Option<Box<dyn TopCutoff>> {
        let top = topping(self.plan, filtered(self.plan, scan_node).unwrap_or(scan_node))?;
        TopCut::of(self.plan, top)
            .map(|cut| Box::new(VectorizedTopCutoff(cut)) as Box<dyn TopCutoff>)
    }

    fn column_stats(
        &self,
        table: &TableReference,
        column: &str,
        want_frequencies: bool,
    ) -> ColumnStats {
        let name = QualifiedName::new(&table.catalog, &table.schema, &table.table);
        let Ok((meta, cask)) = self.state.table_and_cask(&name) else {
            return ColumnStats::default();
        };
        let Some(col_idx) = meta.column_index(column) else {
            return ColumnStats::default();
        };
        let rows = cask.rows();
        ColumnStats {
            dictionary_rows: rows
                .dictionary_rows(col_idx)
                .ok()
                .flatten()
                .map(|(coded, total)| (coded as u64, total as u64)),
            exact_extremes: rows.exact_extremes(col_idx).ok().flatten(),
            exact_frequencies: if want_frequencies {
                rows.exact_frequencies(col_idx).ok().flatten()
            } else {
                None
            },
        }
    }

    fn fetch_rows(
        &self,
        table_ref: &TableReference,
        columns: &[(&str, LogicalType)],
        row_ids: &[u64],
    ) -> Result<Chunk> {
        let name = QualifiedName::new(&table_ref.catalog, &table_ref.schema, &table_ref.table);
        let meta = self.state.catalog.table(&name)?;
        let positions = columns
            .iter()
            .map(|(col_name, _)| {
                meta.column_index(col_name)
                    .ok_or_else(|| Error::internal(format!("{name} has no column {col_name}")))
            })
            .collect::<Result<Vec<_>>>()?;
        let types: Vec<LogicalType> = columns.iter().map(|(_, ty)| ty.clone()).collect();
        if let Ok(cask) = self.state.cask(&name) {
            return cask.rows().rows_at(&types, &positions, row_ids);
        }
        let storage = self.state.table_storage(&name)?;
        let lookup = storage.row_lookup().ok_or_else(|| {
            Error::not_implemented(format!(
                "late materialization row fetch is not supported for {} storage",
                storage.backend_name()
            ))
        })?;
        let mut out = Chunk::empty(&types);
        lookup.fetch(row_ids, &positions, &mut out)?;
        Ok(out)
    }

    fn run_scan<'p>(
        &self,
        scan_node: NodeRef,
        execution: brew_pipeline::Execution<'p>,
        seams: &'p brew_common::seam::Settings,
        sink: Arc<dyn brew_pipeline::GlobalSinkState + 'p>,
        cutoff: Option<&dyn TopCutoff>,
        handoffs: &[ScanHandoff<'_>],
    ) -> Result<()> {
        let mut scan = self.plan.clone();
        let filter = filtered(self.plan, scan_node);
        scan.set_root(filter.unwrap_or(scan_node));
        let top_cut =
            cutoff.and_then(|cut| cut.as_any().downcast_ref::<VectorizedTopCutoff>()).map(|w| &w.0);
        let mut built_handoffs = Vec::with_capacity(handoffs.len());
        for spec in handoffs {
            let handoff = Handoff::for_scan(
                &scan,
                &self.state,
                execution.session,
                spec.scan_node,
                spec.column,
                spec.secondary,
            );
            handoff.fill(spec.ty, spec.keys)?;
            built_handoffs.push(handoff);
        }
        let query = brew_exec_vectorized::build_handed_into(
            &scan,
            &self.state,
            execution.cancel,
            execution.budget.memory,
            seams,
            execution.session,
            sink,
            filter.is_some(),
            top_cut,
            &built_handoffs,
        )?;
        query.run(execution.cancel, execution.budget.pool)
    }
}

/// The filter right above the `Get` at `node`, if there is one, which the scan is built from so
/// that the vectorized engine skips the parts its zone maps rule out.
fn filtered(plan: &Plan, node: NodeRef) -> Option<NodeRef> {
    parent(plan, plan.root(), node).filter(|&p| plan.node(p).is::<logical::Filter>())
}

/// The top N right above the scan or filter at `node`, with nothing but filters and projections
/// between them.
fn topping(plan: &Plan, node: NodeRef) -> Option<NodeRef> {
    let mut at = node;
    loop {
        let up = parent(plan, plan.root(), at)?;
        let matched = plan.node(up);
        if matched.is::<logical::Filter>() || matched.is::<logical::Project>() {
            at = up;
        } else if matched.is::<logical::TopN>() {
            return Some(up);
        } else {
            return None;
        }
    }
}

/// The aggregate right above the scan at `node`, with nothing but filters and projections between
/// them.
fn summed(plan: &Plan, node: NodeRef) -> Option<NodeRef> {
    let mut at = node;
    loop {
        let up = parent(plan, plan.root(), at)?;
        let matched = plan.node(up);
        if matched.is::<logical::Filter>() || matched.is::<logical::Project>() {
            at = up;
        } else if matched.is::<logical::Aggregate>() {
            return Some(up);
        } else {
            return None;
        }
    }
}

/// The node under `from` whose input is `child`.
fn parent(plan: &Plan, from: NodeRef, child: NodeRef) -> Option<NodeRef> {
    let mut stack = vec![from];
    while let Some(n) = stack.pop() {
        for c in plan.node(n).inputs() {
            if c == child {
                return Some(n);
            }
            stack.push(c);
        }
    }
    None
}
