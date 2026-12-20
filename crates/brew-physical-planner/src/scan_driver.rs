//! Backend-agnostic scan driver contracts for base scans, storage statistics,
//! late-materialization fetches, synopsis summaries, and top-N cutoffs.
//!
//! Keeps execution backends (such as `brew-exec-compiled`) completely decoupled from concrete
//! scan engines, catalog tables, and logical planning crates: the coordinating engine supplies a
//! [`ScanDriver`] implementation that binds the active query context and exposes base scan and
//! storage metadata fast paths.

use crate::operators::join::bindings::{exact, walks_siblings};
use crate::operators::join::sideways::{self, Keyed, Sideways};
use crate::operators::table_scan::Filters;
use crate::operators::top_n::cutoff::{self, Cutoff};
use crate::{PrepareContext, TableScan};
use brew_common::{
    Error, Rule, Session,
    metrics::{Counters, Report},
};
use brew_logical_planner::{self as logical, ColumnBinding, Plan};
use brew_pipeline::{Executor, Pipeline, PipelineId};
use brew_storage::{RowStorage, TableResolver};
use brew_vector::{Data, VECTOR_SIZE, Vector};

use std::any::Any;
use std::fmt;
use std::sync::Arc;

use brew_common::bounds::Bound;
use brew_common::seam::Settings;
use brew_common::{LogicalType, Result, Value};
use brew_pipeline::{Execution, GlobalSinkState};
use brew_vector::Chunk;

use crate::{NodeRef, TableReference};

/// Cutoff callback handle for top-N scan pruning.
pub trait TopCutoff: fmt::Debug + Send + Sync {
    /// Records that the caller holds a full set of top-N candidates whose worst first key is
    /// `value`, allowing the underlying scan to skip partitions that cannot improve the result.
    fn reached(&self, value: &Value);

    /// Downcast escape hatch for the host's concrete cutoff handle.
    fn as_any(&self) -> &dyn Any;
}

/// Storage column statistics exposed to physical execution backends for overflow-check elision,
/// dictionary-coded fast paths, and low-cardinality dense grouping.
#[derive(Debug, Default, Clone)]
pub struct ColumnStats {
    /// `(coded_rows, total_rows)` when the column stores dictionary codes.
    pub dictionary_rows: Option<(u64, u64)>,
    /// Exact `(min, max)` bounds from storage synopses, if available.
    pub exact_extremes: Option<(Bound, Bound)>,
    /// Exact `(value, count)` frequency list when requested for a low-cardinality string key.
    pub exact_frequencies: Option<Vec<(Value, u64)>>,
}

/// Join-key handoff spec passed from a pipeline to the scan driver.
#[derive(Debug)]
pub struct ScanHandoff<'a> {
    /// The `TableScan` scan node identifier.
    pub scan_node: NodeRef,
    /// Output column position on the scan node.
    pub column: u32,
    /// Logical type of the join key.
    pub ty: &'a LogicalType,
    /// Collected signed integer build keys.
    pub keys: &'a [i64],
    /// Whether this handoff is secondary (not the first probe key on the scan).
    pub secondary: bool,
}

/// Scan services supplied to execution backends for reading base scans, late-materialized rows,
/// and storage metadata fast paths.
pub trait ScanDriver: fmt::Debug + Send + Sync {
    /// Whether a sibling-link walker handles a semi or anti join on the current query.
    fn walks_siblings(&self) -> bool;

    /// Only a driver that checks the supplied physical occurrences can justify a refusal.
    fn walks_siblings_for(&self, _physical: &crate::PhysicalPlan) -> bool {
        false
    }

    /// Fast-path ungrouped aggregate answer directly from table statistics for an aggregate sitting
    /// directly above `scan` (with at most filters and projections between them).
    ///
    /// # Errors
    /// Propagates errors from reading table metadata.
    fn summarized_for_scan(&self, scan: &crate::Operator) -> Result<Option<Vec<Value>>>;

    /// Known row count of the base table read by `scan_node`, for tier selection.
    fn scan_rows(&self, scan_node: NodeRef) -> Option<usize>;

    /// Arms an optional top-N cutoff handle for a `TopN` sitting above `scan_node`.
    fn top_cutoff_for_scan(&self, scan_node: NodeRef) -> Option<Box<dyn TopCutoff>>;

    /// Reads storage-level statistics for `column` in `table`.
    fn column_stats(
        &self,
        table: &TableReference,
        column: &str,
        want_frequencies: bool,
    ) -> ColumnStats;

    /// Fetches `columns` at sorted deduplicated `row_ids` from `table` (late materialization).
    ///
    /// # Errors
    /// Propagates missing-table, missing-column, or storage read errors.
    fn fetch_rows(
        &self,
        table_ref: &TableReference,
        columns: &[(&str, LogicalType)],
        row_ids: &[u64],
    ) -> Result<Chunk>;

    /// Runs the physical table scan with pruning only. The caller evaluates its row predicate once,
    /// consuming chunks from `sink` with optional top-N cutoff pruning and join-key semi-join handoffs.
    ///
    /// # Errors
    /// Propagates scan, memory, or cancellation errors.
    #[allow(clippy::too_many_arguments)]
    fn run_scan<'p>(
        &self,
        scan: &crate::Operator,
        execution: Execution<'p>,
        seams: &'p Settings,
        sink: Arc<dyn GlobalSinkState + 'p>,
        cutoff: Option<&dyn TopCutoff>,
        handoffs: &[ScanHandoff<'_>],
    ) -> Result<()>;
}

/// What a join's build side holds, for a scan on its driving side to read only the rows that can
/// match, when the caller runs the build side itself.
///
/// The same edge the vectorized engine arms between a join and the scan under it, see
/// `crate::operators::join::sideways`. It is armed from the scan's column alone: the column's stored link says
/// which parent its values name, and that parent's key map turns the keys into parents and the
/// link turns those into the scan's rows. A key the map does not hold sends it back to the filter
/// over the key values, as it does in the vectorized engine.
#[derive(Debug)]
pub struct Handoff<'a>(Arc<Sideways<'a>>);

impl<'a> Handoff<'a> {
    /// Share this filter with a probe scan.
    #[must_use]
    pub fn filter(&self) -> Arc<Sideways<'a>> {
        Arc::clone(&self.0)
    }

    /// A handoff about column `column` of the `TableScan` at `get` in `plan`, one of several below the
    /// scan's own when `aside`. See `build_handed_into`.
    #[must_use]
    pub fn for_scan(
        plan: &'a Plan,
        catalog: &dyn TableResolver<'a>,
        session: &Session,
        get: NodeRef,
        column: u32,
        aside: bool,
    ) -> Self {
        let sideways = Sideways::for_scan(plan, get);
        if let Some(logical::CatalogScan { index, .. }) = (plan.node(get)).catalog_scan().copied() {
            let binding = ColumnBinding { table: index, column };
            if session.rules().enabled(Rule::GraphReduction)
                && let Some(exact) = exact(plan, catalog, None, get, binding)
            {
                sideways.exactly(exact);
            }
            sideways.keying(Keyed::Made);
            sideways.about(binding);
        }
        if aside {
            sideways.set_aside();
        }
        Self(sideways)
    }

    /// Fills this from the keys the build side holds, read as `ty`, which is the type of the
    /// scan's column. Left empty for a type that is not a signed integer, which the scan reads as
    /// a join that could not hand anything over.
    ///
    /// # Errors
    ///
    /// When the link or the key map fails to read.
    // Each key was read out of a column of `ty`, so it fits it and the casts are exact.
    #[allow(clippy::cast_possible_truncation)]
    pub fn fill(&self, ty: &LogicalType, keys: &[i64]) -> Result<()> {
        let mut chunks = Vec::with_capacity(keys.len().div_ceil(VECTOR_SIZE));
        for keys in keys.chunks(VECTOR_SIZE) {
            let data = match ty {
                LogicalType::TinyInt => Data::Int8(keys.iter().map(|&key| key as i8).collect()),
                LogicalType::SmallInt => Data::Int16(keys.iter().map(|&key| key as i16).collect()),
                LogicalType::Integer => Data::Int32(keys.iter().map(|&key| key as i32).collect()),
                LogicalType::BigInt => Data::Int64(keys.to_vec().into()),
                _ => return Ok(()),
            };
            chunks.push(Chunk::new(vec![Vector::flat(ty.clone(), data)?])?);
        }
        let sideways = &self.0;
        sideways.found(sideways::found_for(
            &Keyed::Made,
            sideways.exact(),
            &chunks,
            false,
            sideways.placed(),
        )?);
        Ok(())
    }
}

/// Top-N feedback shared by the scan and the caller maintaining candidates.
#[derive(Debug)]
pub struct TopCut(Arc<Cutoff>);

impl TopCut {
    /// Share the current threshold with a scan.
    #[must_use]
    pub fn cutoff(&self) -> Arc<Cutoff> {
        Arc::clone(&self.0)
    }

    /// The cutoff for the top N `top` of `plan`, when its first key reads a column of a scan
    /// below it and puts nulls last, and `None` otherwise.
    #[must_use]
    pub fn of(plan: &Plan, top: NodeRef) -> Option<TopCut> {
        let logical::TopN { input, keys, .. } =
            (plan.node(top)).downcast_ref::<logical::TopN>().copied()?;
        let cutoff = Cutoff::new();
        cutoff::arm(&cutoff, plan, input, keys)?;
        Some(TopCut(cutoff))
    }

    /// Says that the caller holds a full set of candidates whose worst first key is `value`. A
    /// value no bound compares with says nothing.
    pub fn reached(&self, value: &Value) {
        if let Some(bound) = Bound::of_value(value) {
            self.0.reached(bound);
        }
    }
}

impl TopCutoff for TopCut {
    fn reached(&self, value: &Value) {
        self.reached(value);
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Per-query [`ScanDriver`] binding the active logical [`Plan`] and [`TableResolver`] so
/// execution backends can drive physical base scans and storage fast paths without depending on
/// concrete catalog or storage implementations.
#[derive(Debug, Clone, Copy)]
pub struct PhysicalScanDriver<'a, 'q> {
    physical: Option<&'a crate::PhysicalPlan>,
    plan: &'q Plan,
    resolver: &'a dyn TableResolver<'q>,
}

/// Constructs a per-query [`PhysicalScanDriver`] for running base scans and storage fast paths.
#[must_use]
pub fn scan_driver<'a, 'q>(
    plan: &'q Plan,
    resolver: &'a dyn TableResolver<'q>,
) -> PhysicalScanDriver<'a, 'q> {
    PhysicalScanDriver { plan, resolver, physical: None }
}

impl<'a, 'q> PhysicalScanDriver<'a, 'q> {
    /// Resolve statistics and TopN feedback against the physical plan for this execution.
    #[must_use]
    pub fn with_physical_plan(mut self, physical: &'a crate::PhysicalPlan) -> Self {
        self.physical = Some(physical);
        self
    }
}

// These legacy callbacks receive only a logical origin. They cannot pick
// one occurrence when a plan expands that origin into multiple scans.
fn unique_scan(physical: &crate::PhysicalPlan, logical: NodeRef) -> Option<(usize, &TableScan)> {
    let mut scans = physical.operators().iter().enumerate().filter_map(|(at, op)| {
        if op.logical != logical {
            return None;
        }
        Some((at, op.node.downcast_ref::<TableScan>()?))
    });
    let scan = scans.next()?;
    scans.next().is_none().then_some(scan)
}

impl ScanDriver for PhysicalScanDriver<'_, '_> {
    fn walks_siblings(&self) -> bool {
        self.physical.map_or_else(
            || walks_siblings(self.plan, self.resolver),
            |p| self.walks_siblings_for(p),
        )
    }

    fn walks_siblings_for(&self, physical: &crate::PhysicalPlan) -> bool {
        physical
            .join_dependencies(self.plan)
            .into_iter()
            .any(|facts| facts.sibling_walk(self.plan, self.resolver, physical).is_some())
    }

    fn summarized_for_scan(&self, scan: &crate::Operator) -> Result<Option<Vec<Value>>> {
        if let Some(physical) = self.physical {
            return physical.scalar_summary_for_scan(self.plan, self.resolver, scan);
        }
        // Legacy scan drivers can be constructed with just a logical plan.
        let scan_node = scan.logical;
        if let Some(predicate) =
            scan.node.downcast_ref::<TableScan>().and_then(|s| s.predicate.as_ref())
            && !predicate.is_original(self.plan)
        {
            return Ok(None);
        }
        let Some(aggregate) = summed(self.plan, scan_node) else {
            return Ok(None);
        };
        crate::aggregate_statistics::summarized(self.plan, self.resolver, aggregate)
    }

    fn scan_rows(&self, scan_node: NodeRef) -> Option<usize> {
        if let Some(physical) = self.physical {
            let (_, scan) = unique_scan(physical, scan_node)?;
            let table = scan.catalog_source()?;
            let storage =
                self.resolver.resolve_table(&table.catalog, &table.schema, &table.table).ok()?;
            return usize::try_from(*storage.statistics().row_count()?.value()?).ok();
        }
        let logical::CatalogScan { catalog, schema, table, .. } =
            self.plan.node(scan_node).catalog_scan().copied()?;
        self.resolver
            .resolve_table(
                self.plan.string(catalog),
                self.plan.string(schema),
                self.plan.string(table),
            )
            .ok()?
            .statistics()
            .row_count()?
            .value()
            .copied()
            .and_then(|n| usize::try_from(n).ok())
    }

    fn top_cutoff_for_scan(&self, scan_node: NodeRef) -> Option<Box<dyn TopCutoff>> {
        if let Some(physical) = self.physical {
            let nodes = physical.operators();
            let (mut at, _) = unique_scan(physical, scan_node)?;
            // Only a pipeline of filters and projections preserves the direct
            // feedback edge from a compiled TopN to its source.
            for (i, op) in nodes.iter().enumerate().skip(at + 1) {
                if !op.node.inputs().contains(&at) {
                    continue;
                }
                if let Some(top) = op.node.downcast_ref::<crate::TopN>() {
                    let cut = Cutoff::new();
                    cutoff::arm_physical(&cut, self.plan, physical, top)?;
                    return Some(Box::new(TopCut(cut)));
                }
                if op.node.downcast_ref::<crate::Filter>().is_none()
                    && op.node.downcast_ref::<crate::Project>().is_none()
                {
                    return None;
                }
                at = i;
            }
            return None;
        }
        let top = topping(self.plan, scan_node)?;
        TopCut::of(self.plan, top).map(|cut| Box::new(cut) as Box<dyn TopCutoff>)
    }

    fn column_stats(
        &self,
        table: &TableReference,
        column: &str,
        want_frequencies: bool,
    ) -> ColumnStats {
        let Ok(storage) = self.resolver.resolve_table(&table.catalog, &table.schema, &table.table)
        else {
            return ColumnStats::default();
        };
        let Some(col_idx) = storage.column_index(column) else {
            return ColumnStats::default();
        };
        let Some(rows) = storage.row_storage().map(RowStorage::rows) else {
            return ColumnStats::default();
        };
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
        let storage =
            self.resolver.resolve_table(&table_ref.catalog, &table_ref.schema, &table_ref.table)?;
        crate::operators::CatalogRows::bind_with_access(
            storage,
            columns.iter().map(|(name, ty)| (*name, ty)),
            self.resolver.row_access(storage),
        )?
        .read(row_ids)
    }

    fn run_scan<'p>(
        &self,
        scan: &crate::Operator,
        execution: Execution<'p>,
        seams: &'p Settings,
        sink: Arc<dyn GlobalSinkState + 'p>,
        cutoff: Option<&dyn TopCutoff>,
        handoffs: &[ScanHandoff<'_>],
    ) -> Result<()> {
        execution.cancel.check()?;
        let erased: Arc<dyn Any + Send + Sync> = scan.node.clone();
        let table = erased
            .downcast::<TableScan>()
            .map_err(|_| Error::internal("expected a physical table scan"))?;
        let mut filters = Filters {
            cutoff: cutoff
                .and_then(|cut| cut.as_any().downcast_ref::<TopCut>())
                .map(TopCut::cutoff),
            ..Filters::default()
        };
        // Generated code evaluates the predicate. Only pass bounds derived
        // from this physical occurrence down to storage.
        if let Some(predicate) = &table.predicate {
            filters.pruning.clone_from(&predicate.bounds.tests);
            filters.needles.clone_from(&predicate.bounds.needles);
        }
        // The compiled keys are source slots. Logical storage lookups additionally
        // require this very scan, including its catalog and column layout.
        let handoffs = if handoffs.is_empty()
            || crate::operators::join::original_scan(self.plan, scan, &table)
        {
            handoffs
        } else {
            &[]
        };
        for (index, spec) in handoffs.iter().enumerate() {
            if spec.scan_node != scan.logical
                || !table
                    .output
                    .fields()
                    .get(spec.column as usize)
                    .is_some_and(|field| &field.ty == spec.ty)
            {
                continue;
            }
            let handoff = Handoff::for_scan(
                self.plan,
                self.resolver,
                execution.session,
                spec.scan_node,
                spec.column,
                spec.secondary,
            );
            handoff.fill(spec.ty, spec.keys)?;
            if index == 0 {
                filters.sideways = Some(handoff.0);
            } else {
                filters.also.push(handoff.0);
            }
        }
        let context = PrepareContext {
            plan: self.plan,
            logical: scan.logical,
            inputs: &[],
            seams,
            session: execution.session,
            marking: false,
        };
        let counters = Arc::new(Counters::new(0, 0, "TableScan"));
        let source = table.prepare_scan(&context, self.resolver, filters, counters)?;
        let pipeline = Pipeline::new(PipelineId(0), source, sink);
        Executor::new(vec![pipeline], vec![Report::new().driving(0)])?
            .run(execution.cancel, execution.budget.pool)
    }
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
