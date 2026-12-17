//! Vectorized [`ScanDriver`] implementation supplying base scans, storage statistics,
//! late-materialization fetches, synopsis summaries, and top-N cutoffs for execution backends
//! without coupling callers to concrete catalog or storage engine types.

use std::any::Any;
use std::sync::Arc;

use brew_common::seam::Settings;
use brew_common::{LogicalType, Result, Value};
use brew_logical_planner as logical;
use brew_logical_planner::{NodeRef, Plan};
use brew_physical_planner::{ColumnStats, ScanDriver, ScanHandoff, TableReference, TopCutoff};
use brew_pipeline::{Execution, GlobalSinkState};
use brew_storage::engine::{TableStorage, TxnContext};
use brew_storage::{RowStorage, SystemTableProvider};
use brew_vector::Chunk;

use crate::{Handoff, TableResolver, TopCut};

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

/// Lifetime-narrowing adapter allowing a `&'a dyn TableResolver<'a>` to satisfy
/// `TableResolver<'b>` for any shorter local scope `'b` (such as a query-local sink inside
/// [`ScanDriver::run_scan`]).
#[derive(Debug, Clone, Copy)]
pub(crate) struct ScopedResolver<'r, 'a>(pub(crate) &'r dyn TableResolver<'a>);

impl<'a, 'b> TableResolver<'b> for ScopedResolver<'_, 'a>
where
    'a: 'b,
{
    fn resolve_table(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
    ) -> Result<&'b dyn TableStorage> {
        self.0.resolve_table(catalog, schema, table)
    }

    fn scan_context(&self) -> TxnContext {
        self.0.scan_context()
    }

    fn system_tables(&self) -> Option<&dyn SystemTableProvider> {
        self.0.system_tables()
    }

    fn share(&self) -> Arc<dyn TableResolver<'b> + 'b> {
        Arc::new(SharedScopedResolver(self.0.share()))
    }
}

#[derive(Debug)]
struct SharedScopedResolver<'a>(Arc<dyn TableResolver<'a> + 'a>);

impl<'a, 'b> TableResolver<'b> for SharedScopedResolver<'a>
where
    'a: 'b,
{
    fn resolve_table(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
    ) -> Result<&'b dyn TableStorage> {
        self.0.resolve_table(catalog, schema, table)
    }

    fn scan_context(&self) -> TxnContext {
        self.0.scan_context()
    }

    fn system_tables(&self) -> Option<&dyn SystemTableProvider> {
        self.0.system_tables()
    }

    fn share(&self) -> Arc<dyn TableResolver<'b> + 'b> {
        Arc::new(SharedScopedResolver(Arc::clone(&self.0)))
    }
}

/// Per-query [`ScanDriver`] binding the active logical [`Plan`] and [`TableResolver`] so
/// execution backends can drive vectorized base scans and storage fast paths without depending on
/// concrete catalog or storage implementations.
#[derive(Debug, Clone, Copy)]
pub struct VectorizedScanDriver<'a> {
    physical: Option<&'a brew_physical_planner::PhysicalPlan>,
    pub(crate) statistics:
        Option<&'a brew_physical_planner::aggregate_statistics::AggregateStatistics<'a>>,
    plan: &'a Plan,
    resolver: &'a dyn TableResolver<'a>,
}

/// Constructs a per-query [`VectorizedScanDriver`] for running base scans and storage fast paths.
#[must_use]
pub fn scan_driver<'a>(
    plan: &'a Plan,
    resolver: &'a dyn TableResolver<'a>,
) -> VectorizedScanDriver<'a> {
    VectorizedScanDriver { plan, resolver, physical: None, statistics: None }
}

impl<'a> VectorizedScanDriver<'a> {
    /// Use actual physical consumers for summary lookups, including rewritten scans.
    #[must_use]
    pub fn with_physical_plan(mut self, physical: &'a brew_physical_planner::PhysicalPlan) -> Self {
        self.physical = Some(physical);
        self
    }

    fn lookup_summary(&self, scan: &brew_physical_planner::Operator) -> Result<Option<Vec<Value>>> {
        if let Some(physical) = self.physical {
            return physical.scalar_summary_for_scan(self.plan, self.resolver, scan);
        }
        // Legacy scan drivers can be constructed with just a logical plan.
        let scan_node = scan.logical;
        if let Some(predicate) = scan
            .node
            .downcast_ref::<brew_physical_planner::TableScan>()
            .and_then(|s| s.predicate.as_ref())
            && !predicate.is_original(self.plan)
        {
            return Ok(None);
        }
        let Some(aggregate) = summed(self.plan, scan_node) else {
            return Ok(None);
        };
        crate::summarized(self.plan, self.resolver, aggregate)
    }
}

impl ScanDriver for VectorizedScanDriver<'_> {
    fn walks_siblings(&self) -> bool {
        crate::walks_siblings(self.plan, self.resolver)
    }

    fn summarized_for_scan(
        &self,
        scan: &brew_physical_planner::Operator,
    ) -> Result<Option<Vec<Value>>> {
        if let Some(statistics) = self.statistics {
            statistics.summary_for_scan(scan, || self.lookup_summary(scan))
        } else {
            self.lookup_summary(scan)
        }
    }

    fn scan_rows(&self, scan_node: NodeRef) -> Option<usize> {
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
        let top = topping(self.plan, scan_node)?;
        TopCut::of(self.plan, top)
            .map(|cut| Box::new(VectorizedTopCutoff(cut)) as Box<dyn TopCutoff>)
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
        brew_physical_planner::operators::CatalogRows::bind(
            storage,
            columns.iter().map(|(name, ty)| (*name, ty)),
        )?
        .read(row_ids)
    }

    fn run_scan<'p>(
        &self,
        scan: &brew_physical_planner::Operator,
        execution: Execution<'p>,
        seams: &'p Settings,
        sink: Arc<dyn GlobalSinkState + 'p>,
        cutoff: Option<&dyn TopCutoff>,
        handoffs: &[ScanHandoff<'_>],
    ) -> Result<()> {
        let top_cut =
            cutoff.and_then(|cut| cut.as_any().downcast_ref::<VectorizedTopCutoff>()).map(|w| &w.0);
        let resolver = ScopedResolver(self.resolver);
        let mut built_handoffs = Vec::with_capacity(handoffs.len());
        for spec in handoffs {
            let handoff = Handoff::for_scan(
                self.plan,
                &resolver,
                execution.session,
                spec.scan_node,
                spec.column,
                spec.secondary,
            );
            handoff.fill(spec.ty, spec.keys)?;
            built_handoffs.push(handoff);
        }
        let query = crate::build::build_compiled_scan(
            self.plan,
            &resolver,
            execution,
            seams,
            sink,
            scan,
            top_cut,
            &built_handoffs,
        )?;
        query.run(execution.cancel, execution.budget.pool)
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use brew_catalog::QualifiedName;
    use brew_common::seam::Settings;
    use brew_common::{Cancel, Field, LogicalType, Memory, Session, Value};
    use brew_logical_planner::Plan;
    use brew_physical_planner::{ScanDriver, TableReference};
    use brew_pipeline::{Budget, BufferId, Execution, Pool, root};
    use brew_vector::{Chunk, Vector};

    use super::scan_driver;
    use crate::build::{TestCatalog, TestStore};

    fn sample_store() -> TestStore {
        let mut store = TestStore::new();
        let name = QualifiedName::new("memory", "main", "items");
        store
            .create_table(
                name.clone(),
                vec![
                    Field::required("id", LogicalType::Integer),
                    Field::required("label", LogicalType::Varchar),
                ],
            )
            .expect("create table");
        let chunk = Chunk::new(vec![
            Vector::from_values(
                LogicalType::Integer,
                &[Value::Integer(10), Value::Integer(20), Value::Integer(30)],
            )
            .expect("ids"),
            Vector::from_values(
                LogicalType::Varchar,
                &[
                    Value::Varchar("alpha".to_owned()),
                    Value::Varchar("beta".to_owned()),
                    Value::Varchar("gamma".to_owned()),
                ],
            )
            .expect("labels"),
        ])
        .expect("chunk");
        store.table_mut(&name).expect("table").append(chunk).expect("append");
        store
    }

    #[test]
    fn aggregate_statistics_follow_the_physical_occurrence_and_reject_rewritten_calls() {
        let store = sample_store();
        let resolver = TestCatalog(&store);
        let session = Session::new();
        let plan = Plan::parse(
            "Aggregate #1 groups=[] aggregates=[min(#0.0::INTEGER)::INTEGER, max(#0.0::INTEGER)::INTEGER]\n  \
             TableScan memory.main.items AS items #0 [id::INTEGER, label::VARCHAR]",
        ).unwrap();
        let physical = brew_physical_planner::plan_physical(&plan, plan.root()).unwrap();
        let clone = physical.clone();
        let rewritten = physical
            .rewrite(&plan, &mut |node, context| {
                let mut expressions = node.expressions().to_vec();
                if context.logical == plan.root() {
                    expressions.reverse();
                }
                node.with_new_expressions(&expressions, context)
            })
            .unwrap();
        let mut statistics = physical.aggregate_statistics(&plan, &resolver, &session).unwrap();
        assert!(statistics.is_exact());
        let expected = Some(vec![Value::Integer(10), Value::Integer(30)]);
        assert_eq!(
            statistics
                .summary_for_scan(&clone.operators()[0], || panic!("repeated probe"))
                .unwrap(),
            expected
        );
        assert_eq!(
            statistics.summary_for_scan(&rewritten.operators()[0], || Ok(None)).unwrap(),
            None
        );
        assert!(statistics.take(rewritten.root()).is_none());
        assert!(statistics.take(clone.root()).unwrap().1.is_some());
        assert!(statistics.take(physical.root()).is_none());

        let driver = scan_driver(&plan, &resolver).with_physical_plan(&rewritten);
        let scan = &rewritten.operators()[0];
        assert!(driver.summarized_for_scan(scan).unwrap().is_none());
        let mut miss = rewritten.aggregate_statistics(&plan, &resolver, &session).unwrap();
        assert!(!miss.is_exact());
        assert!(miss.summary_for_scan(scan, || panic!("repeated miss")).unwrap().is_none());
        assert!(miss.take(rewritten.root()).unwrap().1.is_none());
    }

    #[test]
    fn legacy_build_context_binds_the_same_statistics_as_the_physical_plan() {
        let store = sample_store();
        let resolver = TestCatalog(&store);
        let plan = Plan::parse(
            "Aggregate #1 groups=[] aggregates=[count_star()::BIGINT]\n  \
             TableScan memory.main.items AS items #0 [id::INTEGER, label::VARCHAR]",
        )
        .unwrap();
        let physical = brew_physical_planner::plan_physical(&plan, plan.root()).unwrap();
        let execution = Execution {
            query_id: 1,
            cancel: &Cancel::new(),
            budget: Budget { memory: &Memory::unlimited(), pool: &Pool::new(1) },
            session: &Session::new(),
        };
        let report = brew_common::metrics::Report::new();
        let settings = Settings::new();
        let context = crate::BuildContext::new(&resolver, execution, &settings, &report);
        let prepared: crate::AggregateStatistics<'_, '_> =
            context.aggregate_statistics(&plan, &physical).unwrap();
        assert!(prepared.is_exact());
        assert_eq!(
            prepared.scan_driver().summarized_for_scan(&physical.operators()[0]).unwrap(),
            Some(vec![Value::BigInt(3)])
        );
    }

    #[test]
    fn scan_driver_reads_metadata_fetches_rows_and_runs_scans() {
        let store = sample_store();
        let resolver = TestCatalog(&store);
        let plan = Plan::parse(
            "Filter (#0.0::INTEGER > 10::INTEGER)::BOOLEAN\n  \
             TableScan memory.main.items AS items #0 [id::INTEGER, label::VARCHAR]",
        )
        .expect("parse plan");
        let scan_node = plan.node(plan.root()).inputs().next().expect("scan child");
        let driver = scan_driver(&plan, &resolver);

        let physical = brew_physical_planner::plan_physical(&plan, plan.root()).unwrap();
        assert!(!driver.walks_siblings());
        assert_eq!(driver.scan_rows(scan_node), Some(3));
        assert!(driver.summarized_for_scan(physical.root()).expect("summary").is_none());
        assert!(driver.top_cutoff_for_scan(scan_node).is_none());

        let table_ref = TableReference {
            catalog: "memory".to_owned(),
            schema: "main".to_owned(),
            table: "items".to_owned(),
        };
        let stats = driver.column_stats(&table_ref, "id", false);
        assert!(stats.exact_frequencies.is_none());

        let fetched = driver
            .fetch_rows(
                &table_ref,
                &[("label", LogicalType::Varchar), ("id", LogicalType::Integer)],
                &[0, 2],
            )
            .expect("fetch rows");
        assert_eq!(fetched.len(), 2);
        assert_eq!(fetched.value_at(0, 0), Value::Varchar("alpha".to_owned()));
        assert_eq!(fetched.value_at(0, 1), Value::Integer(10));
        assert_eq!(fetched.value_at(1, 0), Value::Varchar("gamma".to_owned()));
        assert_eq!(fetched.value_at(1, 1), Value::Integer(30));

        let (sink, reader) = root(BufferId(0), None);
        let cancel = Cancel::new();
        let memory = Memory::unlimited();
        let pool = Pool::new(1);
        let session = Session::default();
        let seams = Settings::new();
        let execution = Execution {
            query_id: 1,
            cancel: &cancel,
            budget: Budget { memory: &memory, pool: &pool },
            session: &session,
        };
        driver
            .run_scan(physical.root(), execution, &seams, Arc::new(sink), None, &[])
            .expect("run scan");
        let chunks = reader.drain().expect("drain");
        let rows: Vec<i32> = chunks
            .iter()
            .flat_map(|chunk| {
                (0..chunk.len()).map(|row| match chunk.value_at(row, 0) {
                    Value::Integer(v) => v,
                    other => panic!("unexpected value: {other}"),
                })
            })
            .collect();
        // `run_scan` uses the immediately-above `Filter` for zone-map pruning only (the caller's
        // pipeline evaluates row-level predicates), so all rows of the surviving chunk arrive.
        assert_eq!(rows, vec![10, 20, 30]);
    }
}
