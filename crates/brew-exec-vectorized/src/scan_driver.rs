//! Compatibility exports for callers that constructed a scan driver through this backend.
pub use brew_physical_planner::scan_driver::scan_driver;
/// Shared driver with a common lifetime for the plan and its table view.
pub type VectorizedScanDriver<'a> = brew_physical_planner::PhysicalScanDriver<'a, 'a>;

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
                .summary_for_scan(clone.input_id(clone.root_id(), 0).unwrap(), || panic!(
                    "repeated probe"
                ))
                .unwrap(),
            expected
        );
        assert_eq!(
            statistics
                .summary_for_scan(rewritten.input_id(rewritten.root_id(), 0).unwrap(), || Ok(None))
                .unwrap(),
            None
        );
        // A different plan can hold exactly the same operator Arcs and origins.
        let separate =
            brew_physical_planner::PhysicalPlan::new(physical.operators().to_vec(), &plan).unwrap();
        assert!(statistics.take(separate.root_id()).is_none());
        assert!(
            statistics
                .summary_for_scan(separate.input_id(separate.root_id(), 0).unwrap(), || Ok(None))
                .unwrap()
                .is_none()
        );
        assert!(
            separate.resolve_aggregate(&plan, &resolver, &session, physical.root_id()).is_err()
        );
        assert!(statistics.take(rewritten.root_id()).is_none());
        assert!(statistics.take(clone.root_id()).unwrap().1.is_some());
        assert!(statistics.take(physical.root_id()).is_none());

        let driver = scan_driver(&plan, &resolver).with_physical_plan(&rewritten);
        let scan = &rewritten.operators()[0];
        assert!(driver.summarized_for_scan(scan).unwrap().is_none());
        let mut miss = rewritten.aggregate_statistics(&plan, &resolver, &session).unwrap();
        assert!(!miss.is_exact());
        assert!(
            miss.summary_for_scan(rewritten.input_id(rewritten.root_id(), 0).unwrap(), || panic!(
                "repeated miss"
            ))
            .unwrap()
            .is_none()
        );
        assert!(miss.take(rewritten.root_id()).unwrap().1.is_none());
    }

    #[test]
    fn physical_scan_driver_and_statistics_agree_on_a_scalar_count() {
        let store = sample_store();
        let resolver = TestCatalog(&store);
        let plan = Plan::parse(
            "Aggregate #1 groups=[] aggregates=[count_star()::BIGINT]\n  \
             TableScan memory.main.items AS items #0 [id::INTEGER, label::VARCHAR]",
        )
        .unwrap();
        let physical = brew_physical_planner::plan_physical(&plan, plan.root()).unwrap();
        let statistics = physical.aggregate_statistics(&plan, &resolver, &Session::new()).unwrap();
        assert!(statistics.is_exact());
        let driver = scan_driver(&plan, &resolver).with_physical_plan(&physical);
        let scan = &physical.operators()[0];
        let expected = Some(vec![Value::BigInt(3)]);
        assert_eq!(
            statistics
                .summary_for_scan(physical.input_id(physical.root_id(), 0).unwrap(), || panic!(
                    "unexpected miss"
                ))
                .unwrap(),
            expected
        );
        assert_eq!(driver.summarized_for_scan(scan).unwrap(), expected);
    }

    #[test]
    fn ambiguous_scan_origin_cannot_supply_a_cutoff_or_row_count() {
        let store = sample_store();
        let resolver = TestCatalog(&store);
        let plan = Plan::parse(concat!(
            "SetOp UNION ALL #2\n",
            "  TopN 1 offset 0 [#0.0::INTEGER ASC NULLS LAST]\n",
            "    TableScan memory.main.items AS items #0 [id::INTEGER,label::VARCHAR]\n",
            "  TableScan memory.main.items AS items #1 [id::INTEGER,label::VARCHAR]"
        ))
        .unwrap();
        let physical = brew_physical_planner::plan_physical(&plan, plan.root()).unwrap();
        let driver = scan_driver(&plan, &resolver).with_physical_plan(&physical);
        let origin = physical.operators()[0].logical;
        assert_eq!(driver.scan_rows(origin), Some(3));
        assert!(driver.top_cutoff_for_scan(origin).is_some());
        let mut operators = physical.operators().to_vec();
        operators[2] = operators[0].clone();
        let repeated = brew_physical_planner::PhysicalPlan::new(operators, &plan).unwrap();
        let driver = scan_driver(&plan, &resolver).with_physical_plan(&repeated);
        assert_eq!(driver.scan_rows(origin), None);
        assert!(driver.top_cutoff_for_scan(origin).is_none());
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
