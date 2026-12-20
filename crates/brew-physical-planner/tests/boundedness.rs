use std::sync::Arc;

use brew_common::{Field, LogicalType, Result};
use brew_logical_planner::{InsertTarget, Plan};
use brew_physical_planner::{
    Boundedness::{Finite, Unknown},
    PhysicalOperator, PhysicalPlan, TableScan, Values, plan_physical,
};
use brew_storage::engine::{TableStorage, TxnContext, TxnId};
use brew_storage::memory_engine::MemoryTableStorage;
use brew_storage::table_scanner::ScanRequest;

#[test]
fn a_table_function_depends_on_its_physical_source() -> Result<()> {
    let mut plan = Plan::parse("TableFunction range args=[2::INTEGER] #0 [range::BIGINT]")?;
    let series = plan_physical(&plan, plan.root())?;
    let storage = Arc::new(MemoryTableStorage::new(series.root().output().fields().to_vec()));
    // Same function spelling, but now a storage implementation owns iteration.
    plan.bind_table_function(0, brew_expr::function::FunctionId::allocate()?, storage);
    let bound = plan_physical(&plan, plan.root())?;
    assert_eq!(bound.root().node.properties().boundedness, Unknown);
    assert_eq!(series.root().node.properties().boundedness, Finite);
    Ok(())
}

#[test]
fn scanner_estimates_and_pushdown_do_not_prove_completion() -> Result<()> {
    let storage = MemoryTableStorage::new(vec![Field::new("x", LogicalType::Integer)]);
    let request = ScanRequest { limit: Some(1), ..Default::default() };
    let source = storage.create_scanner(&TxnContext::read_only(TxnId(0), 0), &request)?;
    assert!(source.capabilities().limit_pushdown);
    let scan = TableScan::from_scanner(source.clone(), 0)?;
    assert_eq!(scan.properties().boundedness, Unknown);
    let hints = source.prepare(&Default::default())?;
    assert_eq!(hints.estimated_rows, Some(0));
    assert_eq!(scan.properties().boundedness, Unknown);
    Ok(())
}

#[test]
fn replacing_a_finite_input_updates_blocking_and_streaming_parents() -> Result<()> {
    for (option, expected) in
        [("", Finite), (" analyze", Unknown), (" pg(format=json, analyze)", Unknown)]
    {
        let parse = |source: &str| {
            Plan::parse(&format!(
                "Explain #2{option}\n  Limit 1 offset 0\n    Aggregate #1 groups=[] aggregates=[count_star()::BIGINT]\n      {source}"
            ))
        };
        let catalog = parse("TableScan memory.main.t AS t #0 [x::INTEGER]")?;
        let planned = plan_physical(&catalog, catalog.root())?;
        let plan = parse("Values #0 [x::INTEGER] rows=[[1::INTEGER]]")?;
        let original = plan_physical(&plan, plan.root())?;
        let changed = original.rewrite(&plan, &mut |node, ctx| {
            if node.downcast_ref::<Values>().is_some() {
                return Ok(planned.operators()[0].node.clone());
            }
            node.with_new_expressions(node.expressions(), ctx)
        })?;
        let again = changed.rebuild(&plan, &mut |step| step.keep())?;
        for candidate in [&planned, &changed, &again] {
            assert_eq!(
                candidate
                    .operators()
                    .iter()
                    .map(|op| op.node.properties().boundedness)
                    .collect::<Vec<_>>(),
                [Unknown, Unknown, Unknown, expected],
                "{option}"
            );
        }
        if expected == Unknown {
            let mut stale = changed.operators().to_vec();
            *stale.last_mut().unwrap() = original.root().clone();
            assert!(PhysicalPlan::new(stale, &plan).is_err());
        }
        original.validate(&plan)?;
        assert!(original.operators().iter().all(|op| op.node.properties().boundedness == Finite));
    }
    Ok(())
}

#[test]
fn a_row_cap_does_not_prove_recursive_termination() -> Result<()> {
    let plan = Plan::parse(concat!(
        "Limit 1 offset 0\n",
        "  RecursiveCte c @0 @1 ALL WANTED 1 #2 [x::INTEGER]\n",
        "    Values #0 [x::INTEGER] rows=[[1::INTEGER]]\n",
        "    Limit 0 offset 0\n",
        "      CteScan c @0 #1 [x::INTEGER]"
    ))?;
    let physical = plan_physical(&plan, plan.root())?;
    let rebuilt = physical.rebuild(&plan, &mut |step| step.keep())?;
    assert_eq!(rebuilt.root().node.properties().boundedness, Unknown);
    Ok(())
}

#[test]
fn an_insert_count_requires_consuming_the_source() -> Result<()> {
    let mut plan = Plan::parse("TableScan memory.main.t AS t #0 [x::INTEGER]")?;
    plan.insert_into(
        InsertTarget {
            name: brew_catalog::QualifiedName::new("memory", "main", "dst"),
            fields: Arc::from([Field::new("x", LogicalType::Integer)]),
            oid: 1,
        },
        None,
    );
    let physical = plan_physical(&plan, plan.root())?;
    assert_eq!(physical.root().node.properties().boundedness, Unknown);
    Ok(())
}
