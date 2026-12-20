//! Cask-backed regression tests for physical join rewrites.
use super::*;
use brew_engine::Database;
use brew_logical_planner::{ColumnBinding, ColumnExpr, CompareExpr, CompareOp, ExprRef};
use brew_physical_planner::{PhysicalPlan, ScanDriver, plan_physical, scan_driver};
use brew_storage::engine::{TableResolver, TableStorage};
use brew_storage_cask::{CaskTable, Catalog};
use std::sync::Arc;

#[derive(Debug)]
struct Tables {
    customer: CaskTable,
    orders: CaskTable,
}
impl<'a> TableResolver<'a> for &'a Tables {
    fn resolve_table(&self, _: &str, _: &str, name: &str) -> Result<&'a dyn TableStorage> {
        Ok(match name {
            "customer" => &self.customer,
            "orders" => &self.orders,
            _ => panic!("missing {name}"),
        })
    }
    fn share(&self) -> Arc<dyn TableResolver<'a> + 'a> {
        Arc::new(*self)
    }
}

fn fixture(label: &str, test: impl FnOnce(&Tables) -> Result<()>) -> Result<()> {
    brew_storage::persisted::register_default_persisted_store(Arc::new(
        brew_storage_cask::CaskStore::new(),
    ));
    let path =
        std::env::temp_dir().join(format!("brew-graph-{}-{label}.brewdb", std::process::id()));
    let path = path.to_str().unwrap();
    {
        let db = Database::open(path)?;
        db.execute("SET threads=1")?;
        db.execute("CREATE TABLE customer (c INTEGER)")?;
        db.execute("CREATE TABLE orders (id INTEGER, c INTEGER)")?;
        db.execute("INSERT INTO customer SELECT i FROM range(1,3001) r(i)")?;
        db.execute("INSERT INTO orders SELECT i, 1 + i // 7 FROM range(21000) r(i)")?;
        db.execute("SET graph_links='orders(c) -> customer(c)'")?;
        db.execute("CHECKPOINT")?;
    }
    let catalog = Catalog::open(path)?;
    let get = |name: &str| {
        CaskTable::from_persisted(
            "memory",
            "main",
            name,
            Arc::new(catalog.table(name)?),
            vec![],
            vec![],
        )
    };
    let result = test(&Tables { customer: get("customer")?, orders: get("orders")? });
    std::fs::remove_file(path).unwrap();
    result
}

fn check(
    db: &Tables,
    plan: &Plan,
    physical: &PhysicalPlan,
    walks: usize,
    probes: usize,
    keep: impl Fn(i32) -> bool,
) -> Result<()> {
    execute(db, plan, physical, walks, probes, keep).map(drop)
}

fn execute(
    db: &Tables,
    plan: &Plan,
    physical: &PhysicalPlan,
    walks: usize,
    probes: usize,
    keep: impl Fn(i32) -> bool,
) -> Result<bool> {
    let execution = brew_pipeline::Execution {
        query_id: 1,
        cancel: &Cancel::new(),
        budget: brew_pipeline::Budget { memory: &Memory::unlimited(), pool: &Pool::new(4) },
        session: &Session::new(),
    };
    let seams = &brew_common::seam::Settings::new();
    let report = brew_common::metrics::Report::new();
    let ctx = brew_exec_vectorized::BuildContext::new(&db, execution, seams, &report);
    let chunks = brew_exec_vectorized::build_physical(plan, physical, ctx)?
        .collect(execution.cancel, execution.budget.pool)?;
    let expected: Vec<_> = (0..21000).filter(|&i| keep(i)).collect();
    let verify = |chunks: &[Chunk]| {
        let mut ids: Vec<_> = rows(chunks)
            .into_iter()
            .map(|row| match row[0] {
                Value::Integer(id) => id,
                _ => panic!("missing id"),
            })
            .collect();
        ids.sort_unstable();
        assert_eq!(ids.len(), expected.len());
        assert!(ids == expected);
    };
    verify(&chunks);
    let mut doc = brew_common::metrics::Document::new("");
    report.fill(&mut doc);
    let count = |kind: &str| doc.operators.iter().filter(|op| op.kind == kind).count();
    assert_eq!((count("Siblings"), count("Probe")), (walks, probes));
    let graph = physical.execution_topology_with_joins(plan, false)?.0.unwrap();
    if walks == 0 {
        assert_eq!(doc.pipelines.len(), graph.dependencies().len());
    } else {
        assert_eq!(doc.pipelines.len(), brew_logical_planner::Shape::of(plan).pipelines());
    }
    let reduced = doc.operators.iter().any(|op| op.reduced.is_some());
    if walks > 0 || reduced {
        // The same plan must keep its result without walks or exact row sets.
        let mut session = Session::new();
        let mut rules = session.rules();
        rules.set(brew_common::Rule::GraphReduction, false);
        session.set_rules(rules);
        let ordinary = brew_common::metrics::Report::new();
        let ctx = brew_exec_vectorized::BuildContext::new(
            &db,
            brew_pipeline::Execution { session: &session, ..execution },
            seams,
            &ordinary,
        );
        let query = brew_exec_vectorized::build_physical(plan, physical, ctx)?;
        assert_eq!(query.pipelines(), graph.dependencies().len());
        verify(&query.collect(execution.cancel, execution.budget.pool)?);
        let mut metrics = brew_common::metrics::Document::new("");
        ordinary.fill(&mut metrics);
        assert_eq!(metrics.pipelines.len(), graph.dependencies().len());
        assert!(!metrics.operators.iter().any(|op| op.kind == "Siblings" || op.reduced.is_some()));
    }
    let legacy = scan_driver(plan, &db);
    let host = legacy.with_physical_plan(physical);
    assert_eq!(host.walks_siblings(), walks > 0);
    for driver in [&legacy, &host] {
        let tier = if Tier::Direct.built() { Tier::Direct } else { Tier::Interp };
        let options = Options { tier, walks: true, ..Options::default() };
        let compiled = compile_physical(physical, plan, Some(driver), execution.cancel, options);
        let compiled = if walks > 0 {
            assert_eq!(compiled.err().unwrap().what, "Siblings");
            // Separately force ordinary probes and check generated code and results.
            compile_physical(
                physical,
                plan,
                Some(driver),
                execution.cancel,
                Options { tier, walks: false, ..Options::default() },
            )
        } else {
            compiled
        };
        let result = compiled.unwrap().run(Under { execution, seams, host: driver })?;
        if tier == Tier::Direct {
            assert!(result.report.native > 0 && result.report.fallbacks.is_empty());
        }
        verify(&result.chunks);
    }
    Ok(reduced)
}

fn condition(plan: &mut Plan, tables: [u32; 2], column: u32, op: CompareOp) -> ExprRef {
    let [left, right] = tables.map(|t| {
        plan.add_expression(ColumnExpr::new(ColumnBinding::new(t, column)), LogicalType::Integer)
    });
    plan.add_expression(CompareExpr { op, left, right }, LogicalType::Boolean)
}

fn replace(
    plan: &Plan,
    original: &PhysicalPlan,
    old: ExprRef,
    new: ExprRef,
) -> Result<PhysicalPlan> {
    original.rewrite(plan, &mut |op, ctx| {
        let roots =
            op.expressions().iter().map(|&r| if r == old { new } else { r }).collect::<Vec<_>>();
        op.with_new_expressions(&roots, ctx)
    })
}

const SEMI: &str = "Join SEMI on=[(#0.1::INTEGER = #1.1::INTEGER)::BOOLEAN, (#0.0::INTEGER < #1.0::INTEGER)::BOOLEAN]";
const LEFT: &str = "TableScan memory.main.orders AS l #0 [id::INTEGER, c::INTEGER]";
const RIGHT: &str = "TableScan memory.main.orders AS r #1 [id::INTEGER, c::INTEGER]";

#[test]
fn swapped_key_and_nested_walks() -> Result<()> {
    fixture("nested", |db| {
        let mut plan = Plan::parse(&format!(
            "Join ANTI on=[(#0.1::INTEGER = #2.1::INTEGER)::BOOLEAN, (#0.0::INTEGER > #2.0::INTEGER)::BOOLEAN]\n  {SEMI}\n    {LEFT}\n    {RIGHT}\n  TableScan memory.main.orders AS z #2 [id::INTEGER, c::INTEGER]"
        ))?;
        let swapped = condition(&mut plan, [1, 0], 1, CompareOp::Equal);
        let inner = condition(&mut plan, [0, 1], 0, CompareOp::Equal);
        let outer = condition(&mut plan, [0, 2], 0, CompareOp::Equal);
        let original = plan_physical(&plan, plan.root())?;
        let first = original.operators()[2].node.expressions()[0];
        let last = original.root().node.expressions()[0];
        let equivalent = replace(&plan, &original, first, swapped)?;
        let changed = replace(&plan, &original, first, inner)?;
        let both = replace(&plan, &changed, last, outer)?;
        let other = replace(&plan, &original, last, outer)?;
        check(db, &plan, &original, 1, 0, |i| i % 7 == 0)?;
        check(db, &plan, &equivalent, 1, 0, |i| i % 7 == 0)?;
        check(db, &plan, &changed, 1, 1, |_| false)?;
        check(db, &plan, &other, 1, 1, |i| i % 7 != 6)?;
        check(db, &plan, &both, 0, 2, |_| false)?;
        check(db, &plan, &original, 1, 0, |i| i % 7 == 0)
    })
}

#[test]
fn independent_walk_survives_other_branch_rewrite() -> Result<()> {
    fixture("branches", |db| {
        let mut plan = Plan::parse(&format!(
            "Join INNER on=[(#0.0::INTEGER = #2.0::INTEGER)::BOOLEAN]\n  {SEMI}\n    {LEFT}\n    {RIGHT}\n  Join ANTI on=[(#2.1::INTEGER = #3.1::INTEGER)::BOOLEAN, (#2.0::INTEGER < #3.0::INTEGER)::BOOLEAN]\n    TableScan memory.main.orders AS x #2 [id::INTEGER, c::INTEGER]\n    TableScan memory.main.orders AS y #3 [id::INTEGER, c::INTEGER]"
        ))?;
        let key = condition(&mut plan, [2, 3], 0, CompareOp::Equal);
        let original = plan_physical(&plan, plan.root())?;
        let changed =
            replace(&plan, &original, original.operators()[5].node.expressions()[0], key)?;
        let dependencies = changed.join_dependencies(&plan);
        assert!(dependencies[2].original_relation());
        assert!(!dependencies[5].original_relation() && !dependencies[6].original_relation());
        assert!(!dependencies[..3].iter().any(|d| d.preserve_columns()));
        check(db, &plan, &original, 2, 1, |_| false)?;
        check(db, &plan, &changed, 1, 2, |i| i % 7 != 6)?;
        check(db, &plan, &original, 2, 1, |_| false)
    })
}

#[test]
fn a_walk_must_not_skip_a_changed_scan_predicate() -> Result<()> {
    fixture("predicate", |db| {
        let mut plan = Plan::parse(&format!(
            "{SEMI}\n  {LEFT}\n  Filter (#1.1::INTEGER > 2000::INTEGER)::BOOLEAN\n    {RIGHT}"
        ))?;
        let never = condition(&mut plan, [1, 1], 0, CompareOp::Less);
        let original = plan_physical(&plan, plan.root())?;
        let changed =
            replace(&plan, &original, original.operators()[1].node.expressions()[0], never)?;
        check(db, &plan, &original, 1, 0, |i| i >= 14000 && i % 7 != 6)?;
        check(db, &plan, &changed, 0, 1, |_| false)?;
        check(db, &plan, &original, 1, 0, |i| i >= 14000 && i % 7 != 6)
    })
}

#[test]
fn changed_key_reads_a_pushed_filter_column() -> Result<()> {
    fixture("columns", |db| {
        let mut plan = Plan::parse(&format!(
            "Project #2 [#0.0::INTEGER AS id]\n  Join SEMI on=[(#0.0::INTEGER = #1.0::INTEGER)::BOOLEAN]\n    {LEFT}\n    Filter (#1.1::INTEGER > 2000::INTEGER)::BOOLEAN\n      {RIGHT}"
        ))?;
        let [left, right] = [0, 1].map(|t| {
            plan.add_expression(ColumnExpr::new(ColumnBinding::new(t, t)), LogicalType::Integer)
        });
        let key = plan.add_expression(
            CompareExpr { op: CompareOp::Equal, left, right },
            LogicalType::Boolean,
        );
        let original = plan_physical(&plan, plan.root())?;
        let changed =
            replace(&plan, &original, original.operators()[2].node.expressions()[0], key)?;
        assert!(changed.join_dependencies(&plan)[1].preserve_columns());
        check(db, &plan, &original, 0, 1, |i| i >= 14000)?;
        check(db, &plan, &changed, 0, 1, |i| (2001..=3000).contains(&i))?;
        check(db, &plan, &original, 0, 1, |i| i >= 14000)
    })
}

#[test]
fn feedback_follows_the_current_projection() -> Result<()> {
    fixture("feedback", |db| {
        let mut plan = Plan::parse(&format!(
            "Join SEMI on=[(#2.1::INTEGER = #1.0::INTEGER)::BOOLEAN]\n  Project #2 [#0.0::INTEGER AS id, #0.0::INTEGER AS k]\n    {LEFT}\n  Filter (#1.0::INTEGER > 2000::INTEGER)::BOOLEAN\n    TableScan memory.main.customer AS r #1 [c::INTEGER]"
        ))?;
        let column =
            plan.add_expression(ColumnExpr::new(ColumnBinding::new(0, 1)), LogicalType::Integer);
        let original = plan_physical(&plan, plan.root())?;
        let changed = original.rewrite(&plan, &mut |op, ctx| {
            let mut roots = op.expressions().to_vec();
            if op.downcast_ref::<brew_physical_planner::Project>().is_some() {
                roots[1] = column;
            }
            op.with_new_expressions(&roots, ctx)
        })?;
        check(db, &plan, &original, 0, 1, |i| (2001..=3000).contains(&i))?;
        check(db, &plan, &changed, 0, 1, |i| i >= 14000)
    })
}

#[test]
fn changed_residual_and_null_safe_equality_invalidate_the_walk() -> Result<()> {
    fixture("residual", |db| {
        let mut plan = Plan::parse(&format!("{SEMI}\n  {LEFT}\n  {RIGHT}"))?;
        let greater = condition(&mut plan, [0, 1], 0, CompareOp::Greater);
        let null_safe = condition(&mut plan, [1, 0], 1, CompareOp::NotDistinctFrom);
        let original = plan_physical(&plan, plan.root())?;
        let roots = original.root().node.expressions();
        let changed = replace(&plan, &original, roots[1], greater)?;
        let distinct = replace(&plan, &original, roots[0], null_safe)?;
        check(db, &plan, &changed, 0, 1, |i| i % 7 != 0)?;
        let host = scan_driver(&plan, &db).with_physical_plan(&distinct);
        assert!(!host.walks_siblings());
        let refusal = compile_physical(
            &distinct,
            &plan,
            Some(&host),
            &Cancel::new(),
            Options { walks: true, ..Options::default() },
        )
        .err()
        .unwrap();
        assert_ne!(refusal.what, "Siblings");
        Ok(())
    })
}

#[test]
fn exact_reduction_requires_the_current_key_and_relations() -> Result<()> {
    fixture("exact", |db| {
        let mut plan = Plan::parse(&format!(
            "Join SEMI on=[(#0.1::INTEGER = #1.0::INTEGER)::BOOLEAN]\n  {LEFT}\n  Filter (#1.0::INTEGER > 2998::INTEGER)::BOOLEAN\n    TableScan memory.main.customer AS r #1 [c::INTEGER]"
        ))?;
        let [left, right] = [1, 0].map(|t| {
            plan.add_expression(ColumnExpr::new(ColumnBinding::new(t, 1 - t)), LogicalType::Integer)
        });
        let swapped = plan.add_expression(
            CompareExpr { op: CompareOp::Equal, left, right },
            LogicalType::Boolean,
        );
        let key = condition(&mut plan, [0, 1], 0, CompareOp::Equal);
        let original = plan_physical(&plan, plan.root())?;
        let root = original.root().node.expressions()[0];
        let equivalent = replace(&plan, &original, root, swapped)?;
        let changed = replace(&plan, &original, root, key)?;
        assert!(execute(db, &plan, &original, 0, 1, |i| i >= 20986)?);
        assert!(execute(db, &plan, &equivalent, 0, 1, |i| i >= 20986)?);
        assert!(!execute(db, &plan, &changed, 0, 1, |i| (2999..=3000).contains(&i))?);
        Ok(())
    })
}
