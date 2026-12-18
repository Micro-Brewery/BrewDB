use super::*;
use brew_exec_compiled::plan::{Rel, lower_physical};
use brew_logical_planner::{ColumnBinding, ColumnExpr, CompareExpr, CompareOp, ExprRef};

const SCANS: &str = "  TableScan memory.main.l AS l #0 [id::INTEGER, v::INTEGER]\n  TableScan memory.main.r AS r #1 [id::INTEGER, v::INTEGER]";

fn tables() -> Result<DatabaseState> {
    brew_storage::persisted::register_default_persisted_store(std::sync::Arc::new(
        brew_storage_cask::CaskStore::new(),
    ));
    let mut db = DatabaseState::new();
    for (name, data) in [("l", [(1, 10), (2, 20), (3, 30)]), ("r", [(1, 20), (2, 30), (4, 10)])] {
        let name = QualifiedName::new("memory", "main", name);
        db.create_table(
            name.clone(),
            vec![Field::new("id", LogicalType::Integer), Field::new("v", LogicalType::Integer)],
        )?;
        let data = data.map(|(id, v)| vec![Value::Integer(id), Value::Integer(v)]);
        db.row_storage_mut(&name).unwrap().rows_mut().append_rows(&data)?;
    }
    Ok(db)
}

fn comparison(plan: &mut Plan, column: u32, op: CompareOp) -> ExprRef {
    let [left, right] = [0, 1].map(|table| {
        plan.add_expression(
            ColumnExpr::new(ColumnBinding::new(table, column)),
            LogicalType::Integer,
        )
    });
    plan.add_expression(CompareExpr { op, left, right }, LogicalType::Boolean)
}

#[test]
fn both_backends_rebind_join_keys_and_residuals() -> Result<()> {
    let db = &tables()?;
    let execution = brew_pipeline::Execution {
        query_id: 1,
        cancel: &Cancel::new(),
        budget: brew_pipeline::Budget { memory: &Memory::unlimited(), pool: &Pool::new(1) },
        session: &Session::new(),
    };
    let seams = &brew_common::seam::Settings::new();
    for (kind, build) in [
        ("INNER", "right"),
        ("INNER", "left"),
        ("SEMI", "right"),
        ("SEMI", "left"),
        ("ANTI", "right"),
        ("ANTI", "left"),
    ] {
        let mut plan = Plan::parse(&format!(
            "Join {kind} on=[(#0.0::INTEGER = #1.0::INTEGER)::BOOLEAN, (#0.1::INTEGER < #1.1::INTEGER)::BOOLEAN] build={build}\n{SCANS}"
        ))?;
        let key = comparison(&mut plan, 1, CompareOp::Equal);
        let greater = comparison(&mut plan, 0, CompareOp::Greater);
        let less = comparison(&mut plan, 0, CompareOp::Less);
        let original = brew_physical_planner::plan_physical(&plan, plan.root())?;
        let rewrite = |residual| {
            original.rewrite(&plan, &mut |node, ctx| {
                if ctx.logical == plan.root() {
                    node.with_new_expressions(&[key, residual], ctx)
                } else {
                    node.with_new_expressions(node.expressions(), ctx)
                }
            })
        };
        let first = rewrite(greater)?;
        let second = rewrite(less)?;
        assert!(!original.has_rewritten_joins());
        assert!(first.has_rewritten_joins() && second.has_rewritten_joins());
        for (physical, column, matched) in [
            (&first, 1, &[2, 3][..]),
            (&original, 0, &[1, 2]),
            (&second, 1, &[1]),
            (&first, 1, &[2, 3]),
        ] {
            let expected: Vec<_> = (1..=3)
                .filter(|id| matched.contains(id) != (kind == "ANTI"))
                .map(Value::Integer)
                .collect();
            let report = brew_common::metrics::Report::new();
            let ctx = brew_exec_vectorized::BuildContext::new(&db, execution, seams, &report);
            let vectorized = brew_exec_vectorized::build_physical(&plan, physical, ctx)?
                .collect(execution.cancel, execution.budget.pool)?;
            let host = brew_physical_planner::scan_driver(&plan, &db).with_physical_plan(physical);
            let ids = |chunks: &[Chunk]| {
                let mut ids = rows(chunks).into_iter().map(|r| r[0].clone()).collect::<Vec<_>>();
                ids.sort_by_key(|v| format!("{v:?}"));
                ids
            };
            assert_eq!(ids(&vectorized), expected, "{kind} build={build}");
            for tier in [Tier::Interp, Tier::Clif, Tier::Direct].into_iter().filter(|t| t.built()) {
                let options = Options { tier, ..Options::default() };
                let compiled =
                    compile_physical(physical, &plan, Some(&host), execution.cancel, options)
                        .expect("compile the rewritten join");
                let result = compiled.run(Under { execution, seams, host: &host })?;
                if tier != Tier::Interp {
                    let report = &result.report;
                    assert!(report.native > 0 && report.fallbacks.is_empty(), "{report}");
                }
                assert_eq!(ids(&result.chunks), expected, "{kind} build={build} {tier}");
            }
            let Rel::Join { keys, residual, .. } = lower_physical(physical, &plan).unwrap() else {
                panic!("expected join")
            };
            assert_eq!(keys[0].0.columns(), [column]);
            assert_eq!(keys[0].1.columns(), [column]);
            assert_eq!(residual[0].columns(), [1 - column, 3 - column]);
        }
    }
    Ok(())
}

#[test]
fn nested_hash_join_preserves_both_ports_after_a_physical_build_swap() -> Result<()> {
    use brew_physical_planner::{BuildSide, Join, PhysicalPlan};

    let db = &tables()?;
    let plan = Plan::parse(concat!(
        "Join INNER on=[(#1.1::INTEGER = #2.1::INTEGER)::BOOLEAN] build=right\n",
        "  Join INNER on=[(#0.0::INTEGER = #1.0::INTEGER)::BOOLEAN] build=left\n",
        "    TableScan memory.main.l AS a #0 [id::INTEGER, v::INTEGER]\n",
        "    TableScan memory.main.r AS b #1 [id::INTEGER, v::INTEGER]\n",
        "  TableScan memory.main.l AS c #2 [id::INTEGER, v::INTEGER]"
    ))?;
    let original = brew_physical_planner::plan_physical(&plan, plan.root())?;
    let mut ops = original.operators().to_vec();
    let root = ops.last_mut().unwrap();
    let mut join = root.node.downcast_ref::<Join>().unwrap().clone();
    join.build = BuildSide::Left;
    root.node = std::sync::Arc::new(join);
    // Two aliases of l with the same provenance but different physical bindings.
    ops[3].logical = ops[0].logical;
    let changed = PhysicalPlan::new(ops, &plan)?;
    let execution = brew_pipeline::Execution {
        query_id: 1,
        cancel: &Cancel::new(),
        budget: brew_pipeline::Budget { memory: &Memory::unlimited(), pool: &Pool::new(1) },
        session: &Session::new(),
    };
    let seams = &brew_common::seam::Settings::new();
    let check = |chunks: &[Chunk]| {
        let mut result = rows(chunks);
        result.sort_by_key(|r| r[0].as_i64());
        assert_eq!(
            result,
            [[1, 10, 1, 20, 2, 20], [2, 20, 2, 30, 3, 30]].map(|r| r.map(Value::Integer).to_vec())
        );
    };
    for (physical, waits) in
        [(&original, &[1, 2][..]), (&changed, &[1][..]), (&original, &[1, 2][..])]
    {
        let report = brew_common::metrics::Report::new();
        let ctx = brew_exec_vectorized::BuildContext::new(&db, execution, seams, &report);
        let query = brew_exec_vectorized::build_physical(&plan, physical, ctx)?;
        check(&query.collect(execution.cancel, execution.budget.pool)?);
        let mut doc = brew_common::metrics::Document::new("");
        report.fill(&mut doc);
        assert_eq!(doc.pipelines.len(), 3);
        assert_eq!(doc.pipelines[0].depends_on, waits);
        assert_eq!(doc.operators.iter().filter(|op| op.kind == "Probe").count(), 2);
        let host = brew_physical_planner::scan_driver(&plan, &db).with_physical_plan(physical);
        for tier in [Tier::Interp, Tier::Clif, Tier::Direct].into_iter().filter(|t| t.built()) {
            let options = Options { tier, ..Options::default() };
            let compiled =
                compile_physical(physical, &plan, Some(&host), execution.cancel, options)
                    .expect("compile nested hash joins");
            let result = compiled.run(Under { execution, seams, host: &host })?;
            if tier != Tier::Interp {
                let report = &result.report;
                assert!(report.native > 0 && report.fallbacks.is_empty(), "{report}");
            }
            check(&result.chunks);
        }
    }
    Ok(())
}

#[test]
fn a_rewritten_join_keeps_the_build_column_it_now_reads_below() -> Result<()> {
    let db = &tables()?;
    let mut plan = Plan::parse(concat!(
        "Project #3 [#0.0::INTEGER AS id]\n",
        "  Join SEMI on=[(#1.0::INTEGER = #2.1::INTEGER)::BOOLEAN]\n",
        "    Join INNER on=[(#0.0::INTEGER = #1.0::INTEGER)::BOOLEAN]\n",
        "      TableScan memory.main.l AS l #0 [id::INTEGER, v::INTEGER]\n",
        "      TableScan memory.main.r AS r #1 [id::INTEGER, v::INTEGER]\n",
        "    TableScan memory.main.l AS other #2 [id::INTEGER, v::INTEGER]",
    ))?;
    let [left, right] = [1, 2].map(|table| {
        plan.add_expression(ColumnExpr::new(ColumnBinding::new(table, 1)), LogicalType::Integer)
    });
    let key = plan
        .add_expression(CompareExpr { op: CompareOp::Equal, left, right }, LogicalType::Boolean);
    let original = brew_physical_planner::plan_physical(&plan, plan.root())?;
    let rewritten = original.rewrite(&plan, &mut |node, ctx| {
        if node
            .downcast_ref::<brew_physical_planner::Join>()
            .is_some_and(|j| j.kind == brew_logical_planner::JoinKind::Semi)
        {
            node.with_new_expressions(&[key], ctx)
        } else {
            node.with_new_expressions(node.expressions(), ctx)
        }
    })?;
    let execution = brew_pipeline::Execution {
        query_id: 1,
        cancel: &Cancel::new(),
        budget: brew_pipeline::Budget { memory: &Memory::unlimited(), pool: &Pool::new(1) },
        session: &Session::new(),
    };
    let seams = brew_common::seam::Settings::new();
    let report = brew_common::metrics::Report::new();
    let ctx = brew_exec_vectorized::BuildContext::new(&db, execution, &seams, &report);
    let chunks = brew_exec_vectorized::build_physical(&plan, &rewritten, ctx)?
        .collect(execution.cancel, execution.budget.pool)?;
    let mut ids = rows(&chunks);
    ids.sort_by_key(|row| format!("{row:?}"));
    assert_eq!(ids, [vec![Value::Integer(1)], vec![Value::Integer(2)]]);
    Ok(())
}

#[test]
fn a_replacement_link_join_cannot_reuse_a_stale_lookup() -> Result<()> {
    let db = &tables()?;
    let mut plan = Plan::parse(&format!(
        "LinkJoin INNER on=[(#0.0::INTEGER = #1.0::INTEGER)::BOOLEAN] key=1::BIGINT\n{SCANS}"
    ))?;
    let key = comparison(&mut plan, 1, CompareOp::Equal);
    let physical = brew_physical_planner::plan_physical(&plan, plan.root())?;
    let rewritten = physical.rewrite(&plan, &mut |node, ctx| {
        if let Some(link) = node.downcast_ref::<brew_physical_planner::LinkJoin>() {
            let mut replacement = link.clone();
            replacement.exprs[0] = key;
            return Ok(std::sync::Arc::new(replacement));
        }
        node.with_new_expressions(node.expressions(), ctx)
    })?;
    let execution = brew_pipeline::Execution {
        query_id: 1,
        cancel: &Cancel::new(),
        budget: brew_pipeline::Budget { memory: &Memory::unlimited(), pool: &Pool::new(1) },
        session: &Session::new(),
    };
    let seams = brew_common::seam::Settings::new();
    let report = brew_common::metrics::Report::new();
    let ctx = brew_exec_vectorized::BuildContext::new(&db, execution, &seams, &report);
    let Err(err) = brew_exec_vectorized::build_physical(&plan, &rewritten, ctx) else {
        panic!("stale lookup accepted")
    };
    assert!(err.message().contains("LinkJoin lookup requires replanning"), "{err}");
    Ok(())
}

#[test]
fn rewritten_outer_mark_and_loop_joins_match_a_fresh_plan() -> Result<()> {
    let db = &tables()?;
    let cancel = Cancel::new();
    let pool = Pool::new(1);
    let execution = brew_pipeline::Execution {
        query_id: 1,
        cancel: &cancel,
        budget: brew_pipeline::Budget { memory: &Memory::unlimited(), pool: &pool },
        session: &Session::new(),
    };
    let seams = brew_common::seam::Settings::new();
    for (kind, op, symbol) in [
        ("LEFT", CompareOp::Equal, "="),
        ("FULL", CompareOp::Equal, "="),
        ("MARK", CompareOp::Equal, "="),
        ("INNER", CompareOp::Less, "<"),
    ] {
        let scans = if kind == "MARK" {
            "  TableScan memory.main.l AS l #0 [id::INTEGER, v::INTEGER]\n  Project #1 [#2.0::INTEGER AS id, #2.1::INTEGER AS v, TRUE::BOOLEAN AS mark]\n    TableScan memory.main.r AS r #2 [id::INTEGER, v::INTEGER]"
        } else {
            SCANS
        };
        let parse = |column: u32, symbol: &str| {
            Plan::parse(&format!(
                "Join {kind} on=[(#0.{column}::INTEGER {symbol} #1.{column}::INTEGER)::BOOLEAN]\n{scans}"
            ))
        };
        let mut plan = parse(0, "=")?;
        let reference = parse(1, symbol)?;
        let condition = comparison(&mut plan, 1, op);
        let physical = brew_physical_planner::plan_physical(&plan, plan.root())?;
        let rewritten = physical.rewrite(&plan, &mut |node, ctx| {
            if ctx.logical == plan.root() {
                node.with_new_expressions(&[condition], ctx)
            } else {
                node.with_new_expressions(node.expressions(), ctx)
            }
        })?;
        let report = brew_common::metrics::Report::new();
        let ctx = brew_exec_vectorized::BuildContext::new(&db, execution, &seams, &report);
        let actual = brew_exec_vectorized::build_physical(&plan, &rewritten, ctx)?
            .collect(&cancel, &pool)?;
        let expected = brew_exec_vectorized::build(&reference, &db)?.collect(&cancel, &pool)?;
        let sorted = |chunks: &[Chunk]| {
            let mut result = rows(chunks);
            result.sort_by_key(|row| format!("{row:?}"));
            result
        };
        assert_eq!(sorted(&actual), sorted(&expected), "{kind}");
        assert!(lower_physical(&rewritten, &plan).is_err());
    }
    Ok(())
}
