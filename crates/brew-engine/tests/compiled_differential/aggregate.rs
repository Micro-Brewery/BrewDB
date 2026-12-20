use super::*;
use brew_exec_compiled::plan::{Rel, lower_physical};
use brew_logical_planner::{AggregateExpr, ColumnBinding, ColumnExpr};
use brew_physical_planner::{Aggregate, Filter, PhysicalPlan, plan_physical, scan_driver};
use std::sync::Arc;

fn data() -> Result<DatabaseState> {
    brew_storage::persisted::register_default_persisted_store(Arc::new(
        brew_storage_cask::CaskStore::new(),
    ));
    let mut db = DatabaseState::new();
    let name = QualifiedName::new("memory", "main", "pairs");
    db.create_table(
        name.clone(),
        vec![Field::new("id", LogicalType::Integer), Field::new("v", LogicalType::Integer)],
    )?;
    let values = [(1, 10), (2, 20), (3, 10), (4, 20)]
        .map(|(id, v)| vec![Value::Integer(id), Value::Integer(v)]);
    db.row_storage_mut(&name).unwrap().rows_mut().append_rows(&values)?;
    Ok(db)
}

fn check(plan: &Plan, physical: &PhysicalPlan, expected: &[(i32, i32)]) -> Result<()> {
    let db = &data()?;
    let execution = brew_pipeline::Execution {
        query_id: 1,
        cancel: &Cancel::new(),
        budget: brew_pipeline::Budget { memory: &Memory::unlimited(), pool: &Pool::new(1) },
        session: &Session::new(),
    };
    let seams = &brew_common::seam::Settings::new();
    let check_rows = |chunks: &[Chunk]| {
        let mut actual = rows(chunks);
        actual.sort_by_key(|row| format!("{row:?}"));
        let expected: Vec<_> = expected
            .iter()
            .map(|&(key, value)| vec![Value::Integer(key), Value::Integer(value)])
            .collect();
        assert_eq!(actual, expected);
    };
    let report = brew_common::metrics::Report::new();
    let ctx = brew_exec_vectorized::BuildContext::new(&db, execution, seams, &report);
    let result = brew_exec_vectorized::build_physical(plan, physical, ctx)?
        .collect(execution.cancel, execution.budget.pool)?;
    check_rows(&result);
    let host = scan_driver(plan, &db).with_physical_plan(physical);
    for tier in [Tier::Interp, Tier::Clif, Tier::Direct].into_iter().filter(|t| t.built()) {
        let compiled = compile_physical(
            physical,
            plan,
            Some(&host),
            execution.cancel,
            Options { tier, ..Options::default() },
        )
        .expect("compile aggregate");
        let result = compiled.run(Under { execution, seams, host: &host })?;
        if tier != Tier::Interp {
            assert!(result.report.native > 0 && result.report.fallbacks.is_empty());
        }
        check_rows(&result.chunks);
    }
    Ok(())
}

#[test]
fn only_the_filter_feeding_the_aggregate_can_leave_rows_marked() -> Result<()> {
    for input in [
        concat!(
            "    Project #1 [#0.0::INTEGER AS id, #0.1::INTEGER AS v]\n",
            "      Filter (#0.0::INTEGER > 1::INTEGER)::BOOLEAN\n",
        ),
        concat!(
            "    Filter (#1.0::INTEGER > 1::INTEGER)::BOOLEAN\n",
            "      Project #1 [#0.0::INTEGER AS id, #0.1::INTEGER AS v]\n",
        ),
    ] {
        let plan = Plan::parse(&format!(
            "Aggregate #2 groups=[#1.0::INTEGER] aggregates=[min(#1.1::INTEGER)::INTEGER]\n  Filter (#1.0::INTEGER < 4::INTEGER)::BOOLEAN\n{input}        TableScan memory.main.pairs AS t #0 [id::INTEGER, v::INTEGER]"
        ))?;
        let original = plan_physical(&plan, plan.root())?;
        // Two physical predicates share an origin. The inner one keeps 3/4 rows,
        // but its consumer is a projection or another filter, never the aggregate.
        let mut operators = original.operators().to_vec();
        let inner = operators
            .iter()
            .find(|op| {
                op.node.fused_predicate().is_some() || op.node.downcast_ref::<Filter>().is_some()
            })
            .unwrap()
            .logical_output();
        let aggregate = original.root().node.downcast_ref::<Aggregate>().unwrap();
        operators[aggregate.input].logical = inner;
        let changed = PhysicalPlan::new(operators, &plan)?;
        let expected = [(2, 20), (3, 10)];
        check(&plan, &changed, &expected)?;
        check(&plan, &original, &expected)?;
    }
    Ok(())
}

#[test]
fn aggregate_marks_do_not_reach_either_join_port() -> Result<()> {
    let plan = Plan::parse(concat!(
        "Aggregate #4 groups=[#1.0::INTEGER] aggregates=[min(#3.1::INTEGER)::INTEGER]\n",
        "  Filter (#1.0::INTEGER > 0::INTEGER)::BOOLEAN\n",
        "    Join INNER on=[(#1.0::INTEGER = #3.0::INTEGER)::BOOLEAN] build=right\n",
        "      Filter (#1.0::INTEGER > 1::INTEGER)::BOOLEAN\n",
        "        Project #1 [#0.0::INTEGER AS id]\n",
        "          TableScan memory.main.pairs AS l #0 [id::INTEGER, v::INTEGER]\n",
        "      Filter (#3.0::INTEGER < 4::INTEGER)::BOOLEAN\n",
        "        Project #3 [#2.0::INTEGER AS id, #2.1::INTEGER AS v]\n",
        "          TableScan memory.main.pairs AS r #2 [id::INTEGER, v::INTEGER]"
    ))?;
    let original = plan_physical(&plan, plan.root())?;
    let mut operators = original.operators().to_vec();
    let origin = original.operator(original.input_id(original.root_id(), 0)?)?.logical;
    for op in &mut operators {
        if op.node.downcast_ref::<Filter>().is_some() {
            op.logical = origin;
        }
    }
    let changed = PhysicalPlan::new(operators, &plan)?;
    check(&plan, &changed, &[(2, 20), (3, 10)])
}

#[test]
fn rewritten_aggregate_keeps_the_join_build_column_for_its_new_argument() -> Result<()> {
    let mut plan = Plan::parse(concat!(
        "Aggregate #2 groups=[#0.0::INTEGER] aggregates=[min(#0.0::INTEGER)::INTEGER]\n",
        "  Join INNER on=[(#0.0::INTEGER = #1.0::INTEGER)::BOOLEAN] build=right\n",
        "    TableScan memory.main.pairs AS l #0 [id::INTEGER, v::INTEGER]\n",
        "    TableScan memory.main.pairs AS r #1 [id::INTEGER, v::INTEGER]"
    ))?;
    let original = plan_physical(&plan, plan.root())?;
    let roots = original.root().node.expressions();
    let min = *plan.expr_as::<AggregateExpr>(roots[1]).unwrap();
    let column =
        plan.add_expression(ColumnExpr::new(ColumnBinding::new(1, 1)), LogicalType::Integer);
    let args = plan.add_expr_list(&[column]);
    let replacement = plan.add_expression(AggregateExpr { args, ..min }, LogicalType::Integer);
    let changed = original.rewrite(&plan, &mut |node, ctx| {
        if ctx.logical == plan.root() {
            node.with_new_expressions(&[roots[0], replacement], ctx)
        } else {
            node.with_new_expressions(node.expressions(), ctx)
        }
    })?;
    check(&plan, &changed, &[(1, 10), (2, 20), (3, 10), (4, 20)])?;
    check(&plan, &original, &[(1, 1), (2, 2), (3, 3), (4, 4)])
}

#[test]
fn rewritten_aggregate_drops_logical_key_ranges_and_run_order() -> Result<()> {
    for grouped in [false, true] {
        let mut plan = Plan::parse(
            "Aggregate #1 groups=[#0.0::INTEGER] aggregates=[min(#0.0::INTEGER)::INTEGER]\n  TableScan memory.main.pairs AS t #0 [id::INTEGER, v::INTEGER]",
        )?;
        if grouped {
            plan.cluster_grouped(1);
        } else {
            plan.cluster(1);
        }
        plan.presize(1, 4);
        plan.densify(1, 1, 4);
        plan.bound_key(1, 1, 4);
        let key =
            plan.add_expression(ColumnExpr::new(ColumnBinding::new(0, 1)), LogicalType::Integer);
        let original = plan_physical(&plan, plan.root())?;
        for direct in [false, true] {
            let changed = original.rewrite(&plan, &mut |node, ctx| {
                if let Some(aggregate) = node.downcast_ref::<Aggregate>() {
                    if direct {
                        let mut replacement = aggregate.clone();
                        replacement.exprs[0] = key;
                        return Ok(Arc::new(replacement));
                    }
                    return node.with_new_expressions(&[key, node.expressions()[1]], ctx);
                }
                node.with_new_expressions(node.expressions(), ctx)
            })?;
            let Rel::Aggregate { runs, .. } = lower_physical(&changed, &plan).unwrap() else {
                panic!("aggregate")
            };
            assert!(runs.is_none());
            check(&plan, &changed, &[(10, 1), (20, 2)])?;
        }
        let Rel::Aggregate { runs, .. } = lower_physical(&original, &plan).unwrap() else {
            panic!("aggregate")
        };
        assert!(runs.is_some());
        check(&plan, &original, &[(1, 1), (2, 2), (3, 3), (4, 4)])?;
    }
    Ok(())
}

#[test]
fn changing_sort_options_below_limit_discards_ascending_runs_and_ranges() -> Result<()> {
    use brew_physical_planner::{Sort, TopN};
    for order in ["Sort", "TopN 2 offset 0"] {
        let mut plan = Plan::parse(&format!(
            "Aggregate #1 groups=[#0.0::INTEGER] aggregates=[min(#0.1::INTEGER)::INTEGER]\n  Limit 2 offset 0\n    {order} [#0.0::INTEGER ASC NULLS LAST]\n      TableScan memory.main.pairs AS t #0 [id::INTEGER, v::INTEGER]"
        ))?;
        // Supply the known properties of the two smallest ids explicitly.
        // The logical clustering pass does not look through a limit.
        plan.cluster(1);
        plan.densify(1, 1, 2);
        plan.bound_key(1, 1, 2);
        let original = plan_physical(&plan, plan.root())?;
        let limit = original.input_id(original.root_id(), 0)?;
        let input = original.operator(original.input_id(limit, 0)?)?;
        for (descending, nulls_first) in [(true, false), (false, true), (false, false)] {
            let keys = plan.add_sort_keys(&[brew_expr::SortKey {
                expr: input.node.expressions()[0],
                descending,
                nulls_first,
            }]);
            let changed = original.rewrite(&plan, &mut |node, ctx| {
                if let Some(sort) = node.downcast_ref::<Sort>() {
                    return Ok(Arc::new(Sort { keys, ..sort.clone() }));
                }
                if let Some(top) = node.downcast_ref::<TopN>() {
                    return Ok(Arc::new(TopN { keys, ..top.clone() }));
                }
                node.with_new_expressions(node.expressions(), ctx)
            })?;
            let reused = changed.rebuild(&plan, &mut |step| step.keep())?;
            for physical in [&changed, &reused] {
                let Rel::Aggregate { runs, .. } = lower_physical(physical, &plan).unwrap() else {
                    panic!("aggregate")
                };
                assert_eq!(runs.is_none(), descending || nulls_first);
                assert_eq!(physical.has_rewritten_aggregates(), descending || nulls_first);
                let expected = if descending { [(3, 10), (4, 20)] } else { [(1, 10), (2, 20)] };
                check(&plan, physical, &expected)?;
            }
        }
        assert!(!original.has_rewritten_aggregates());
        check(&plan, &original, &[(1, 10), (2, 20)])?;
    }
    Ok(())
}

#[test]
fn aggregate_uses_physical_positions_after_equal_width_reordering() -> Result<()> {
    use brew_exec_compiled::plan::Kind;
    use brew_expr::BoundSchema;
    use brew_physical_planner::TableScan;
    let plan = Plan::parse(
        "Aggregate #1 groups=[#0.0::INTEGER] aggregates=[min(#0.1::INTEGER)::INTEGER]\n  TableScan memory.main.pairs AS t #0 [id::INTEGER, v::INTEGER]",
    )?;
    let original = plan_physical(&plan, plan.root())?;
    let changed = original.rewrite(&plan, &mut |node, ctx| {
        if let Some(scan) = node.downcast_ref::<TableScan>() {
            let mut replacement = scan.clone();
            let mut fields = scan.output.fields().to_vec();
            let mut bindings = scan.output.bindings().to_vec();
            fields.reverse();
            bindings.reverse();
            replacement.output = BoundSchema::new(fields, bindings)?;
            return Ok(Arc::new(replacement));
        }
        node.with_new_expressions(node.expressions(), ctx)
    })?;
    for (physical, position) in [(&changed, 1), (&original, 0)] {
        let Rel::Aggregate { groups, .. } = lower_physical(physical, &plan).unwrap() else {
            panic!("aggregate")
        };
        assert_eq!(groups[0].kind, Kind::Column(position));
        check(&plan, physical, &[(1, 10), (2, 20), (3, 10), (4, 20)])?;
    }
    Ok(())
}

#[test]
fn unchanged_aggregate_drops_logical_proofs_after_an_input_rewrite() -> Result<()> {
    let mut plan = Plan::parse(concat!(
        "Aggregate #2 groups=[#1.0::INTEGER] aggregates=[min(#1.1::INTEGER)::INTEGER]\n",
        "  Project #1 [#0.0::INTEGER AS a, #0.1::INTEGER AS b]\n",
        "    TableScan memory.main.pairs AS t #0 [id::INTEGER, v::INTEGER]"
    ))?;
    plan.cluster(2);
    plan.densify(2, 1, 4);
    plan.bound_key(2, 1, 4);
    let original = plan_physical(&plan, plan.root())?;
    let changed = original.rewrite(&plan, &mut |node, ctx| {
        let mut roots = node.expressions().to_vec();
        if node.name() == "Project" {
            roots.reverse();
        }
        node.with_new_expressions(&roots, ctx)
    })?;
    let reused = changed
        .rewrite(&plan, &mut |node, ctx| node.with_new_expressions(node.expressions(), ctx))?;
    for physical in [&changed, &reused] {
        let Rel::Aggregate { runs, .. } = lower_physical(physical, &plan).unwrap() else {
            panic!("aggregate")
        };
        assert!(runs.is_none());
        assert!(physical.has_rewritten_aggregates());
        check(&plan, physical, &[(10, 1), (20, 2)])?;
    }
    assert!(!original.has_rewritten_aggregates());
    check(&plan, &original, &[(1, 10), (2, 20), (3, 10), (4, 20)])
}
