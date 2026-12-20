use brew_common::Result;
use brew_expr::{ColumnBinding, ColumnExpr};
use brew_logical_planner::Plan;
use brew_physical_planner::{Aggregate, Limit, PhysicalPlan, Sort, plan_physical};
use std::sync::Arc;

#[test]
fn repeated_origin_expands_and_contracts_without_reusing_ids() -> Result<()> {
    let plan = Plan::parse(concat!(
        "Limit 2 offset 0\n",
        "  Sort [#0.0::INTEGER ASC NULLS LAST]\n",
        "    Values #0 [x::INTEGER] rows=[[3::INTEGER],[1::INTEGER]]"
    ))?;
    let original = plan_physical(&plan, plan.root())?;
    let sort = original.input_id(original.root_id(), 0)?;
    let mut added = vec![];
    let expanded = original.rebuild(&plan, &mut |step| {
        let mut out = step.keep()?;
        if step.id() == sort {
            for _ in 0..2 {
                out = step.push(step.original().node.as_ref(), &[out])?;
                added.push(out);
            }
        }
        Ok(out)
    })?;
    let graph = expanded.execution_topology(false)?.unwrap();
    assert_eq!(graph.dependencies(), &[vec![1], vec![2], vec![3], vec![]]);
    assert_eq!(graph.stage(added[1])?.pipeline, 1);
    assert_eq!(graph.stage(added[0])?.pipeline, 2);
    assert!(graph.stage(sort).is_err());
    assert_eq!(expanded.nodes().len(), 5);
    assert_eq!(expanded.input_id(expanded.root_id(), 0)?, added[1]);
    assert_eq!(expanded.input_id(added[1], 0)?, added[0]);
    assert_ne!(added[0], added[1]);
    for &id in &added {
        assert_eq!(expanded.operator(id)?.logical, original.operator(sort)?.logical);
        assert!(expanded.clone().operator(id)?.node.downcast_ref::<Sort>().is_some());
        assert!(original.operator(id).is_err());
    }
    assert!(expanded.operator(sort).is_err());
    assert!(expanded.input_id(added[0], 1).is_err());
    let restored = expanded.rebuild(&plan, &mut |step| {
        if added.contains(&step.id()) {
            return Ok(step.inputs()[0]);
        }
        step.keep()
    })?;
    let rebuilt = restored.execution_topology(false)?.unwrap();
    assert!(rebuilt.stage(added[1]).is_err());
    assert_eq!(rebuilt.dependencies(), original.execution_topology(false)?.unwrap().dependencies());
    assert_eq!(restored.explain(), original.explain());
    assert_eq!(restored.root().node.inputs(), [1]);
    assert!(restored.operator(sort).is_err());
    assert_eq!(expanded.root().node.inputs(), [3]);
    Ok(())
}

#[test]
fn deletion_invalidates_ancestors_but_renumbering_a_sibling_does_not() -> Result<()> {
    let mut plan = Plan::parse(concat!(
        "SetOp UNION ALL #4\n",
        "  Aggregate #2 groups=[#0.0::INTEGER] aggregates=[]\n",
        "    Limit 1 offset 0\n",
        "      Sort [#0.0::INTEGER ASC NULLS LAST]\n",
        "        Values #0 [x::INTEGER] rows=[[1::INTEGER]]\n",
        "  Aggregate #3 groups=[#1.0::INTEGER] aggregates=[]\n",
        "    Values #1 [x::INTEGER] rows=[[2::INTEGER]]"
    ))?;
    plan.cluster(2);
    plan.cluster(3);
    let original = plan_physical(&plan, plan.root())?;
    let changed = original.rebuild(&plan, &mut |step| {
        if step.original().node.downcast_ref::<Sort>().is_some() {
            return Ok(step.inputs()[0]);
        }
        step.keep()
    })?;
    let reused = changed.rebuild(&plan, &mut |step| step.keep())?;
    let proofs = |p: &PhysicalPlan| {
        p.nodes()
            .filter_map(|(_, op)| {
                let agg = op.node.downcast_ref::<Aggregate>()?;
                Some((agg.can_use_logical_statistics(&plan), agg.has_clustered_input(&plan)))
            })
            .collect::<Vec<_>>()
    };
    for p in [&changed, &reused] {
        assert_eq!(proofs(p), [(false, false), (true, true)]);
        assert_eq!(p.root().node.inputs(), [2, 4]);
    }
    assert_eq!(proofs(&original), [(true, true), (true, true)]);
    Ok(())
}

#[test]
fn equal_logical_origins_have_separate_join_dependencies() -> Result<()> {
    let mut plan = Plan::parse(concat!(
        "SetOp UNION ALL #4\n",
        "  Sort [#0.0::INTEGER ASC NULLS LAST]\n",
        "    Join INNER on=[(#0.0::INTEGER = #1.0::INTEGER)::BOOLEAN] build=right\n",
        "      TableScan memory.main.t AS l #0 [a::INTEGER]\n",
        "      TableScan memory.main.t AS r #1 [a::INTEGER,b::INTEGER]\n",
        "  Sort [#0.0::INTEGER ASC NULLS LAST]\n",
        "    Join INNER on=[(#0.0::INTEGER = #1.0::INTEGER)::BOOLEAN] build=right\n",
        "      TableScan memory.main.t AS l #0 [a::INTEGER]\n",
        "      TableScan memory.main.t AS r #1 [a::INTEGER,b::INTEGER]"
    ))?;
    let mut set = *plan.node(plan.root()).downcast_ref::<brew_logical_planner::SetOp>().unwrap();
    set.right = set.left;
    plan.replace_node(plan.root(), set);
    let original = plan_physical(&plan, plan.root())?;
    let left = original.input_id(original.root_id(), 0)?;
    let b = plan.add_expression(
        ColumnExpr::new(ColumnBinding::new(1, 1)),
        brew_common::LogicalType::Integer,
    );
    let changed = original.rebuild(&plan, &mut |step| {
        if step.id() == left {
            let out = step.with_new_expressions(&[b])?;
            return step.push(step.original().node.as_ref(), &[out]);
        }
        step.keep()
    })?;
    let facts = changed.join_dependencies(&plan);
    assert!(facts[2].original_relation() && facts[7].original_relation());
    assert_eq!(
        facts
            .iter()
            .enumerate()
            .filter_map(|(i, f)| f.preserve_columns().then_some(i))
            .collect::<Vec<_>>(),
        [1, 2]
    );
    assert!(original.join_dependencies(&plan).iter().all(|f| !f.preserve_columns()));
    Ok(())
}

#[test]
fn missing_foreign_shared_and_unreachable_outputs_are_rejected() -> Result<()> {
    let plan = Plan::parse("Limit 1 offset 0\n  Values #0 [x::INTEGER] rows=[[1::INTEGER]]")?;
    let original = plan_physical(&plan, plan.root())?;
    let foreign = plan_physical(&plan, plan.root())?;
    let other = foreign.input_id(foreign.root_id(), 0)?;
    assert!(original.operator(other).is_err());
    for mode in 0..5 {
        let result = original.rebuild(&plan, &mut |step| {
            if step.id() != original.root_id() {
                return step.keep();
            }
            let template = step.original().node.as_ref();
            match mode {
                0 => Ok(other),
                1 => step.push(template, &[other]),
                2 => step.push(template, &[]),
                3 => {
                    step.keep()?;
                    step.keep()
                }
                _ => {
                    let first = step.keep()?;
                    step.push(template, &[first])?;
                    Ok(first)
                }
            }
        });
        assert!(result.is_err(), "mode {mode}");
    }
    assert!(
        original
            .rewrite(&plan, &mut |node, ctx| {
                if let Some(limit) = node.downcast_ref::<Limit>() {
                    return Ok(Arc::new(Limit { input: usize::MAX, ..limit.clone() }));
                }
                node.with_new_expressions(node.expressions(), ctx)
            })
            .is_err()
    );
    let plan = Plan::parse(
        "SetOp UNION ALL #2\n  Values #0 [x::INTEGER] rows=[[1::INTEGER]]\n  Values #1 [x::INTEGER] rows=[[2::INTEGER]]",
    )?;
    let original = plan_physical(&plan, plan.root())?;
    let result = original.rebuild(&plan, &mut |step| {
        if step.id() == original.root_id() {
            let child = step.inputs()[0];
            return step.push(step.original().node.as_ref(), &[child, child]);
        }
        step.keep()
    });
    assert!(result.unwrap_err().message().contains("shared"));
    Ok(())
}

#[test]
fn deleting_the_sort_cannot_keep_a_hidden_order_proof() -> Result<()> {
    let plan = Plan::parse(concat!(
        "LimitTies [#0.0::INTEGER ASC NULLS LAST] count 1 offset 0\n",
        "  Sort [#0.0::INTEGER ASC NULLS LAST]\n",
        "    Values #0 [a::INTEGER] rows=[[1::INTEGER]]"
    ))?;
    let original = plan_physical(&plan, plan.root())?;
    let result = original.rebuild(&plan, &mut |step| {
        if step.original().node.downcast_ref::<Sort>().is_some() {
            return Ok(step.inputs()[0]);
        }
        step.keep()
    });
    assert!(result.unwrap_err().message().contains("matching sort"));
    original.validate(&plan)
}

#[test]
fn ties_require_the_outer_physical_sort_options() -> Result<()> {
    let mut plan = Plan::parse(concat!(
        "LimitTies [#0.0::INTEGER ASC NULLS LAST, #0.1::INTEGER DESC NULLS FIRST] count 1 offset 1\n",
        "  Distinct on=[#0.0::INTEGER, #0.1::INTEGER]\n",
        "    Sort [#0.0::INTEGER ASC NULLS LAST, #0.1::INTEGER DESC NULLS FIRST]\n",
        "      Values #0 [a::INTEGER, b::INTEGER] rows=[[1::INTEGER, NULL::INTEGER], [1::INTEGER, 2::INTEGER], [1::INTEGER, 3::INTEGER]]"
    ))?;
    let original = plan_physical(&plan, plan.root())?;
    let distinct = original.input_id(original.root_id(), 0)?;
    let id = original.input_id(distinct, 0)?;
    let sort = original.operator(id)?.node.downcast_ref::<Sort>().unwrap();
    for (descending, nulls_first) in [(true, false), (false, true)] {
        let mut options = plan.sort_key_list(sort.keys).to_vec();
        options[1].descending = descending;
        options[1].nulls_first = nulls_first;
        let other = Sort { keys: plan.add_sort_keys(&options), ..sort.clone() };
        // Both sorts have the same logical origin. Only the outer one supplies the order.
        let expanded = original.rebuild(&plan, &mut |step| {
            if step.id() == id {
                let inner = step.push(&other, step.inputs())?;
                return step.push(sort, &[inner]);
            }
            step.keep()
        })?;
        let outer = expanded.input_id(expanded.input_id(expanded.root_id(), 0)?, 0)?;
        let result = expanded.rebuild(&plan, &mut |step| {
            if step.id() == outer {
                return Ok(step.inputs()[0]);
            }
            step.keep()
        });
        assert!(result.unwrap_err().message().contains("matching sort"));
        expanded.validate(&plan)?;
    }
    original.validate(&plan)
}

#[test]
fn recursive_terms_do_not_reuse_outer_ids_or_silently_lose_rewrites() -> Result<()> {
    let mut plan = Plan::parse(concat!(
        "RecursiveCte c @0 @1 ALL #2 [x::INTEGER]\n",
        "  Values #0 [x::INTEGER] rows=[[1::INTEGER]]\n",
        "  Limit 0 offset 0\n",
        "    CteScan c @0 #1 [x::INTEGER]"
    ))?;
    let original = plan_physical(&plan, plan.root())?;
    assert!(original.execution_topology(false)?.is_none());
    let term = original.input_id(original.root_id(), 1)?;
    let round = original.subplan(term, &plan)?;
    assert_eq!(round.nodes().len(), 2);
    assert_eq!(round.root().node.inputs(), &[0]);
    assert_eq!(round.root().logical_output(), original.operator(term)?.logical_output());
    assert!(round.operator(term).is_err());
    assert!(original.subplan(round.root_id(), &plan).is_err());
    assert!(round.subplan(term, &plan).is_err());
    assert_eq!(
        original.root().node.properties().boundedness,
        brew_physical_planner::Boundedness::Unknown
    );
    let replacement = plan.add_constant(brew_common::Value::Integer(2));
    let anchor = original.input_id(original.root_id(), 0)?;
    original.rebuild(&plan, &mut |step| {
        if step.id() == anchor {
            return step.with_new_expressions(&[replacement]);
        }
        step.keep()
    })?;
    let result = original.rebuild(&plan, &mut |step| {
        if step.id() == term {
            return Ok(step.inputs()[0]);
        }
        step.keep()
    });
    assert!(result.unwrap_err().message().contains("recursive term"));
    Ok(())
}

#[test]
fn missing_join_origins_disable_shortcuts_only_on_the_affected_path() -> Result<()> {
    let plan = Plan::parse(concat!(
        "Join INNER on=[(#0.0::INTEGER = #1.0::INTEGER)::BOOLEAN] build=right\n",
        "  TableScan memory.main.t AS l #0 [a::INTEGER]\n",
        "  TableScan memory.main.t AS r #1 [a::INTEGER]"
    ))?;
    let original = plan_physical(&plan, plan.root())?;
    let mut ops = original.operators().to_vec();
    ops[1].logical = brew_physical_planner::NodeRef::MAX;
    let changed = PhysicalPlan::new(ops, &plan)?;
    let facts = changed.join_dependencies(&plan);
    assert!(facts[0].original_relation());
    assert!(facts[0].preserve_columns()); // Both sides still supply the join key.
    assert!(!facts[1].original_relation() && facts[1].preserve_columns());
    assert!(!facts[2].original_relation());
    assert!(original.join_dependencies(&plan)[2].original_relation());
    Ok(())
}

#[test]
fn projected_ties_cannot_hide_a_missing_or_truncated_order() -> Result<()> {
    for order in [
        "Sort [#0.0::INTEGER ASC NULLS LAST]",
        "Sort [#0.1::INTEGER DESC NULLS LAST]",
        "Sort [#0.1::INTEGER ASC NULLS FIRST]",
        "TopN 1 offset 0 [#0.1::INTEGER ASC NULLS LAST]",
    ] {
        let plan = Plan::parse(&format!(
            "LimitTies [#1.0::INTEGER ASC NULLS LAST] count 1 offset 0\n  \
             Project #1 [#0.1::INTEGER AS a]\n    \
             Filter (#0.0::INTEGER > 0::INTEGER)::BOOLEAN\n      \
             {order}\n        \
             Values #0 [a::INTEGER, b::INTEGER] rows=[[1::INTEGER, 1::INTEGER], [2::INTEGER, 2::INTEGER], [3::INTEGER, 1::INTEGER]]"
        ))?;
        let error = plan_physical(&plan, plan.root()).expect_err(order);
        assert!(error.message().contains("matching sort"), "{order}: {error}");
    }
    Ok(())
}

#[test]
fn computed_projection_does_not_supply_a_sort_key() -> Result<()> {
    // The expression is evaluated independently above the sort. Only an empty
    // requirement (all rows tie) can ignore the inner order here.
    for key in ["", "#1.0::BOOLEAN ASC NULLS LAST"] {
        let plan = Plan::parse(&format!(
            "LimitTies [{key}] count 1 offset 0\n  \
             Project #1 [(#0.0::INTEGER = 1::INTEGER)::BOOLEAN AS k]\n    \
             Sort [(#0.0::INTEGER = 1::INTEGER)::BOOLEAN ASC NULLS LAST]\n      \
             Values #0 [i::INTEGER] rows=[[1::INTEGER], [2::INTEGER]]"
        ))?;
        let result = plan_physical(&plan, plan.root());
        if key.is_empty() {
            result?.rebuild(&plan, &mut |step| step.keep())?;
        } else {
            assert!(result.unwrap_err().message().contains("matching sort"));
        }
    }
    Ok(())
}

#[test]
fn projected_ties_follow_the_selected_copy_of_a_column() -> Result<()> {
    let plan = Plan::parse(concat!(
        "LimitTies [#1.2::INTEGER DESC NULLS FIRST] count 1 offset 0\n",
        "  Project #1 [#0.1::INTEGER AS b, #0.0::INTEGER AS a, #0.1::INTEGER AS copy]\n",
        "    Sort [#0.1::INTEGER DESC NULLS FIRST]\n",
        "      Values #0 [a::INTEGER, b::INTEGER] rows=[[1::INTEGER, 2::INTEGER]]"
    ))?;
    let original = plan_physical(&plan, plan.root())?;
    let project = original.input_id(original.root_id(), 0)?;
    let [b, a, copy] = *original.operator(project)?.node.expressions() else { unreachable!() };
    for (roots, valid) in [([a, b, copy], true), ([b, copy, a], false)] {
        let result = original.rebuild(&plan, &mut |step| {
            if step.id() == project {
                return step.with_new_expressions(&roots);
            }
            step.keep()
        });
        if valid {
            result?.rebuild(&plan, &mut |step| step.keep())?;
        } else {
            assert!(result.unwrap_err().message().contains("matching sort"));
        }
    }
    original.validate(&plan)
}

#[test]
fn projected_ties_trace_each_inserted_occurrence() -> Result<()> {
    use brew_physical_planner::Project;
    let plan = Plan::parse(concat!(
        "LimitTies [#1.1::INTEGER ASC NULLS LAST] count 1 offset 0\n",
        "  Project #1 [#0.1::INTEGER AS b, #0.0::INTEGER AS a]\n",
        "    Sort [#0.0::INTEGER ASC NULLS LAST]\n",
        "      Values #0 [a::INTEGER, b::INTEGER] rows=[[1::INTEGER, 4::INTEGER], [2::INTEGER, 3::INTEGER]]"
    ))?;
    let original = plan_physical(&plan, plan.root())?;
    let id = original.input_id(original.root_id(), 0)?;
    let project = original.operator(id)?.node.downcast_ref::<Project>().unwrap();
    let sort = original.operator(original.input_id(id, 0)?)?;
    let swap = Project { output: sort.output().clone(), ..project.clone() };
    // Reuse the input bindings. Each swap has the same origin and width.
    for n in [1, 2] {
        let result = original.rebuild(&plan, &mut |step| {
            if step.id() != id {
                return step.keep();
            }
            let mut input = step.inputs()[0];
            for _ in 0..n {
                input = step.push(&swap, &[input])?;
            }
            step.push(project, &[input])
        });
        if n == 1 {
            assert!(result.unwrap_err().message().contains("matching sort"));
        } else {
            result?.rebuild(&plan, &mut |step| step.keep())?;
        }
    }
    original.validate(&plan)
}

#[test]
fn partition_order_and_clustered_groups_are_not_global_order() -> Result<()> {
    for (key, op) in [
        (
            "#0.1",
            "Window #1 partition=[#0.0::INTEGER] order=[#0.1::INTEGER ASC NULLS LAST] frame=ROWS 1::INTEGER PRECEDING TO CURRENT ROW EXCLUDE NO OTHERS expressions=[min(#0.0::INTEGER)::INTEGER]",
        ),
        ("#1.0", "Aggregate #1 groups=[#0.0::INTEGER] aggregates=[]"),
    ] {
        let mut plan = Plan::parse(&format!(
            "LimitTies [{key}::INTEGER ASC NULLS LAST] count 1 offset 0\n  {op}\n    Values #0 [a::INTEGER, b::INTEGER] rows=[[2::INTEGER, 1::INTEGER], [1::INTEGER, 2::INTEGER]]"
        ))?;
        if key == "#1.0" {
            plan.cluster(1);
        }
        assert!(plan_physical(&plan, plan.root()).unwrap_err().message().contains("matching sort"));
    }
    Ok(())
}

#[test]
fn top_n_can_cut_off_ties_even_with_matching_keys() -> Result<()> {
    let plan = Plan::parse(concat!(
        "LimitTies [#0.0::INTEGER ASC NULLS LAST] count 1 offset 0\n",
        "  TopN 1 offset 0 [#0.0::INTEGER ASC NULLS LAST]\n",
        "    Values #0 [a::INTEGER] rows=[[1::INTEGER], [1::INTEGER]]"
    ))?;
    let result = plan_physical(&plan, plan.root());
    assert!(result.unwrap_err().message().contains("matching sort"));
    Ok(())
}

#[test]
fn plain_distinct_cannot_prove_order_after_a_rewrite() -> Result<()> {
    let plan = Plan::parse(concat!(
        "LimitTies [#0.0::INTEGER ASC NULLS LAST] count 1 offset 0\n",
        "  Distinct on=[#0.0::INTEGER]\n",
        "    Sort [#0.0::INTEGER ASC NULLS LAST]\n",
        "      Values #0 [a::INTEGER] rows=[[2::INTEGER], [1::INTEGER]]"
    ))?;
    let original = plan_physical(&plan, plan.root())?;
    let result = original.rewrite(&plan, &mut |node, ctx| {
        if let Some(distinct) = node.downcast_ref::<brew_physical_planner::Distinct>() {
            let mut plain = distinct.clone();
            plain.on = Default::default();
            plain.exprs.clear();
            return Ok(Arc::new(plain));
        }
        node.with_new_expressions(node.expressions(), ctx)
    });
    assert!(result.unwrap_err().message().contains("matching sort"));
    original.validate(&plan)
}

#[test]
fn hidden_order_cannot_meet_a_new_tie_requirement() -> Result<()> {
    use brew_physical_planner::LimitTies;
    let mut plan = Plan::parse(concat!(
        "LimitTies [#0.0::INTEGER ASC NULLS LAST] count 1 offset 0\n",
        "  CrossProduct\n",
        "    Sort [#0.0::INTEGER ASC NULLS LAST]\n",
        "      Values #0 [a::INTEGER] rows=[[1::INTEGER], [2::INTEGER]]\n",
        "    Dummy"
    ))?;
    let original = plan_physical(&plan, plan.root())?;
    let ties = original.root().node.downcast_ref::<LimitTies>().unwrap();
    let mut key = plan.sort_key_list(ties.keys)[0];
    key.expr = plan.add_expression(
        ColumnExpr::new(ColumnBinding::new(0, 0)),
        brew_common::LogicalType::Integer,
    );
    for (descending, nulls_first) in [(false, false), (true, false), (false, true)] {
        key.descending = descending;
        key.nulls_first = nulls_first;
        let keys = plan.add_sort_keys(&[key]);
        let result = original.rewrite(&plan, &mut |node, ctx| {
            if let Some(ties) = node.downcast_ref::<LimitTies>() {
                return Ok(Arc::new(LimitTies { keys, exprs: vec![key.expr], ..ties.clone() }));
            }
            node.with_new_expressions(node.expressions(), ctx)
        });
        if descending || nulls_first {
            assert!(result.unwrap_err().message().contains("matching sort"));
        } else {
            result?.rebuild(&plan, &mut |step| step.keep())?;
        }
    }
    original.validate(&plan)
}

#[test]
fn equivalent_order_columns_keep_statistics_but_tie_bounds_do_not() -> Result<()> {
    use brew_physical_planner::{Bound, LimitTies, Project};
    let mut plan = Plan::parse(concat!(
        "Aggregate #2 groups=[#1.0::INTEGER] aggregates=[]\n",
        "  LimitTies [#1.0::INTEGER ASC NULLS LAST] count 1 offset 0\n",
        "    Project #1 [#0.0::INTEGER AS k]\n",
        "      Sort [#0.0::INTEGER ASC NULLS LAST]\n",
        "        Values #0 [a::INTEGER] rows=[[1::INTEGER], [2::INTEGER]]"
    ))?;
    let original = plan_physical(&plan, plan.root())?;
    let a = plan.add_expression(
        ColumnExpr::new(ColumnBinding::new(0, 0)),
        brew_common::LogicalType::Integer,
    );
    let k = plan.add_expression(
        ColumnExpr::new(ColumnBinding::new(1, 0)),
        brew_common::LogicalType::Integer,
    );
    let equivalent = original.rewrite(&plan, &mut |node, ctx| {
        if node.downcast_ref::<Project>().is_some() || node.downcast_ref::<Sort>().is_some() {
            return node.with_new_expressions(&[a], ctx);
        }
        if node.downcast_ref::<LimitTies>().is_some() {
            return node.with_new_expressions(&[k], ctx);
        }
        node.with_new_expressions(node.expressions(), ctx)
    })?;
    assert!(!equivalent.has_rewritten_aggregates());
    for (count, offset) in [(2, 0), (1, 1)] {
        let changed = equivalent.rewrite(&plan, &mut |node, ctx| {
            if let Some(ties) = node.downcast_ref::<LimitTies>() {
                return Ok(Arc::new(LimitTies {
                    count: Bound::Rows(count),
                    offset: Bound::Rows(offset),
                    ..ties.clone()
                }));
            }
            node.with_new_expressions(node.expressions(), ctx)
        })?;
        assert!(changed.has_rewritten_aggregates());
    }
    original.validate(&plan)
}

#[test]
fn changing_top_n_bounds_invalidates_ancestor_statistics() -> Result<()> {
    use brew_physical_planner::TopN;
    let plan = Plan::parse(concat!(
        "Aggregate #1 groups=[#0.0::INTEGER] aggregates=[]\n",
        "  TopN 1 offset 0 [#0.0::INTEGER ASC NULLS LAST]\n",
        "    Values #0 [a::INTEGER] rows=[[1::INTEGER], [2::INTEGER]]"
    ))?;
    let original = plan_physical(&plan, plan.root())?;
    for (count, offset) in [(2, 0), (1, 1)] {
        let changed = original.rewrite(&plan, &mut |node, ctx| {
            if let Some(top) = node.downcast_ref::<TopN>() {
                return Ok(Arc::new(TopN { count, offset, ..top.clone() }));
            }
            node.with_new_expressions(node.expressions(), ctx)
        })?;
        assert!(changed.has_rewritten_aggregates());
        assert!(changed.rebuild(&plan, &mut |step| step.keep())?.has_rewritten_aggregates());
    }
    assert!(!original.has_rewritten_aggregates());
    Ok(())
}
