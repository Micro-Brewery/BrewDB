use brew_common::{LogicalType, Result, Value};
use brew_expr::{BoundSchema, ColumnBinding, ColumnExpr, ExprRef, WindowExpr};
use brew_logical_planner::Plan;
use brew_physical_planner::{Limit, PhysicalPlan, TableScan, Values, plan_physical};
use std::sync::Arc;

fn replace(plan: &Plan, physical: &PhysicalPlan, roots: &[ExprRef]) -> Result<PhysicalPlan> {
    physical.rewrite(plan, &mut |node, ctx| {
        node.with_new_expressions(
            if ctx.logical == plan.root() { roots } else { node.expressions() },
            ctx,
        )
    })
}

#[test]
fn input_scope_and_arity_are_checked_before_preparation() -> Result<()> {
    for text in [
        "Values #0 [a::INTEGER] rows=[[1::INTEGER]]",
        "TableFunction range args=[2::INTEGER] #0 [range::BIGINT]",
        "LateralFunction range args=[#0.0::INTEGER] #1 [range::BIGINT]\n  TableScan memory.main.t AS t #0 [a::INTEGER]",
        "Limit #0.0::INTEGER offset 0\n  TableScan memory.main.t AS t #0 [a::INTEGER]",
        "LimitPercent #0.0::INTEGER% offset 0\n  TableScan memory.main.t AS t #0 [a::INTEGER]",
        "Distinct on=[#0.0::INTEGER]\n  TableScan memory.main.t AS t #0 [a::INTEGER]",
        "GroupingSets #1 groups=[] sets=[[]] aggregates=[min(#0.0::INTEGER)::INTEGER]\n  TableScan memory.main.t AS t #0 [a::INTEGER]",
        "Window #1 partition=[] order=[] frame=ROWS CURRENT ROW TO CURRENT ROW EXCLUDE NO OTHERS expressions=[min(#0.0::INTEGER)::INTEGER]\n  TableScan memory.main.t AS t #0 [a::INTEGER]",
    ] {
        let mut plan = Plan::parse(text)?;
        let original = plan_physical(&plan, plan.root())?;
        let missing =
            plan.add_expression(ColumnExpr::new(ColumnBinding::new(2, 0)), LogicalType::Integer);
        let mistyped =
            plan.add_expression(ColumnExpr::new(ColumnBinding::new(0, 0)), LogicalType::Boolean);
        for invalid in [vec![], vec![missing], vec![mistyped], vec![missing, missing]] {
            assert!(replace(&plan, &original, &invalid).is_err(), "{text} accepted {invalid:?}");
        }
        if !text.starts_with("Distinct") {
            let boolean = plan.add_constant(Value::Boolean(true));
            assert!(replace(&plan, &original, &[boolean]).is_err(), "{text}");
        }
        original.validate(&plan)?;
    }
    Ok(())
}

#[test]
fn window_checks_scalar_keys_distances_call_operands_and_result_types() -> Result<()> {
    let mut plan = Plan::parse(concat!(
        "Window #1 partition=[#0.0::INTEGER] order=[#0.1::INTEGER ASC NULLS LAST] frame=ROWS 1::INTEGER PRECEDING TO CURRENT ROW EXCLUDE NO OTHERS expressions=[min(#0.0::INTEGER)::INTEGER]\n",
        "  TableScan memory.main.t AS t #0 [a::INTEGER, b::INTEGER]"
    ))?;
    let original = plan_physical(&plan, plan.root())?;
    let [a, b, n, call] = *original.root().node.expressions() else { unreachable!() };
    let window = *plan.expr_as::<WindowExpr>(call).unwrap();
    let missing =
        plan.add_expression(ColumnExpr::new(ColumnBinding::new(2, 0)), LogicalType::Integer);
    let args = plan.add_expr_list(&[missing]);
    let wrong_arg = plan.add_expression(WindowExpr { args, ..window }, LogicalType::Integer);
    let wrong_filter =
        plan.add_expression(WindowExpr { filter: Some(a), ..window }, LogicalType::Integer);
    let wrong_result = plan.add_expression(window, LogicalType::Double);
    for invalid in [
        [missing, b, n, call],
        [a, missing, n, call],
        [a, b, missing, call],
        [a, b, n, a],
        [a, b, n, wrong_arg],
        [a, b, n, wrong_filter],
        [a, b, n, wrong_result],
        [call, b, n, call],
    ] {
        assert!(replace(&plan, &original, &invalid).is_err(), "{invalid:?}");
    }
    Ok(())
}

#[test]
fn grouping_sets_reject_scalar_calls_and_unbound_aggregate_operands() -> Result<()> {
    use brew_expr::AggregateExpr;
    let mut plan = Plan::parse(
        "GroupingSets #1 groups=[#0.0::INTEGER] sets=[[0], []] aggregates=[min(#0.0::INTEGER)::INTEGER]\n  TableScan memory.main.t AS t #0 [a::INTEGER]",
    )?;
    let original = plan_physical(&plan, plan.root())?;
    let [key, root] = *original.root().node.expressions() else { unreachable!() };
    let call = *plan.expr_as::<AggregateExpr>(root).unwrap();
    let missing =
        plan.add_expression(ColumnExpr::new(ColumnBinding::new(2, 0)), LogicalType::Integer);
    let args = plan.add_expr_list(&[missing]);
    let wrong_arg = plan.add_expression(AggregateExpr { args, ..call }, LogicalType::Integer);
    let wrong_filter =
        plan.add_expression(AggregateExpr { filter: Some(key), ..call }, LogicalType::Integer);
    for invalid in [[root, root], [key, key], [key, wrong_filter], [key, wrong_arg]] {
        assert!(replace(&plan, &original, &invalid).is_err());
    }
    Ok(())
}

#[test]
fn output_bindings_and_dynamic_bounds_cannot_disagree_with_their_roots() -> Result<()> {
    let plan = Plan::parse(
        "Limit #0.0::INTEGER offset #0.1::INTEGER\n  Values #0 [a::INTEGER,b::INTEGER] rows=[[1::INTEGER, 2::INTEGER]]",
    )?;
    let original = plan_physical(&plan, plan.root())?;
    for change_limit in [true, false] {
        let changed = original.rewrite(&plan, &mut |node, ctx| {
            if change_limit && let Some(limit) = node.downcast_ref::<Limit>() {
                let mut replacement = limit.clone();
                replacement.exprs.swap(0, 1);
                return Ok(Arc::new(replacement));
            }
            if !change_limit && let Some(values) = node.downcast_ref::<Values>() {
                let mut replacement = values.clone();
                let mut bindings = values.output.bindings().to_vec();
                bindings.swap(0, 1);
                replacement.output = BoundSchema::new(values.output.fields().to_vec(), bindings)?;
                return Ok(Arc::new(replacement));
            }
            node.with_new_expressions(node.expressions(), ctx)
        });
        assert!(changed.is_err());
    }
    Ok(())
}

#[test]
fn appended_outputs_reject_stale_prefixes_after_equal_width_input_reordering() -> Result<()> {
    for header in [
        "Window #1 partition=[] order=[] frame=ROWS CURRENT ROW TO CURRENT ROW EXCLUDE NO OTHERS expressions=[min(#0.0::INTEGER)::INTEGER]",
        "LateralFunction range args=[#0.0::INTEGER] #1 [range::BIGINT]",
    ] {
        let plan = Plan::parse(&format!(
            "{header}\n  TableScan memory.main.t AS t #0 [a::INTEGER,b::INTEGER]"
        ))?;
        let original = plan_physical(&plan, plan.root())?;
        let changed = original.rewrite(&plan, &mut |node, ctx| {
            if let Some(scan) = node.downcast_ref::<TableScan>() {
                let mut replacement = scan.clone();
                let mut bindings = scan.output.bindings().to_vec();
                bindings.swap(0, 1);
                replacement.output = BoundSchema::new(scan.output.fields().to_vec(), bindings)?;
                return Ok(Arc::new(replacement));
            }
            node.with_new_expressions(node.expressions(), ctx)
        });
        assert!(changed.is_err(), "{header}");
    }
    Ok(())
}

#[test]
fn rewritten_consumers_preserve_new_reads_on_the_join_build_side() -> Result<()> {
    for header in [
        "Distinct on=[#0.0::INTEGER]",
        "Sort [#0.0::INTEGER ASC NULLS LAST]",
        "TopN 1 offset 0 [#0.0::INTEGER ASC NULLS LAST]",
        "Limit #0.0::INTEGER offset 0",
        "GroupingSets #2 groups=[#0.0::INTEGER] sets=[[0]] aggregates=[]",
        "LateralFunction range args=[#0.0::INTEGER] #2 [range::BIGINT]",
    ] {
        let mut plan = Plan::parse(&format!(
            "{header}\n  Join INNER on=[(#0.0::INTEGER = #1.0::INTEGER)::BOOLEAN] build=right\n    TableScan memory.main.t AS l #0 [a::INTEGER]\n    TableScan memory.main.t AS r #1 [a::INTEGER,b::INTEGER]"
        ))?;
        let original = plan_physical(&plan, plan.root())?;
        let key =
            plan.add_expression(ColumnExpr::new(ColumnBinding::new(1, 1)), LogicalType::Integer);
        let changed = replace(&plan, &original, &[key])?;
        let dependencies = changed.join_dependencies(&plan);
        assert!(!dependencies[0].preserve_columns());
        assert!(
            dependencies[1].preserve_columns() && dependencies[2].preserve_columns(),
            "{header}"
        );
        assert!(!original.join_dependencies(&plan).iter().any(|d| d.preserve_columns()));
    }
    Ok(())
}

#[test]
fn bound_settings_cannot_be_replaced_when_only_positional_arguments_execute() -> Result<()> {
    for text in [
        "TableFunction range args=[2::INTEGER] options=[step=1::INTEGER] #0 [range::BIGINT]",
        "LateralFunction range args=[#0.0::INTEGER] options=[step=1::INTEGER] #1 [range::BIGINT]\n  TableScan memory.main.t AS t #0 [a::INTEGER]",
    ] {
        let mut plan = Plan::parse(text)?;
        let original = plan_physical(&plan, plan.root())?;
        let [arg, setting] = *original.root().node.expressions() else { unreachable!() };
        let other = plan.add_constant(Value::Integer(3));
        replace(&plan, &original, &[arg, setting])?;
        let error = replace(&plan, &original, &[arg, other]).unwrap_err();
        assert!(error.message().contains("requires replanning"));
    }
    Ok(())
}

#[test]
fn ties_require_replanning_when_a_rewritten_order_is_hidden_by_another_input() -> Result<()> {
    let mut plan = Plan::parse(concat!(
        "LimitTies [#0.0::INTEGER ASC NULLS LAST] count 1 offset 0\n",
        "  CrossProduct\n",
        "    Sort [#0.0::INTEGER ASC NULLS LAST]\n",
        "      TableScan memory.main.t AS t #0 [a::INTEGER, b::INTEGER]\n",
        "    Dummy"
    ))?;
    let original = plan_physical(&plan, plan.root())?;
    let b = plan.add_expression(ColumnExpr::new(ColumnBinding::new(0, 1)), LogicalType::Integer);
    let changed = original.rewrite(&plan, &mut |node, ctx| {
        if node.name() == "Sort" {
            return node.with_new_expressions(&[b], ctx);
        }
        node.with_new_expressions(node.expressions(), ctx)
    });
    assert!(changed.unwrap_err().message().contains("replanning"));
    original.validate(&plan)
}

#[test]
fn separately_evaluated_tie_keys_cannot_be_replaced_with_random_calls() -> Result<()> {
    use brew_physical_planner::{LimitTies, Sort};
    let mut plan = Plan::parse(concat!(
        "LimitTies [#0.0::DOUBLE ASC NULLS LAST] count 1 offset 0\n",
        "  Sort [#0.0::DOUBLE ASC NULLS LAST]\n",
        "    TableScan memory.main.t AS t #0 [a::DOUBLE]"
    ))?;
    let original = plan_physical(&plan, plan.root())?;
    let name = plan.intern("random");
    let args = plan.add_expr_list(&[]);
    let random = plan.add_expression(brew_expr::FunctionExpr { name, args }, LogicalType::Double);
    let changed = original.rewrite(&plan, &mut |node, ctx| {
        if matches!(node.name(), "Sort" | "LimitTies") {
            return node.with_new_expressions(&[random], ctx);
        }
        node.with_new_expressions(node.expressions(), ctx)
    });
    assert!(changed.unwrap_err().message().contains("replanning"));
    // Supplying a new options slice with the volatile root can't make that
    // root part of the binder's original requirement.
    let keys = plan.add_sort_keys(&[brew_expr::SortKey {
        expr: random,
        descending: false,
        nulls_first: false,
    }]);
    let changed = original.rewrite(&plan, &mut |node, ctx| {
        if let Some(sort) = node.downcast_ref::<Sort>() {
            return Ok(Arc::new(Sort { keys, exprs: vec![random], ..sort.clone() }));
        }
        if let Some(ties) = node.downcast_ref::<LimitTies>() {
            return Ok(Arc::new(LimitTies { keys, exprs: vec![random], ..ties.clone() }));
        }
        node.with_new_expressions(node.expressions(), ctx)
    });
    assert!(changed.unwrap_err().message().contains("computed LimitTies keys"));
    Ok(())
}
