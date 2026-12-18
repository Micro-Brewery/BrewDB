use super::*;
use brew_exec_compiled::plan::{Rel, lower_physical};
use brew_logical_planner::{ColumnBinding, ColumnExpr, ExprRef};
use brew_physical_planner::{PhysicalPlan, plan_physical, scan_driver};

fn replace(
    plan: &Plan,
    physical: &PhysicalPlan,
    name: &str,
    roots: &[ExprRef],
) -> Result<PhysicalPlan> {
    physical.rewrite(plan, &mut |node, ctx| {
        node.with_new_expressions(if node.name() == name { roots } else { node.expressions() }, ctx)
    })
}

fn run(plan: &Plan, physical: &PhysicalPlan, refusal: Option<&str>) -> Result<Vec<Vec<Value>>> {
    let db = &DatabaseState::new();
    let execution = brew_pipeline::Execution {
        query_id: 1,
        cancel: &Cancel::new(),
        budget: brew_pipeline::Budget { memory: &Memory::unlimited(), pool: &Pool::new(1) },
        session: &Session::new(),
    };
    let seams = &brew_common::seam::Settings::new();
    let report = brew_common::metrics::Report::new();
    let ctx = brew_exec_vectorized::BuildContext::new(&db, execution, seams, &report);
    let actual = rows(
        &brew_exec_vectorized::build_physical(plan, physical, ctx)?
            .collect(execution.cancel, execution.budget.pool)?,
    );
    let host = scan_driver(plan, &db).with_physical_plan(physical);
    if let Some(name) = refusal {
        assert_eq!(lower_physical(physical, plan).unwrap_err().what, name);
        let refused =
            compile_physical(physical, plan, Some(&host), execution.cancel, Options::default());
        assert_eq!(refused.expect_err("unsupported plan").what, name);
    } else {
        for tier in [Tier::Interp, Tier::Direct, Tier::Clif].into_iter().filter(|t| t.built()) {
            let compiled = compile_physical(
                physical,
                plan,
                Some(&host),
                execution.cancel,
                Options { tier, ..Options::default() },
            )
            .expect("supported plan");
            let result = compiled.run(Under { execution, seams, host: &host })?;
            assert_eq!(rows(&result.chunks), actual);
        }
    }
    Ok(actual)
}

#[test]
fn values_and_literal_limit_keep_independent_rows_in_both_backends() -> Result<()> {
    let mut plan = Plan::parse(
        "Limit 1 offset 1\n  Values #0 [i::INTEGER] rows=[[1::INTEGER], [2::INTEGER]]",
    )?;
    let original = plan_physical(&plan, plan.root())?;
    let [one, two] = *original.operators()[0].node.expressions() else { unreachable!() };
    let first = replace(&plan, &original, "Values", &[two, one])?;
    let three = plan.add_constant(Value::Integer(3));
    let second = replace(&plan, &original, "Values", &[one, three])?;
    for (physical, expected) in
        [(&first, 1), (&original, 2), (&second, 3), (&first, 1), (&original, 2)]
    {
        let Rel::Limit { input, count: Some(1), offset: 1 } =
            lower_physical(physical, &plan).unwrap()
        else {
            panic!("literal limit")
        };
        let Rel::Values { rows, .. } = *input else { panic!("values") };
        assert_eq!(rows[1], [Value::Integer(expected)]);
        assert_eq!(run(&plan, physical, None)?, vec![vec![Value::Integer(expected)]]);
    }
    let computed =
        Plan::parse("Values #0 [i::BOOLEAN] rows=[[(1::INTEGER = 1::INTEGER)::BOOLEAN]]")?;
    assert_eq!(
        run(&computed, &plan_physical(&computed, computed.root())?, Some("Values"))?,
        vec![vec![Value::Boolean(true)]]
    );
    Ok(())
}

#[test]
fn window_distances_order_and_calls_use_the_current_roots() -> Result<()> {
    let mut plan = Plan::parse(concat!(
        "Window #1 partition=[] order=[#0.0::INTEGER ASC NULLS LAST] frame=ROWS 1::INTEGER PRECEDING TO CURRENT ROW EXCLUDE NO OTHERS expressions=[min(#0.0::INTEGER)::INTEGER, max(#0.0::INTEGER)::INTEGER]\n",
        "  Values #0 [a::INTEGER, b::INTEGER] rows=[[1::INTEGER, 3::INTEGER], [2::INTEGER, 2::INTEGER], [3::INTEGER, 1::INTEGER]]"
    ))?;
    let original = plan_physical(&plan, plan.root())?;
    let [order, offset, min, max] = *original.root().node.expressions() else { unreachable!() };
    let zero = plan.add_constant(Value::Integer(0));
    let b = plan.add_expression(ColumnExpr::new(ColumnBinding::new(0, 1)), LogicalType::Integer);
    let first = replace(&plan, &original, "Window", &[order, zero, min, max])?;
    let second = replace(&plan, &original, "Window", &[b, offset, max, min])?;
    for (physical, expected) in
        [(&first, [1, 2, 3]), (&original, [1, 1, 2]), (&second, [2, 3, 3]), (&original, [1, 1, 2])]
    {
        let mut rows = run(&plan, physical, Some("Window"))?;
        rows.sort_by_key(|row| row[0].as_i64());
        assert_eq!(
            rows.iter().map(|row| row[2].clone()).collect::<Vec<_>>(),
            expected.map(Value::Integer)
        );
    }
    Ok(())
}

#[test]
fn grouping_sets_rebind_keys_and_calls_around_the_mask() -> Result<()> {
    let mut plan = Plan::parse(concat!(
        "GroupingSets #1 groups=[#0.0::INTEGER] sets=[[0], []] aggregates=[min(#0.0::INTEGER)::INTEGER, max(#0.1::INTEGER)::INTEGER]\n",
        "  Values #0 [a::INTEGER, b::INTEGER] rows=[[1::INTEGER, 8::INTEGER], [2::INTEGER, 8::INTEGER]]"
    ))?;
    let original = plan_physical(&plan, plan.root())?;
    let [_, min, max] = *original.root().node.expressions() else { unreachable!() };
    let b = plan.add_expression(ColumnExpr::new(ColumnBinding::new(0, 1)), LogicalType::Integer);
    let changed = replace(&plan, &original, "GroupingSets", &[b, max, min])?;
    for (physical, count, first) in [(&changed, 2, 8), (&original, 3, 1), (&changed, 2, 8)] {
        let actual = run(&plan, physical, Some("GroupingSets"))?;
        assert_eq!(actual.len(), count);
        let total = actual.iter().find(|row| row[1] == Value::BigInt(1)).unwrap();
        assert_eq!(total[2], Value::Integer(first));
    }
    Ok(())
}

#[test]
fn dynamic_limits_and_percent_keep_their_own_bound_slots() -> Result<()> {
    for (name, header, count) in [
        ("Limit", "Limit #0.1::BIGINT offset #0.2::BIGINT", 2),
        ("LimitPercent", "LimitPercent #0.1::BIGINT% offset #0.2::BIGINT", 50),
    ] {
        let mut plan = Plan::parse(&format!(
            "{header}\n  Values #0 [i::INTEGER, n::BIGINT, m::BIGINT] rows=[[1::INTEGER, {count}::BIGINT, 0::BIGINT], [2::INTEGER, {count}::BIGINT, 0::BIGINT]]"
        ))?;
        let original = plan_physical(&plan, plan.root())?;
        let n = plan.add_constant(Value::BigInt(if count == 2 { 1 } else { 100 }));
        let offset = plan.add_constant(Value::BigInt(1));
        let changed = replace(&plan, &original, name, &[n, offset])?;
        assert_eq!(run(&plan, &changed, Some(name))?[0][0], Value::Integer(2));
        assert_eq!(run(&plan, &original, Some(name))?[0][0], Value::Integer(1));
    }
    Ok(())
}

#[test]
fn ties_follow_the_rewritten_sort_or_require_replanning() -> Result<()> {
    let mut plan = Plan::parse(concat!(
        "LimitTies [#0.0::INTEGER ASC NULLS LAST] count 1 offset 0\n",
        "  Sort [#0.0::INTEGER ASC NULLS LAST]\n",
        "    Values #0 [a::INTEGER, b::INTEGER] rows=[[1::INTEGER, 8::INTEGER], [2::INTEGER, 8::INTEGER]]"
    ))?;
    let original = plan_physical(&plan, plan.root())?;
    let b = plan.add_expression(ColumnExpr::new(ColumnBinding::new(0, 1)), LogicalType::Integer);
    assert!(replace(&plan, &original, "LimitTies", &[b]).is_err());
    assert!(replace(&plan, &original, "Sort", &[b]).is_err());
    let changed = original.rewrite(&plan, &mut |node, ctx| {
        if matches!(node.name(), "LimitTies" | "Sort") {
            node.with_new_expressions(&[b], ctx)
        } else {
            node.with_new_expressions(node.expressions(), ctx)
        }
    })?;
    assert_eq!(run(&plan, &changed, Some("LimitTies"))?.len(), 2);
    assert_eq!(run(&plan, &original, Some("LimitTies"))?.len(), 1);
    Ok(())
}

#[test]
fn lateral_and_standalone_series_evaluate_the_replacement_argument() -> Result<()> {
    for (text, refusal) in [
        ("TableFunction range args=[2::BIGINT] #0 [range::BIGINT]", "Scan"),
        (
            "LateralFunction range args=[#0.0::BIGINT] #1 [range::BIGINT]\n  Values #0 [n::BIGINT] rows=[[2::BIGINT]]",
            "LateralFunction",
        ),
    ] {
        let mut plan = Plan::parse(text)?;
        let original = plan_physical(&plan, plan.root())?;
        let n = plan.add_constant(Value::BigInt(4));
        let changed = replace(&plan, &original, original.root().node.name(), &[n])?;
        assert_eq!(run(&plan, &changed, Some(refusal))?.len(), 4);
        assert_eq!(run(&plan, &original, Some(refusal))?.len(), 2);
    }
    Ok(())
}

#[test]
fn metadata_cursor_reads_rewritten_constants_before_opening_the_device() -> Result<()> {
    let mut functions = brew_functions::common::FunctionRegistry::default();
    brew_system_tables::register_builtins(&mut functions)?;
    let mut plan = Plan::parse_with_table_functions(
        "TableFunction brew_device_card args=['unused'::VARCHAR, 0::BIGINT] #0 [name::VARCHAR]",
        functions.view().tables(),
        Default::default(),
    )?;
    let original = plan_physical(&plan, plan.root())?;
    let path = original.root().node.expressions()[0];
    let bad = plan.add_constant(Value::BigInt(-1));
    let changed = replace(&plan, &original, original.root().node.name(), &[path, bad])?;
    for (physical, n) in [(&changed, -1), (&original, 0)] {
        assert_eq!(lower_physical(physical, &plan).unwrap_err().what, "Scan");
        let error = run(&plan, physical, Some("Scan")).unwrap_err();
        assert!(error.message().contains(&format!("cannot run {n} iterations")), "{error}");
    }
    Ok(())
}

#[test]
fn distinct_uses_the_replacement_key() -> Result<()> {
    let mut plan = Plan::parse(
        "Distinct on=[#0.0::INTEGER]\n  Values #0 [a::INTEGER, b::INTEGER] rows=[[1::INTEGER, 8::INTEGER], [2::INTEGER, 8::INTEGER]]",
    )?;
    let original = plan_physical(&plan, plan.root())?;
    let b = plan.add_expression(ColumnExpr::new(ColumnBinding::new(0, 1)), LogicalType::Integer);
    let changed = replace(&plan, &original, "Distinct", &[b])?;
    assert_eq!(run(&plan, &changed, Some("Distinct"))?.len(), 1);
    assert_eq!(run(&plan, &original, Some("Distinct"))?.len(), 2);
    Ok(())
}
