use std::collections::HashSet;
use std::sync::Arc;

use brew_common::Result;
use brew_logical_planner::{Plan, Shape};
use brew_physical_planner::{
    Boundedness, Consistent, ExecutionCapabilities, PhysicalPlan, plan_physical,
};

fn closure(waits: &[Vec<u32>], root: u32) -> HashSet<u32> {
    let mut seen = HashSet::new();
    let mut stack = waits[root as usize].clone();
    while let Some(id) = stack.pop() {
        assert_ne!(id, root);
        if seen.insert(id) {
            stack.extend(&waits[id as usize]);
        }
    }
    seen
}

#[test]
fn build_order_maps_semantic_ports_before_resolving_input_indices() -> Result<()> {
    use brew_physical_planner::{BuildSide, InputOrder};
    for (side, ports, indices) in
        [(BuildSide::Left, [0, 1], [7, 3]), (BuildSide::Right, [1, 0], [3, 7])]
    {
        let order = InputOrder::BuildProbe(side);
        assert_eq!(order.ports(), ports);
        assert_eq!(order.ordered(&[7, 3])?, indices);
        assert!(order.ordered(&[7, 7]).is_err());
    }
    Ok(())
}

#[test]
fn fixed_roles_match_logical_dependency_closure_by_port() -> Result<()> {
    for (binary, probe) in [
        ("SetOp UNION ALL #2", ExecutionCapabilities::BREAKER),
        ("CrossProduct", ExecutionCapabilities::STREAM),
    ] {
        let plan = Plan::parse(&format!(
            "{binary}\n  Sort [#0.0::INTEGER ASC NULLS LAST]\n    Values #0 [x::INTEGER] rows=[[3::INTEGER]]\n  Sort [#1.0::INTEGER DESC NULLS LAST]\n    Values #1 [y::INTEGER] rows=[[4::INTEGER]]"
        ))?;
        let physical = plan_physical(&plan, plan.root())?;
        let shape = Shape::of(&plan);
        let graph = physical.execution_topology(false)?.unwrap();
        let root = graph.stage(physical.root_id())?;
        let build = root.build.unwrap();
        assert_eq!(build.input.port, 1);
        assert_eq!(root.input.unwrap().port, 0);
        assert_eq!(root.capabilities, probe);
        assert_eq!(root.output_pipeline, Some(0));
        assert_eq!(graph.dependencies().len(), shape.pipelines());
        let mut remap = vec![None; shape.pipelines()];
        remap[0] = Some(0);
        remap[build.pipeline as usize] = shape.build_pipeline(plan.root());
        let mut consumed = HashSet::new();
        let mut sources = 0;
        for stage in graph.stages() {
            let logical = physical.operator(stage.node)?.logical;
            let old = shape.pipeline(logical);
            if let Some(previous) = remap[stage.pipeline as usize].replace(old) {
                assert_eq!(previous, old);
            }
            sources += usize::from(stage.capabilities == ExecutionCapabilities::SOURCE);
            for (edge, pipeline) in stage
                .input
                .map(|e| (e, stage.pipeline))
                .into_iter()
                .chain(stage.build.map(|b| (b.input, b.pipeline)))
            {
                assert!(consumed.insert(edge.source));
                assert_eq!(edge.source, physical.input_id(stage.node, edge.port)?);
                assert_eq!(graph.stage(edge.source)?.output_pipeline, Some(pipeline));
            }
        }
        assert_eq!(sources, 2);
        assert_eq!(consumed.len() + 1, physical.nodes().len());
        assert!(!consumed.contains(&physical.root_id()));
        let old: Vec<_> = shape.all().map(|id| shape.waits_for(id).to_vec()).collect();
        let remap: Vec<_> = remap.into_iter().map(Option::unwrap).collect();
        assert_eq!(remap.iter().collect::<HashSet<_>>().len(), shape.pipelines());
        assert_eq!(closure(graph.dependencies(), 0).len() + 1, shape.pipelines());
        for id in shape.all() {
            let mapped: HashSet<_> = closure(graph.dependencies(), id)
                .into_iter()
                .map(|dep| remap[dep as usize])
                .collect();
            assert_eq!(mapped, closure(&old, remap[id as usize]));
        }
    }
    Ok(())
}

#[test]
fn inner_hash_probe_streams_after_the_physical_build_port() -> Result<()> {
    let plan = Plan::parse(concat!(
        "Join INNER on=[(#1.0::INTEGER = #0.0::INTEGER)::BOOLEAN] build=right\n",
        "  Sort [#0.0::INTEGER ASC NULLS LAST]\n",
        "    Values #0 [x::INTEGER] rows=[[1::INTEGER]]\n",
        "  Values #1 [y::INTEGER] rows=[[1::INTEGER]]"
    ))?;
    let original = plan_physical(&plan, plan.root())?;
    let mut operators = original.operators().to_vec();
    let root = operators.last_mut().unwrap();
    let mut swapped = root.node.downcast_ref::<brew_physical_planner::Join>().unwrap().clone();
    swapped.build = brew_physical_planner::BuildSide::Left;
    root.node = Arc::new(swapped);
    let changed = PhysicalPlan::new(operators, &plan)?;
    for (physical, held) in [(&original, 1), (&changed, 0), (&original, 1)] {
        let graph = physical.execution_topology_with_joins(&plan, false)?.0.unwrap();
        let root = graph.stage(physical.root_id())?;
        assert_eq!(root.capabilities, ExecutionCapabilities::STREAM);
        assert_eq!((root.pipeline, root.output_pipeline), (0, Some(0)));
        let build = root.build.unwrap();
        assert_eq!(build.pipeline, 1);
        for (input, port, pipeline) in [(build.input, held, 1), (root.input.unwrap(), 1 - held, 0)]
        {
            assert_eq!(input.port, port);
            assert_eq!(input.source, physical.input_id(root.node, port)?);
            assert_eq!(graph.stage(input.source)?.output_pipeline, Some(pipeline));
        }
        if held == 0 {
            assert_eq!(graph.dependencies(), &[vec![1], vec![2], vec![]]);
            assert!(graph.stage(original.root_id()).is_err());
        } else {
            assert_eq!(graph.dependencies(), &[vec![1, 2], vec![], vec![]]);
        }
    }
    Ok(())
}

#[test]
fn semi_and_anti_emit_the_left_input_after_probing_the_physical_build() -> Result<()> {
    use brew_physical_planner::{BuildSide, Join};

    for kind in ["SEMI", "ANTI"] {
        let plan = Plan::parse(&format!(
            "Join {kind} on=[(#1.0::INTEGER = #0.0::INTEGER)::BOOLEAN] build=left\n  Values #0 [x::INTEGER] rows=[[1::INTEGER]]\n  Values #1 [y::INTEGER] rows=[[1::INTEGER]]"
        ))?;
        let original = plan_physical(&plan, plan.root())?;
        let mut ops = original.operators().to_vec();
        let root = ops.last_mut().unwrap();
        let mut join = root.node.downcast_ref::<Join>().unwrap().clone();
        join.build = BuildSide::Right;
        root.node = Arc::new(join);
        let swapped = PhysicalPlan::new(ops, &plan)?;
        for (physical, held, role, waits) in [
            (&original, 0, ExecutionCapabilities::BREAKER, vec![vec![1], vec![2], vec![]]),
            (&swapped, 1, ExecutionCapabilities::STREAM, vec![vec![1], vec![]]),
        ] {
            assert!(physical.execution_topology(false)?.is_none());
            let graph = physical.execution_topology_with_joins(&plan, false)?.0.unwrap();
            let stage = graph.stage(physical.root_id())?;
            let build = stage.build.unwrap();
            assert_eq!(graph.dependencies(), waits);
            assert_eq!(stage.capabilities, role);
            assert_eq!(stage.output_pipeline, Some(0));
            assert_eq!((stage.pipeline, build.pipeline), if held == 0 { (1, 2) } else { (0, 1) });
            for (input, port, pipeline) in [
                (build.input, held, build.pipeline),
                (stage.input.unwrap(), 1 - held, stage.pipeline),
            ] {
                assert_eq!(input.port, port);
                assert_eq!(input.source, physical.input_id(stage.node, port)?);
                assert_eq!(graph.stage(input.source)?.output_pipeline, Some(pipeline));
            }
        }
    }
    Ok(())
}

#[test]
fn joins_without_supported_hash_probes_stay_out_of_the_graph() -> Result<()> {
    for (kind, condition) in [
        ("INNER", "(#0.0::INTEGER < #1.0::INTEGER)::BOOLEAN"),
        ("INNER", "(#0.0::INTEGER = #0.0::INTEGER)::BOOLEAN"),
        ("SEMI", "(#0.0::INTEGER < #1.0::INTEGER)::BOOLEAN"),
        ("ANTI", "(#0.0::INTEGER = #0.0::INTEGER)::BOOLEAN"),
        ("LEFT", "(#0.0::INTEGER = #1.0::INTEGER)::BOOLEAN"),
    ] {
        let plan = Plan::parse(&format!(
            "Join {kind} on=[{condition}]\n  Values #0 [x::INTEGER] rows=[[1::INTEGER]]\n  Values #1 [y::INTEGER] rows=[[2::INTEGER]]"
        ))?;
        let physical = plan_physical(&plan, plan.root())?;
        assert!(physical.execution_topology_with_joins(&plan, false)?.0.is_none());
    }
    Ok(())
}

#[test]
fn grouped_breakers_need_a_fixed_input_before_storage_lookup() -> Result<()> {
    let grouped = "Aggregate #1 groups=[#0.0::INTEGER] aggregates=[count_star()::BIGINT]";
    let scan = "TableScan memory.main.t AS t #0 [x::INTEGER]";
    let plan = Plan::parse(&format!("{grouped}\n  {scan}"))?;
    let physical = plan_physical(&plan, plan.root())?;
    assert!(physical.execution_topology(false)?.is_none());
    let graph = physical.execution_topology_with_joins(&plan, false)?.0.unwrap();
    let stage = graph.stage(physical.root_id())?;
    assert_eq!(stage.capabilities, ExecutionCapabilities::BREAKER);
    assert_eq!((stage.pipeline, stage.output_pipeline), (1, Some(0)));
    let input = stage.input.unwrap();
    assert_eq!(input.port, 0);
    assert_eq!(input.source, physical.input_id(stage.node, 0)?);
    assert_eq!(graph.stage(input.source)?.output_pipeline, Some(1));
    assert_eq!(graph.dependencies(), &[vec![1], vec![]]);

    for text in [
        format!("Aggregate #1 groups=[] aggregates=[count_star()::BIGINT]\n  {scan}"),
        format!(
            "Aggregate #1 groups=[#0.0::INTEGER] aggregates=[count(DISTINCT #0.0::INTEGER)::BIGINT]\n  {scan}"
        ),
        format!("Limit 1 offset 0\n  {grouped}\n    {scan}"),
        format!("Filter (#1.1::BIGINT > 1::BIGINT)::BOOLEAN\n  {grouped}\n    {scan}"),
        format!(
            "TopN 1 offset 0 [#2.0::BIGINT DESC NULLS LAST]\n  Project #2 [#1.1::BIGINT AS n]\n    {grouped}\n      {scan}"
        ),
        format!(
            "Aggregate #2 groups=[] aggregates=[count(#1.0::INTEGER)::BIGINT]\n  Aggregate #1 groups=[#0.0::INTEGER] aggregates=[]\n    {scan}"
        ),
    ] {
        let plan = Plan::parse(&text)?;
        let physical = plan_physical(&plan, plan.root())?;
        assert!(physical.execution_topology_with_joins(&plan, false)?.0.is_none(), "{text}");
    }
    Ok(())
}

#[test]
fn feedback_has_no_completion_edge_back_to_the_reader() -> Result<()> {
    let plan = Plan::parse(concat!(
        "TopN 1 offset 0 [#0.0::INTEGER ASC NULLS FIRST]\n",
        "  Filter (#0.0::INTEGER > 1::INTEGER)::BOOLEAN\n",
        "    TableScan memory.main.t AS t #0 [a::INTEGER]"
    ))?;
    let physical = plan_physical(&plan, plan.root())?;
    let graph = physical.execution_topology(false)?.unwrap();
    let root = graph.stage(physical.root_id())?;
    let scan = graph.stage(root.cutoff_scan.unwrap())?;
    let input = physical.input_id(root.node, 0)?;
    assert_eq!(physical.cutoff_scan(input)?, Some(scan.node));
    let subplan = physical.subplan(input, &plan)?;
    assert!(subplan.cutoff_scan(input).is_err());
    let local = subplan.cutoff_scan(subplan.root_id())?.unwrap();
    assert!(graph.stage(local).is_err());
    assert_eq!(scan.capabilities, ExecutionCapabilities::SOURCE);
    assert_eq!(scan.pipeline, root.pipeline);
    assert_eq!(graph.dependencies(), &[vec![1], vec![]]);
    Ok(())
}

#[test]
fn hidden_and_dynamic_inputs_require_whole_plan_legacy_binding() -> Result<()> {
    for body in [
        "MaterializedCte c @0 [x::INTEGER]\n    Values #0 [x::INTEGER] rows=[[1::INTEGER]]\n    CteScan c @0 #1 [x::INTEGER]",
        "Join INNER on=[]\n    Values #0 [x::INTEGER] rows=[[1::INTEGER]]\n    Values #1 [y::INTEGER] rows=[[2::INTEGER]]",
        "Aggregate #1 groups=[#0.0::INTEGER] aggregates=[]\n    Values #0 [x::INTEGER] rows=[[1::INTEGER]]",
    ] {
        let plan = Plan::parse(&format!("Limit 2 offset 0\n  {body}"))?;
        let physical = plan_physical(&plan, plan.root())?;
        assert!(physical.execution_topology(false)?.is_none());
        physical.admit_execution(false)?;
    }
    // Consistent looks like a source to ordinary inputs(), but the reducer owns hidden leaves.
    use brew_logical_planner::{Extreme, Leaf, Reducer};
    let mut plan = Plan::parse("TableScan memory.main.t AS t #0 [x::INTEGER]")?;
    let columns = plan.node(plan.root()).catalog_scan().unwrap().columns;
    let reducer = plan.add_reducer(Reducer {
        leaves: vec![Leaf { input: plan.root(), keys: vec![], parent: None }],
        classes: 0,
        extremes: vec![Extreme { leaf: 0, column: 0, max: false, fetch: None }],
    });
    let root = plan.add_node(brew_logical_planner::Consistent { index: 1, columns, reducer });
    plan.set_root(root);
    let hidden = plan_physical(&plan, root)?;
    assert!(hidden.execution_topology(false)?.is_none());
    let graph = hidden.execution_topology_with_joins(&plan, false)?.0.unwrap();
    let stage = graph.stage(hidden.root_id())?;
    assert!(stage.input.is_none() && stage.build.is_none());
    let [leaf] = graph.reduction_inputs(stage.node)? else { panic!("one collector") };
    assert_eq!(graph.dependencies(), &[vec![leaf.pipeline], vec![]]);
    assert!(graph.stage(leaf.input.root_id()).is_err());
    let rebuilt = hidden.rebuild(&plan, &mut |step| step.keep())?;
    assert!(graph.reduction_inputs(rebuilt.root_id()).is_err());
    assert_eq!(hidden.root().node.properties().boundedness, Boundedness::Unknown);
    let mut stale = hidden.root().node.downcast_ref::<Consistent>().unwrap().clone();
    stale.provided.boundedness = Boundedness::Finite;
    assert!(hidden.rewrite(&plan, &mut |_, _| Ok(Arc::new(stale.clone()))).is_err());
    Ok(())
}
