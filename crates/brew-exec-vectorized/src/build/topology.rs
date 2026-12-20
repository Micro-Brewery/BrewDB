//! Bind physical stages to per-execution counters. Shape numbers are retained for
//! EXPLAIN compatibility where available, never used as physical identity.

use super::*;
use brew_physical_planner::{
    PhysicalNodeId, PhysicalPlan,
    plan::topology::{BuildStage, ExecutionTopology},
};
use std::collections::{HashMap, HashSet};

pub(super) fn check_origins(shape: &Shape, physical: &PhysicalPlan) -> Result<()> {
    for (_, op) in physical.nodes() {
        if shape.operator_of(op.logical).is_none()
            || shape.operator_of(op.logical_output()).is_none()
        {
            return Err(Error::internal("physical origin outside the logical subtree"));
        }
    }
    Ok(())
}

struct CounterIds {
    operator: u32,
    build: Option<u32>,
}

pub(super) struct BoundTopology {
    pub(super) graph: ExecutionTopology,
    counters: Vec<CounterIds>,
    pub(super) root: PhysicalNodeId,
    leaves: HashMap<PhysicalNodeId, (PipelineRef, Vec<u32>)>,
    consumers: Vec<Option<u32>>,
    closed: Vec<bool>,
}

impl BoundTopology {
    pub(super) fn new(
        plan: &PhysicalPlan,
        graph: ExecutionTopology,
        shape: &Shape,
    ) -> Result<Self> {
        let mut used = vec![false; shape.operators() as usize];
        let mut allocate = |preferred: Option<u32>| -> Result<u32> {
            if let Some(id) = preferred
                && !std::mem::replace(&mut used[id as usize], true)
            {
                return Ok(id);
            }
            let id = u32::try_from(used.len()).map_err(|_| Error::internal("too many counters"))?;
            used.push(true);
            Ok(id)
        };

        // The outermost occurrence keeps the compatibility row. Insertions and
        // repeated origins get fresh IDs outside the entire logical namespace.
        let mut counters = Vec::with_capacity(graph.stages().len());
        for stage in graph.stages().iter().rev() {
            let origin = plan.operator(stage.node)?.logical;
            let operator = allocate(shape.operator_of(origin))?;
            let build = stage.build.map(|_| allocate(shape.gathered(origin))).transpose()?;
            counters.push(CounterIds { operator, build });
        }
        counters.reverse();

        // The hidden plans are scan/filter chains. Allocate out of the
        // same counter namespace, including when a scan origin repeats.
        let mut leaves = HashMap::new();
        let mut parents = Vec::new();
        for (stage, here) in graph.stages().iter().zip(&counters) {
            for leaf in graph.reduction_inputs(stage.node)? {
                check_origins(shape, &leaf.input)?;
                let mut parent = here.operator;
                let mut ids = Vec::with_capacity(leaf.input.operators().len());
                for op in leaf.input.operators().iter().rev() {
                    let id = allocate(shape.operator_of(op.logical))?;
                    parents.push((id, parent));
                    ids.push(id);
                    parent = id;
                }
                ids.reverse();
                leaves.insert(leaf.input.root_id(), (leaf.pipeline, ids));
            }
        }
        let mut consumers = vec![None; used.len()];
        for (id, parent) in parents {
            consumers[id as usize] = Some(parent);
        }
        for (stage, here) in graph.stages().iter().zip(&counters) {
            let inputs = plan.operator(stage.node)?.node.inputs();
            if let Some(edge) = stage.input {
                consumers[counters[inputs[edge.port]].operator as usize] = Some(here.operator);
            }
            if let (Some(build), Some(id)) = (stage.build, here.build) {
                consumers[counters[inputs[build.input.port]].operator as usize] = Some(id);
                consumers[id as usize] = Some(here.operator);
            }
        }
        let closed = vec![false; graph.dependencies().len()];
        Ok(Self { graph, counters, root: plan.root_id(), leaves, consumers, closed })
    }

    fn operator(&self, plan: &PhysicalPlan, at: usize) -> Result<(u32, PipelineRef)> {
        if plan.root_id() != self.root {
            let (pipeline, ids) = self
                .leaves
                .get(&plan.root_id())
                .ok_or_else(|| Error::internal("unknown physical input scope"))?;
            return Ok((ids[at], *pipeline));
        }
        Ok((self.counters[at].operator, self.graph.stages()[at].pipeline))
    }

    pub(super) fn consumer(&self, counter: u32) -> Option<u32> {
        self.consumers[counter as usize]
    }

    pub(super) fn build(&self, at: usize) -> Result<(u32, BuildStage)> {
        self.counters[at]
            .build
            .zip(self.graph.stages()[at].build)
            .ok_or_else(|| Error::internal("missing physical build stage"))
    }

    // The recursive builder still supplies the independently observed segment
    // edges. Bind the graph only if the same inputs actually got connected.
    pub(super) fn close(
        &mut self,
        id: PipelineRef,
        observed: &mut [PipelineRef],
    ) -> Result<&[PipelineRef]> {
        let expected = self
            .graph
            .dependencies()
            .get(id as usize)
            .ok_or_else(|| Error::internal("unknown physical pipeline"))?;
        observed.sort_unstable();
        if observed != expected.as_slice()
            || self.closed[id as usize]
            || expected.iter().any(|&dep| !self.closed[dep as usize])
        {
            return Err(Error::internal("physical pipeline dependencies disagree with binding"));
        }
        self.closed[id as usize] = true;
        Ok(expected)
    }
}

impl Building<'_, '_> {
    // Shape has one slot per logical node. A fallback cannot distinguish
    // repeated collectors or recover leaves from a replacement reducer.
    pub(super) fn check_reduction_scope(&self, physical: &PhysicalPlan) -> Result<()> {
        use brew_physical_planner::{Consistent, Explain};
        if physical.root().node.downcast_ref::<Explain>().is_some_and(|op| !op.measures_input())
            || !physical.operators().iter().any(|op| op.node.downcast_ref::<Consistent>().is_some())
        {
            return Ok(());
        }
        let mut used = HashSet::new();
        let mut hidden = Vec::new();
        for (_, op) in physical.nodes() {
            if !used.insert(op.logical) {
                return Err(Error::not_implemented("repeated origin in legacy reduction plan"));
            }
            if let Some(source) = op.node.downcast_ref::<Consistent>() {
                if self
                    .plan
                    .node(op.logical)
                    .downcast_ref::<logical::Consistent>()
                    .is_none_or(|original| original.reducer != source.reducer)
                {
                    return Err(Error::not_implemented(
                        "rewritten reducer requires physical topology",
                    ));
                }
                let waits = self.shape.waits_for(self.shape.pipeline(op.logical));
                for stage in self.plan.reduction_schedule(source.reducer)? {
                    if !waits.contains(&self.shape.pipeline(stage.input)) {
                        return Err(Error::not_implemented(
                            "unresolved reduction collector pipeline",
                        ));
                    }
                    hidden.push(stage.input);
                }
            }
        }
        while let Some(node) = hidden.pop() {
            if !used.insert(node) {
                return Err(Error::not_implemented(
                    "shared reduction input requires physical topology",
                ));
            }
            let op = self.plan.node(node);
            if let Some(source) = op.downcast_ref::<logical::Consistent>() {
                let stages = self.plan.reduction_schedule(source.reducer)?;
                hidden.extend(stages.iter().map(|stage| stage.input));
            } else {
                hidden.extend(op.inputs());
            }
        }
        Ok(())
    }

    pub(super) fn position(&self, plan: &PhysicalPlan, at: usize) -> Result<(u32, PipelineRef)> {
        let origin = plan.operators()[at].logical;
        match &self.topology {
            Some(bound) => bound.operator(plan, at),
            None => Ok((self.shape.operator(origin), self.shape.pipeline(origin))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binding_rejects_missing_duplicate_and_out_of_order_dependencies() -> Result<()> {
        let plan = Plan::parse(
            "Sort [#0.0::INTEGER ASC NULLS LAST]\n  Values #0 [x::INTEGER] rows=[[1::INTEGER]]",
        )?;
        let physical = brew_physical_planner::plan_physical(&plan, plan.root())?;
        let graph = physical.execution_topology(false)?.unwrap();
        let mut bound = BoundTopology::new(&physical, graph, &Shape::of(&plan))?;
        let rebuilt = physical.rebuild(&plan, &mut |step| step.keep())?;
        assert!(bound.operator(&rebuilt, 0).is_err());
        assert!(bound.close(ROOT, &mut [1]).is_err());
        bound.close(1, &mut [])?;
        assert!(bound.close(1, &mut []).is_err());
        assert!(bound.close(ROOT, &mut []).is_err());
        assert!(bound.close(ROOT, &mut [1, 1]).is_err());
        assert_eq!(bound.close(ROOT, &mut [1])?, [1]);
        Ok(())
    }
}
