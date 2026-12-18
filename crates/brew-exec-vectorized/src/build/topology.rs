//! Bind physical stages to per-execution counters. Shape numbers are retained for
//! EXPLAIN compatibility where available, never used as physical identity.

use super::*;
use brew_physical_planner::{
    PhysicalPlan,
    plan::topology::{BuildStage, ExecutionTopology},
};

struct CounterIds {
    operator: u32,
    build: Option<u32>,
}

pub(super) struct BoundTopology {
    pub(super) graph: ExecutionTopology,
    counters: Vec<CounterIds>,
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

        let mut consumers = vec![None; used.len()];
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
        Ok(Self { graph, counters, consumers, closed })
    }

    pub(super) fn operator(&self, at: usize) -> (u32, PipelineRef) {
        (self.counters[at].operator, self.graph.stages()[at].pipeline)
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
    pub(super) fn position(&self, at: usize, origin: NodeRef) -> (u32, PipelineRef) {
        match &self.topology {
            Some(bound) => bound.operator(at),
            None => (self.shape.operator(origin), self.shape.pipeline(origin)),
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
        assert!(bound.close(ROOT, &mut [1]).is_err());
        bound.close(1, &mut [])?;
        assert!(bound.close(1, &mut []).is_err());
        assert!(bound.close(ROOT, &mut []).is_err());
        assert!(bound.close(ROOT, &mut [1, 1]).is_err());
        assert_eq!(bound.close(ROOT, &mut [1])?, [1]);
        Ok(())
    }
}
