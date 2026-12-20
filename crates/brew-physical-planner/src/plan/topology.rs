//! Static pipeline boundaries for plans whose execution roles are known before binding.
//! The validated tree supplies data edges. Only completion edges enter the pipeline DAG.

use crate::operators::join::JoinDependencies;
use crate::{ExecutionCapabilities, InputOrder, PhysicalNodeId, PhysicalPlan};
use brew_common::{Error, Result};
use brew_logical_planner::{PipelineRef, Plan, ROOT};
use std::collections::HashMap;
use std::sync::Arc;

/// A data edge. Ports retain semantic order even when execution starts on the right.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StageInput {
    /// Position in the operator's inputs.
    pub port: usize,
    /// Physical occurrence providing the rows.
    pub source: PhysicalNodeId,
}

/// The sink that prepares shared state before a binary operator probes it.
#[derive(Debug, Clone, Copy)]
pub struct BuildStage {
    /// Held input.
    pub input: StageInput,
    /// Pipeline ending at this sink.
    pub pipeline: PipelineRef,
}

/// Binding of one physical occurrence, including the optional build before its probe.
/// A breaker has one state shared by its sink and the source reading its finalized output.
#[derive(Debug, Clone, Copy)]
pub struct ExecutionStage {
    /// State owner. Its operator carries the logical origin and any fused predicate.
    pub node: PhysicalNodeId,
    /// Unary role, or the role of the probe for a binary operator.
    pub capabilities: ExecutionCapabilities,
    /// Unary or driving input. Absent for a leaf source.
    pub input: Option<StageInput>,
    /// Build state consumed by this probe.
    pub build: Option<BuildStage>,
    /// Pipeline running this operator (the sink for a breaker).
    pub pipeline: PipelineRef,
    /// Same pipeline for streams, dependent reader for breakers, none for a terminal sink.
    pub output_pipeline: Option<PipelineRef>,
    /// Optional TopN feedback destination. Never a completion dependency.
    pub cutoff_scan: Option<PhysicalNodeId>,
}

/// One hidden scan ending at a reducer collector. Each occurrence has
/// its own physical scope but shares the enclosing pipeline namespace.
#[derive(Debug, Clone)]
pub struct ReductionStage {
    /// The scan and any filters it did not absorb.
    pub input: Arc<PhysicalPlan>,
    /// Pipeline ending in this collector.
    pub pipeline: PipelineRef,
}

/// Pure statement-local dependencies. No cursors, buffers or runtime counters.
#[derive(Debug)]
pub struct ExecutionTopology {
    stages: Vec<ExecutionStage>,
    waits: Vec<Vec<PipelineRef>>,
    reductions: HashMap<PhysicalNodeId, Vec<ReductionStage>>,
}

impl ExecutionTopology {
    /// One entry per operator in physical storage order.
    #[must_use]
    pub fn stages(&self) -> &[ExecutionStage] {
        &self.stages
    }

    /// Look up a binding in its original plan scope.
    ///
    /// # Errors
    /// Reject an occurrence from another plan, including a rebuild.
    pub fn stage(&self, node: PhysicalNodeId) -> Result<&ExecutionStage> {
        self.stages
            .get(node.index)
            .filter(|s| s.node == node)
            .ok_or_else(|| Error::internal("stage belongs to a different physical plan"))
    }

    /// Direct prerequisites in pipeline ID order, beginning with the root.
    #[must_use]
    pub fn dependencies(&self) -> &[Vec<PipelineRef>] {
        &self.waits
    }

    /// Hidden collectors in leaf order, scoped to the physical source occurrence.
    ///
    /// # Errors
    /// Reject an occurrence from another plan.
    pub fn reduction_inputs(&self, node: PhysicalNodeId) -> Result<&[ReductionStage]> {
        self.stage(node)?;
        Ok(self.reductions.get(&node).map_or(&[], Vec::as_slice))
    }

    // Each fresh pipeline is reachable from ROOT. The only additional
    // edges are within one reducer, strictly towards earlier collectors.
    fn reduction(
        &mut self,
        plan: &Plan,
        node: PhysicalNodeId,
        source: &crate::Consistent,
        output: PipelineRef,
    ) -> Result<bool> {
        let schedule = plan.reduction_schedule(source.reducer)?;
        let Some(plans) = source.plan_inputs(plan, schedule)? else { return Ok(false) };
        let mut inputs: Vec<ReductionStage> = Vec::with_capacity(schedule.len());
        for (input, stage) in plans.into_iter().zip(schedule) {
            let pipeline = self.prerequisite(output)?;
            for &before in &stage.after {
                self.waits[pipeline as usize].push(inputs[before].pipeline);
            }
            inputs.push(ReductionStage { input: Arc::new(input), pipeline });
        }
        self.reductions.insert(node, inputs);
        Ok(true)
    }

    fn prerequisite(&mut self, reader: PipelineRef) -> Result<PipelineRef> {
        let id = PipelineRef::try_from(self.waits.len())
            .map_err(|_| Error::internal("too many physical pipelines"))?;
        self.waits.push(Vec::new());
        self.waits[reader as usize].push(id);
        Ok(id)
    }
}

impl PhysicalPlan {
    /// Describe fixed execution roles before opening resources. A plan with any dynamic,
    /// hidden or separately scoped inputs returns None for whole-plan legacy admission.
    ///
    /// # Errors
    /// Reject invalid execution capabilities, ports or terminal placement.
    pub fn execution_topology(&self, allow_terminal: bool) -> Result<Option<ExecutionTopology>> {
        self.topology(allow_terminal, None)
    }

    /// Resolve reducers, ordinary hash probes and grouped breakers against the statement's expression owner.
    /// A binder using sibling walks must rule them out before installing this graph.
    /// Keep their key splits even when a different node requires legacy binding.
    ///
    /// # Errors
    /// Reject invalid execution capabilities, ports or terminal placement.
    pub fn execution_topology_with_joins(
        &self,
        plan: &Plan,
        allow_terminal: bool,
    ) -> Result<(Option<ExecutionTopology>, Vec<JoinDependencies>)> {
        let mut joins = self.join_dependencies(plan);
        let graph = self.topology(allow_terminal, Some((plan, &mut joins)))?;
        Ok((graph, joins))
    }

    fn topology(
        &self,
        allow_terminal: bool,
        mut joins: Option<(&Plan, &mut [JoinDependencies])>,
    ) -> Result<Option<ExecutionTopology>> {
        let len = self.operators().len();
        let mut graph = ExecutionTopology {
            stages: Vec::with_capacity(len),
            waits: vec![vec![]],
            reductions: HashMap::new(),
        };
        // PhysicalPlan validates single consumption and child-before-parent order.
        // Walking backwards assigns each output pipeline before visiting its producer.
        let mut outputs = vec![ROOT; len];
        for (at, op) in self.operators().iter().enumerate().rev() {
            let node = self.node_id(at);
            let operator = &op.node;
            if let Some(source) = operator.downcast_ref::<crate::Consistent>() {
                let Some((plan, _)) = &joins else { return Ok(None) };
                if !graph.reduction(plan, node, source, outputs[at])? {
                    return Ok(None);
                }
            }
            if operator.downcast_ref::<crate::CteScan>().is_some()
                || operator.downcast_ref::<crate::Explain>().is_some()
                || operator.downcast_ref::<crate::DependentJoin>().is_some()
            {
                return Ok(None);
            }
            if let Some(aggregate) = operator.downcast_ref::<crate::Aggregate>() {
                let Some((plan, _)) = &joins else { return Ok(None) };
                if !aggregate.requires_grouped_input(plan, self.operators(), at) {
                    return Ok(None);
                }
            }
            let input = |port| self.input_id(node, port).map(|source| StageInput { port, source });
            let (capabilities, driving, held) = match operator.input_order() {
                Some(order @ InputOrder::BuildProbe(_)) => {
                    let [build, probe_port] = order.ports();
                    let probe = if let Some(join) = operator.downcast_ref::<crate::Join>() {
                        let Some((plan, facts)) = &mut joins else { return Ok(None) };
                        let schema = |port: usize| self.operators()[join.inputs[port]].output();
                        let Some(role) = facts[at].plan_probe(
                            plan,
                            node,
                            join,
                            schema(build),
                            schema(probe_port),
                        ) else {
                            return Ok(None);
                        };
                        role
                    } else if operator.downcast_ref::<crate::CrossProduct>().is_some() {
                        ExecutionCapabilities::STREAM
                    } else if let Some(set) = operator.downcast_ref::<crate::SetOp>() {
                        if set.can_stream(self, at) {
                            ExecutionCapabilities::STREAM
                        } else {
                            ExecutionCapabilities::BREAKER
                        }
                    } else {
                        return Ok(None);
                    };
                    (probe, Some(input(probe_port)?), Some(input(build)?))
                }
                Some(_) => return Ok(None),
                None => {
                    let kind = operator.execution_capabilities()?;
                    kind.validate_inputs(
                        operator.inputs().len(),
                        allow_terminal && node == self.root_id(),
                    )?;
                    if matches!(
                        kind,
                        ExecutionCapabilities::STATIC | ExecutionCapabilities::PASS_THROUGH
                    ) {
                        return Ok(None);
                    }
                    (
                        kind,
                        (kind != ExecutionCapabilities::SOURCE).then(|| input(0)).transpose()?,
                        None,
                    )
                }
            };
            let output = outputs[at];
            let pipeline = if capabilities == ExecutionCapabilities::BREAKER {
                graph.prerequisite(output)?
            } else {
                output
            };
            if let Some(edge) = driving {
                outputs[edge.source.index] = pipeline;
            }
            let build = if let Some(edge) = held {
                let pipeline = graph.prerequisite(pipeline)?;
                outputs[edge.source.index] = pipeline;
                Some(BuildStage { input: edge, pipeline })
            } else {
                None
            };
            graph.stages.push(ExecutionStage {
                node,
                capabilities,
                input: driving,
                build,
                pipeline,
                output_pipeline: (capabilities != ExecutionCapabilities::SINK).then_some(output),
                cutoff_scan: match (operator.downcast_ref::<crate::TopN>(), driving) {
                    (Some(_), Some(edge)) => self.cutoff_scan(edge.source)?,
                    _ => None,
                },
            });
        }
        graph.stages.reverse();
        Ok(Some(graph))
    }

    /// Resolve the scan reachable from a TopN's input through filters and projections.
    /// Legacy binding and external TopN sinks use the same route as the graph.
    /// This only identifies a candidate. Binding still has to prove the ordering key.
    ///
    /// # Errors
    /// Reject a foreign input or a missing unary port.
    pub fn cutoff_scan(&self, mut input: PhysicalNodeId) -> Result<Option<PhysicalNodeId>> {
        loop {
            let op = &self.operator(input)?.node;
            if op.downcast_ref::<crate::Project>().is_some()
                || op.downcast_ref::<crate::Filter>().is_some()
            {
                input = self.input_id(input, 0)?;
            } else {
                return Ok(op.downcast_ref::<crate::TableScan>().map(|_| input));
            }
        }
    }
}
