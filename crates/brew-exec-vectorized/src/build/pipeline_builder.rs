//! Builds execution pipelines from executable physical operators produced by
//! `brew_physical_planner`.

use super::*;
use brew_physical_planner::{
    Aggregate, ExecutionCapabilities, OperatorStates, PhysicalNodeId, PhysicalOperator,
    PhysicalOperatorVisitor, PhysicalPlan, PrepareContext, Project, TopN,
};

/// A grouped aggregate may evaluate whole columns before excluding dropped rows.
/// Volatile expressions must see only retained rows, even if a different expression
/// fails and AggregateSink::read retries after settling the selection.
fn can_mark_input(plan: &Plan, physical: &PhysicalPlan, aggregate: &Aggregate) -> Result<bool> {
    let (groups, calls) = aggregate.effective_expressions()?;
    let input = &physical.operators()[aggregate.input].node;
    let is_filter = input.downcast_ref::<brew_physical_planner::Filter>().is_some()
        || input
            .downcast_ref::<brew_physical_planner::TableScan>()
            .is_some_and(|scan| scan.predicate.is_some());
    Ok(is_filter
        && !groups.is_empty()
        && calls
            .iter()
            .all(|&root| plan.expr_as::<AggregateExpr>(root).is_some_and(|call| !call.distinct))
        && !groups
            .iter()
            .chain(calls)
            .any(|&root| brew_logical_planner::optimizer::volatile(plan, root)))
}

/// What the immediate consumer permits on a single physical input edge.
#[derive(Default)]
pub(super) struct InputOptions<'c, 'a> {
    marking: bool,
    /// The consumer runs this predicate itself. Only a direct scan may use its bounds.
    pub(super) pruning: Option<ExprRef>,
    /// Borrow the producer's channel until the chosen scan takes its own handle.
    pub(super) cutoff: Option<&'c (PhysicalNodeId, Arc<Cutoff>)>,
    /// The immediate join may place exact rows. Earlier joins can only restrict them.
    pub(super) sideways: Option<Arc<Sideways<'a>>>,
    pub(super) above: Vec<Arc<Sideways<'a>>>,
}

impl<'a> InputOptions<'_, 'a> {
    /// Only Filter and Project pass both kinds of feedback. Static bounds
    /// and marking always stop at their immediate input.
    fn forward(&mut self) -> Self {
        Self {
            cutoff: self.cutoff,
            sideways: self.sideways.take(),
            above: std::mem::take(&mut self.above),
            ..Self::default()
        }
    }

    /// Only the physical driving port can inherit filters. Reserve the
    /// immediate slot for the join's own filter.
    fn through_join(&mut self, node: &dyn PhysicalOperator, driving: usize) -> Self {
        let mut input = Self::default();
        if sideways::through_physical(node) == Some(driving) {
            input.above = std::mem::take(&mut self.above);
            input.above.extend(self.sideways.take());
        }
        input
    }
}

/// A terminal operator already owns its consumer. Only an open segment needs a root.
pub(super) enum PreparedRoot<'a> {
    Open(Segment<'a>),
    Terminal(BoundSchema),
}

struct PreparedExecution<'a> {
    /// A CTE scan waits for the same definition it opened a reader on.
    filling: Option<PipelineRef>,
    below: Option<Segment<'a>>,
    role: OperatorStates<'a>,
    counters: Option<Arc<Counters>>,
}

impl<'a> PreparedRoot<'a> {
    fn into_segment(self) -> Result<Segment<'a>> {
        match self {
            Self::Open(segment) => Ok(segment),
            Self::Terminal(_) => Err(Error::internal("expected a row-producing pipeline")),
        }
    }
}

impl<'a> Building<'a, '_> {
    pub(super) fn prepare_root(
        &mut self,
        reference: NodeRef,
        allow_terminal: bool,
        mode: RootMode<'_, 'a>,
        cutoff: Option<Arc<Cutoff>>,
        handoffs: &[Handoff<'a>],
    ) -> Result<PreparedRoot<'a>> {
        match mode {
            RootMode::Insert(physical, state) => {
                self.insert = Some(state);
                self.prepare_plan(physical, allow_terminal, InputOptions::default())
            }
            RootMode::Planned(physical, statistics) => {
                self.aggregate_statistics = statistics;
                self.prepare_plan(physical, allow_terminal, InputOptions::default())
            }
            RootMode::Execute => {
                self.prepare_physical(reference, allow_terminal, cutoff, handoffs, None)
            }
            RootMode::PruneFilter => {
                let Some(logical::Filter { input, predicate }) =
                    self.plan.node(reference).downcast_ref::<logical::Filter>().copied()
                else {
                    return Err(Error::internal("a pruned scan whose root is not a filter"));
                };
                self.prepare_physical(input, false, cutoff, handoffs, Some(predicate))
            }
        }
    }

    fn prepare_physical(
        &mut self,
        reference: NodeRef,
        allow_terminal: bool,
        cutoff: Option<Arc<Cutoff>>,
        handoffs: &[Handoff<'a>],
        pruning: Option<ExprRef>,
    ) -> Result<PreparedRoot<'a>> {
        let physical = brew_physical_planner::plan_physical(self.plan, reference)?;
        // A caller-owned TopCut is already armed. Its input is this plan's root.
        let feedback = match cutoff {
            Some(cutoff) => physical.cutoff_scan(physical.root_id())?.map(|scan| (scan, cutoff)),
            None => None,
        };
        let mut handoffs = handoffs.iter().map(Handoff::filter);
        let options = InputOptions {
            pruning,
            cutoff: feedback.as_ref(),
            sideways: handoffs.next(),
            above: handoffs.collect(),
            ..Default::default()
        };
        let segment = self.prepare_plan(&physical, allow_terminal, options)?;
        #[cfg(test)]
        tests::record_prepared_plan(reference);
        Ok(segment)
    }

    fn prepare_plan(
        &mut self,
        physical: &PhysicalPlan,
        allow_terminal: bool,
        options: InputOptions<'_, 'a>,
    ) -> Result<PreparedRoot<'a>> {
        // Admit the complete graph before a cursor opens or any expression runs.
        let (graph, joins) = physical.execution_topology_with_joins(self.plan, allow_terminal)?;
        // A sibling walk replaces a build subtree and can fuse two joins.
        // Decide before binding any scans, while the whole plan can still use Shape.
        let graph = graph.filter(|_| {
            !self.session.rules().enabled(Rule::GraphReduction)
                || !joins
                    .iter()
                    .any(|facts| facts.sibling_walk(self.plan, self.catalog, physical).is_some())
        });
        self.bind_plan(physical, allow_terminal, graph, joins, options)
    }

    fn bind_plan(
        &mut self,
        physical: &PhysicalPlan,
        allow_terminal: bool,
        graph: Option<brew_physical_planner::plan::topology::ExecutionTopology>,
        dependencies: Vec<JoinDependencies>,
        options: InputOptions<'_, 'a>,
    ) -> Result<PreparedRoot<'a>> {
        let root_idx = physical.operators().len() - 1;
        topology::check_origins(&self.shape, physical)?;
        let terminal = if let Some(graph) = graph {
            let terminal = graph.stage(physical.root_id())?.output_pipeline.is_none();
            self.topology = Some(topology::BoundTopology::new(physical, graph, &self.shape)?);
            terminal
        } else {
            let (terminal, breakers) = physical.admit_execution(allow_terminal)?;
            if !breakers.is_empty() {
                let extra_breakers = breakers
                    .into_iter()
                    .map(|id| physical.operator(id).map(|op| op.logical))
                    .collect::<Result<Vec<_>>>()?;
                self.shape = Shape::under_with_breakers(
                    self.plan,
                    physical.root().logical_output(),
                    &extra_breakers,
                );
            }
            self.check_reduction_scope(physical)?;
            for id in self.shape.all() {
                self.report.pipeline(id);
                for &before in self.shape.waits_for(id) {
                    self.report.depends(id, before);
                }
            }
            terminal
        };
        for (op, facts) in physical.operators().iter().zip(&dependencies) {
            if op.node.downcast_ref::<brew_physical_planner::LinkJoin>().is_some()
                && !facts.can_lookup_link()
            {
                return Err(Error::not_implemented("physical LinkJoin lookup requires replanning"));
            }
        }
        let outer = std::mem::replace(&mut self.join_dependencies, dependencies);
        let segment = if terminal {
            let PreparedExecution { below, role: state, counters, .. } = self.prepare_execution(
                physical,
                root_idx,
                ExecutionCapabilities::SINK,
                InputOptions::default(),
            )?;
            let sink = state.sink.ok_or_else(|| Error::internal("missing terminal sink"))?;
            let below = below.ok_or_else(|| Error::internal("missing terminal input"))?;
            self.close(
                below,
                ROOT,
                brew_pipeline::watch_sink(
                    sink,
                    counters.ok_or_else(|| Error::internal("missing operator counters"))?,
                ),
            )?;
            PreparedRoot::Terminal(physical.root().output().clone())
        } else {
            PreparedRoot::Open(self.lower_input(physical, root_idx, options)?)
        };
        self.join_dependencies = outer;
        Ok(segment)
    }

    fn lower_physical_node(&mut self, physical: &PhysicalPlan, at: usize) -> Result<Segment<'a>> {
        self.lower_input(physical, at, InputOptions::default())
    }

    /// Only filters and projections forward a cutoff. Marking and static bounds
    /// apply to one edge, even when a child shares its parent's logical origin.
    fn lower_input(
        &mut self,
        physical: &PhysicalPlan,
        at: usize,
        options: InputOptions<'_, 'a>,
    ) -> Result<Segment<'a>> {
        let operator = &physical.operators()[at];
        let reference = operator.logical;
        let (id, pipeline) = self.position(physical, at)?;

        struct LowerVisitor<'b, 'a, 's> {
            builder: &'b mut Building<'a, 's>,
            physical: &'b PhysicalPlan,
            at: usize,
            reference: NodeRef,
            id: u32,
            pipeline: u32,
            options: InputOptions<'b, 'a>,
            out: Option<Result<Segment<'a>>>,
        }

        impl<'a> LowerVisitor<'_, 'a, '_> {
            fn lower_executable(&mut self) -> Result<Segment<'a>> {
                self.builder.lower_executable_operator(
                    self.physical,
                    self.at,
                    std::mem::take(&mut self.options),
                )
            }
        }

        impl<'a> PhysicalOperatorVisitor for LowerVisitor<'_, 'a, '_> {
            fn visit_dummy(&mut self, _: &brew_physical_planner::Dummy) {
                self.out = Some(self.lower_executable());
            }

            fn visit_explain(&mut self, explain_op: &brew_physical_planner::Explain) {
                self.out = Some((|| {
                    if !explain_op.measures_input() {
                        let (source, schema) = explain::build_static_explain(
                            self.builder.plan,
                            self.physical,
                            explain_op,
                            self.builder.catalog,
                            self.builder.seams,
                            self.builder.explain,
                            self.builder.session,
                        )?;
                        let counters = self.builder.watch(
                            self.reference,
                            self.id,
                            self.pipeline,
                            "Explain",
                            None,
                        );
                        return Ok(Segment::new(Arc::new(Watched::new(source, counters)), schema));
                    }

                    // EXPLAIN ANALYZE: normal unary Sink + Source pipeline breaker over the child
                    // physical plan, collecting child operator metrics in-place with zero callback.
                    let table_columns = explain::collect_table_columns(
                        self.builder.plan,
                        explain_op.logical_input,
                        self.builder.catalog,
                    );
                    let child_report = Arc::new(Report::new());
                    let child_shape = Shape::under(self.builder.plan, explain_op.logical_input);
                    for pipeline in child_shape.all() {
                        child_report.pipeline(pipeline);
                        for waits_for in child_shape.waits_for(pipeline) {
                            child_report.depends(pipeline, *waits_for);
                        }
                    }
                    let child_offset = self
                        .builder
                        .pipeline_offset
                        .saturating_add(u32::try_from(self.builder.shape.pipelines()).unwrap_or(1));
                    let building_child = brew_common::metrics::Span::start();
                    let (child_reads, child_done, child_drivers, source) = {
                        let mut child = Building {
                            join_dependencies: self.builder.join_dependencies.clone(),
                            aggregate_statistics: Default::default(),
                            insert: None,
                            plan: self.builder.plan,
                            catalog: self.builder.catalog,
                            cancel: self.builder.cancel,
                            memory: self.builder.memory,
                            seams: self.builder.seams,
                            session: self.builder.session,
                            report: &child_report,
                            explain: None,
                            force_profiling: true,
                            pipeline_offset: child_offset,
                            shape: child_shape,
                            topology: None,
                            done: Vec::new(),
                            reads: false,
                            drivers: Vec::new(),
                            armed: Vec::new(),
                            held: Vec::new(),
                        };
                        let below = child.lower_physical_node(self.physical, explain_op.input)?;
                        let (build_wall_ns, build_cpu_ns) = building_child.stop();
                        let (sink, source) = explain::build_analyze_pair(explain::AnalyzeBuild {
                            plan: self.builder.plan,
                            explain_op,
                            table_columns,
                            seams: self.builder.seams,
                            session: self.builder.session,
                            memory: self.builder.memory,
                            metadata: self.builder.explain,
                            report: Arc::clone(&child_report),
                            build_wall_ns,
                            build_cpu_ns,
                        });
                        child.close(below, ROOT, Arc::new(sink))?;
                        (child.reads, child.done, child.drivers, source)
                    };
                    self.builder.reads |= child_reads;
                    self.builder.done.extend(child_done);
                    self.builder.drivers.extend(child_drivers);
                    let schema = explain_op.output.clone();
                    let counters = self.builder.watch(
                        self.reference,
                        self.id,
                        self.pipeline,
                        "ExplainAnalyze",
                        None,
                    );
                    Ok(Segment::reading(
                        Arc::new(Watched::new(source, counters)),
                        schema,
                        child_offset.saturating_sub(self.builder.pipeline_offset),
                    ))
                })());
            }

            fn visit_values(&mut self, _: &brew_physical_planner::Values) {
                self.out = Some(self.lower_executable());
            }

            fn visit_lateral_function(&mut self, _: &brew_physical_planner::LateralFunction) {
                self.out = Some(self.lower_executable());
            }

            fn visit_fetch(&mut self, _: &brew_physical_planner::Fetch) {
                self.out = Some(self.lower_executable());
            }

            fn visit_filter(&mut self, filter_op: &brew_physical_planner::Filter) {
                self.out = Some((|| {
                    let operator = &self.physical.operators()[self.at];
                    let plan = self.builder.plan;
                    let pruning = plan
                        .node(self.reference)
                        .is::<logical::Filter>()
                        .then_some(filter_op.predicate);
                    let below = self.builder.lower_input(
                        self.physical,
                        filter_op.input,
                        InputOptions { pruning, ..self.options.forward() },
                    )?;
                    let counters = self.builder.watch_doing(
                        self.reference,
                        None,
                        self.id,
                        self.pipeline,
                        operator.node.execution_name(),
                        operator.node.source_name(),
                    );
                    let schema = below.schema.clone();
                    let context = PrepareContext {
                        plan: self.builder.plan,
                        logical: self.reference,
                        inputs: &[&schema],
                        seams: self.builder.seams,
                        session: self.builder.session,
                        marking: self.options.marking,
                    };
                    let role = operator.node.clone().create_state(&context)?;
                    let OperatorStates { stream: Some(stream), .. } = role else {
                        return Err(Error::internal(
                            "physical filter prepared a different execution role",
                        ));
                    };
                    Ok(below.then(brew_pipeline::watch_stream(stream, counters), schema))
                })());
            }

            fn visit_aggregate(&mut self, _: &Aggregate) {
                self.out = Some(self.builder.lower_physical_aggregate(self.physical, self.at));
            }

            fn visit_grouping_sets(&mut self, _: &brew_physical_planner::GroupingSets) {
                self.out = Some(self.lower_executable());
            }

            fn visit_insert(&mut self, _: &brew_physical_planner::Insert) {
                self.out = Some(Err(Error::internal("Insert cannot be an input relation")));
            }
            fn visit_limit(&mut self, _: &brew_physical_planner::Limit) {
                self.out = Some(self.lower_executable());
            }

            fn visit_limit_ties(&mut self, _: &brew_physical_planner::LimitTies) {
                self.out = Some(self.lower_executable());
            }

            fn visit_limit_percent(&mut self, _: &brew_physical_planner::LimitPercent) {
                self.out = Some(self.lower_executable());
            }

            fn visit_sort(&mut self, _: &brew_physical_planner::Sort) {
                self.out = Some(self.lower_executable());
            }

            fn visit_top_n(&mut self, _: &TopN) {
                self.out = Some(self.lower_executable());
            }

            fn visit_distinct(&mut self, _: &brew_physical_planner::Distinct) {
                self.out = Some(self.lower_executable());
            }

            fn visit_link_join(&mut self, link_op: &brew_physical_planner::LinkJoin) {
                self.out = Some(self.builder.lower_physical_link_join(
                    self.physical,
                    self.at,
                    link_op,
                    self.options.through_join(link_op, link_op.inputs[0]),
                ));
            }

            fn visit_join(&mut self, _: &brew_physical_planner::Join) {
                self.out = Some(self.builder.lower_physical_join(
                    self.physical,
                    self.at,
                    std::mem::take(&mut self.options),
                ));
            }

            fn visit_cross_product(&mut self, _: &brew_physical_planner::CrossProduct) {
                self.out = Some(self.builder.lower_pair(self.physical, self.at));
            }

            fn visit_set_op(&mut self, _: &brew_physical_planner::SetOp) {
                self.out = Some(self.builder.lower_pair(self.physical, self.at));
            }

            fn visit_dependent_join(&mut self, _: &brew_physical_planner::DependentJoin) {
                self.out = Some(Err(Error::internal(
                    "a dependent join reached execution before subquery unnesting",
                )));
            }

            fn visit_window(&mut self, _: &brew_physical_planner::Window) {
                self.out = Some(self.lower_executable());
            }

            fn visit_materialized_cte(&mut self, mat_op: &brew_physical_planner::MaterializedCte) {
                self.out = Some((|| {
                    let held = self.builder.lower_physical_node(self.physical, mat_op.inputs[0])?;
                    let (keep, chunks) = mat_op.prepare_definition(self.builder.memory);
                    let counters = self.builder.watch(
                        self.reference,
                        self.id,
                        self.pipeline,
                        "MaterializedCTE",
                        None,
                    );
                    self.builder.close(
                        held,
                        self.pipeline,
                        brew_pipeline::watch_sink(keep, counters),
                    )?;
                    self.builder.held.push(Held {
                        cte: mat_op.cte,
                        chunks,
                        filling: Some(self.pipeline),
                    });
                    let segment = self.builder.lower_physical_node(self.physical, mat_op.inputs[1]);
                    self.builder.held.pop();
                    segment
                })());
            }

            fn visit_recursive_cte(&mut self, rec_op: &brew_physical_planner::RecursiveCte) {
                self.out =
                    Some(self.builder.lower_physical_recursive_cte(self.physical, self.at, rec_op));
            }

            fn visit_consistent(&mut self, cons_op: &brew_physical_planner::Consistent) {
                self.out =
                    Some(self.builder.lower_physical_consistent(self.physical, self.at, cons_op));
            }

            fn visit_cte_scan(&mut self, _: &brew_physical_planner::CteScan) {
                self.out = Some(self.lower_executable());
            }

            fn visit_table_scan(&mut self, _: &brew_physical_planner::TableScan) {
                self.out = Some(self.lower_executable());
            }

            fn visit_project(&mut self, _: &Project) {
                self.out = Some(self.lower_executable());
            }

            fn visit_extension(&mut self, _: &dyn PhysicalOperator) {
                self.out = Some(self.lower_executable());
            }
        }

        let mut visitor = LowerVisitor {
            builder: self,
            physical,
            at,
            reference,
            id,
            pipeline,
            options,
            out: None,
        };
        operator.node.accept(&mut visitor);
        visitor.out.expect("PhysicalOperatorVisitor sets out")
    }

    fn lower_executable_operator(
        &mut self,
        physical: &PhysicalPlan,
        at: usize,
        options: InputOptions<'_, 'a>,
    ) -> Result<Segment<'a>> {
        let operator = &physical.operators()[at];
        let kind = match &self.topology {
            Some(bound) if bound.root == physical.root_id() => {
                bound.graph.stages()[at].capabilities
            }
            _ => operator.node.execution_capabilities()?,
        };
        let PreparedExecution { below, role, counters, filling } =
            self.prepare_execution(physical, at, kind, options)?;
        let (_, pipeline) = self.position(physical, at)?;
        match (kind, role, below) {
            (ExecutionCapabilities::BREAKER, state, Some(below)) => {
                let counters =
                    counters.ok_or_else(|| Error::internal("missing operator counters"))?;
                self.connect_breaker(below, pipeline, state, operator.output().clone(), counters)
            }
            (ExecutionCapabilities::SOURCE, OperatorStates { source: Some(source), .. }, None) => {
                let mut segment = Segment::new(
                    brew_pipeline::watch_source(
                        source,
                        counters.ok_or_else(|| Error::internal("missing operator counters"))?,
                    ),
                    operator.output().clone(),
                );
                segment.after.extend(filling);
                Ok(if operator.node.reads_storage() { segment.reads() } else { segment })
            }
            (
                ExecutionCapabilities::STREAM,
                OperatorStates { stream: Some(stream), .. },
                Some(below),
            ) => Ok(below.then(
                brew_pipeline::watch_stream(
                    stream,
                    counters.ok_or_else(|| Error::internal("missing operator counters"))?,
                ),
                operator.output().clone(),
            )),
            (
                ExecutionCapabilities::PASS_THROUGH,
                OperatorStates { pass_through: true, .. },
                Some(below),
            ) => Ok(below),
            _ => Err(Error::internal("physical operator prepared a different execution role")),
        }
    }

    fn connect_breaker(
        &mut self,
        below: Segment<'a>,
        pipeline: PipelineRef,
        state: OperatorStates<'a>,
        schema: BoundSchema,
        counters: Arc<Counters>,
    ) -> Result<Segment<'a>> {
        let OperatorStates {
            sink: Some(sink),
            source: Some(source),
            stream: None,
            pass_through: false,
        } = state
        else {
            return Err(Error::internal("missing sink or source for pipeline breaker"));
        };
        self.close(below, pipeline, brew_pipeline::watch_sink(sink, Arc::clone(&counters)))?;
        Ok(Segment::reading(brew_pipeline::watch_source(source, counters), schema, pipeline))
    }

    fn watch_physical(&self, physical: &PhysicalPlan, at: usize) -> Result<Arc<Counters>> {
        let operator = &physical.operators()[at];
        let (id, pipeline) = self.position(physical, at)?;
        Ok(self.watch_doing(
            operator.logical,
            operator.node.fused_predicate(),
            id,
            pipeline,
            operator.node.execution_name(),
            operator.node.source_name(),
        ))
    }

    fn prepare_execution(
        &mut self,
        physical: &PhysicalPlan,
        at: usize,
        kind: ExecutionCapabilities,
        mut options: InputOptions<'_, 'a>,
    ) -> Result<PreparedExecution<'a>> {
        let (occurrence, operator) =
            physical.nodes().nth(at).ok_or_else(|| Error::internal("absent physical operator"))?;
        let reference = operator.logical;
        let top = operator.node.downcast_ref::<TopN>();
        let (below, feedback) = match (operator.node.inputs(), top) {
            ([], _) => (None, None),
            ([child], Some(top)) => {
                let target = match &self.topology {
                    Some(bound) => bound.graph.stage(occurrence)?.cutoff_scan,
                    None => physical.cutoff_scan(physical.input_id(occurrence, 0)?)?,
                };
                // The target proves the route. Only the effective key proves
                // the scan can use it, before we open the cursor.
                let feedback = target.and_then(|scan| {
                    let cutoff = Cutoff::new();
                    cutoff::arm_physical(&cutoff, self.plan, physical, top)?;
                    Some((scan, cutoff))
                });
                let input = InputOptions { cutoff: feedback.as_ref(), ..Default::default() };
                let below = self.lower_input(physical, *child, input)?;
                (Some(below), feedback.map(|(_, cutoff)| cutoff))
            }
            ([child], None) if operator.node.downcast_ref::<Project>().is_some() => {
                let input = options.forward();
                (Some(self.lower_input(physical, *child, input)?), None)
            }
            ([child], None) => (Some(self.lower_physical_node(physical, *child)?), None),
            _ => {
                return Err(Error::internal(
                    "physical execution role has incompatible input arity",
                ));
            }
        };
        let counters = (kind != ExecutionCapabilities::PASS_THROUGH)
            .then(|| self.watch_physical(physical, at))
            .transpose()?;
        let input = below.as_ref().map(|s| &s.schema);
        let context = PrepareContext {
            plan: self.plan,
            logical: reference,
            inputs: input.as_slice(),
            seams: self.seams,
            session: self.session,
            marking: options.marking,
        };
        let scan_state = table_scan::try_prepare(
            self,
            operator,
            occurrence,
            at,
            &context,
            counters.clone(),
            options,
        )?;
        let held = operator
            .node
            .downcast_ref::<brew_physical_planner::CteScan>()
            .and_then(|scan| self.held.iter().rev().find(|binding| binding.cte == scan.cte));
        let role = match scan_state {
            Some(state) => state,
            None => operator.node.clone().prepare_state_for_query(
                &context,
                &brew_physical_planner::ExecutionResources {
                    cutoff: feedback,
                    materialized: held.map(|binding| &binding.chunks),
                    ..self.resources(counters.as_ref())
                },
            )?,
        };
        if role.capabilities() != kind {
            return Err(Error::internal(
                "physical operator prepared different execution capabilities",
            ));
        }
        Ok(PreparedExecution {
            below,
            role,
            counters,
            filling: held.and_then(|binding| binding.filling),
        })
    }

    fn lower_physical_link_join(
        &mut self,
        physical: &PhysicalPlan,
        at: usize,
        link_op: &brew_physical_planner::LinkJoin,
        input: InputOptions<'_, 'a>,
    ) -> Result<Segment<'a>> {
        let reference = physical.operators()[at].logical;
        let id = self.shape.operator(reference);
        let pipeline = self.shape.pipeline(reference);
        let plan = self.plan;
        let child_logical = physical.operators()[link_op.inputs[0]].logical_output();
        let parent_logical = physical.operators()[link_op.inputs[1]].logical_output();
        let found = self.linked(child_logical, parent_logical, link_op)?;
        let below = self.lower_input(physical, link_op.inputs[0], input)?;
        let context = PrepareContext {
            plan,
            logical: reference,
            inputs: &[&below.schema, &found.parent_schema.clone()],
            seams: self.seams,
            session: self.session,
            marking: false,
        };
        let counters = self.watch(reference, id, pipeline, "LinkJoin", None);
        let (state, schema) =
            link_op.prepare_lookup(&context, &self.resources(Some(&counters)), found)?;
        self.connect_probe(at, below, pipeline, state, schema, counters)
    }

    fn resources<'s>(
        &'s self,
        counters: Option<&'s Arc<Counters>>,
    ) -> brew_physical_planner::ExecutionResources<'s, 'a> {
        brew_physical_planner::ExecutionResources {
            insert: self.insert.as_ref(),
            tables: self.catalog,
            memory: self.memory,
            cancel: self.cancel,
            counters,
            materialized: None,
            cutoff: None,
        }
    }

    fn build_probe_inputs(
        &self,
        physical: &PhysicalPlan,
        at: usize,
    ) -> Result<(u32, PipelineRef, [usize; 2])> {
        let op = &physical.operators()[at];
        let reference = op.logical;
        if let Some(bound) = &self.topology {
            let (build_id, build) = bound.build(at)?;
            let probe = bound.graph.stages()[at]
                .input
                .ok_or_else(|| Error::internal("missing physical probe input"))?;
            let inputs = op.node.inputs();
            Ok((build_id, build.pipeline, [inputs[build.input.port], inputs[probe.port]]))
        } else {
            let order =
                op.node.input_order().ok_or_else(|| Error::internal("missing build phase"))?;
            let [held, driving] = order.ordered(op.node.inputs())?;
            let gathering = self
                .shape
                .build_pipeline(reference)
                .ok_or_else(|| Error::internal("missing build pipeline"))?;
            Ok((self.gathered(reference), gathering, [held, driving]))
        }
    }

    fn lower_pair(&mut self, physical: &PhysicalPlan, at: usize) -> Result<Segment<'a>> {
        let op = &physical.operators()[at];
        let reference = op.logical;
        let (id, pipeline) = self.position(physical, at)?;
        let (build_id, gathering, [held, driving]) = self.build_probe_inputs(physical, at)?;
        let held_input = self.lower_physical_node(physical, held)?;
        let mut driving_input = self.lower_physical_node(physical, driving)?;
        let inputs = if held == op.node.inputs()[0] {
            [&held_input.schema, &driving_input.schema]
        } else {
            [&driving_input.schema, &held_input.schema]
        };
        let ctx = PrepareContext {
            plan: self.plan,
            logical: reference,
            inputs: &inputs,
            seams: self.seams,
            session: self.session,
            marking: false,
        };
        let BinaryStates { build, build_name, schema, probe } = if let Some(bound) = &self.topology
            && bound.graph.stages()[at].capabilities == ExecutionCapabilities::STREAM
            && let Some(set) = op.node.downcast_ref::<brew_physical_planner::SetOp>()
        {
            set.prepare_stream(physical, at, &ctx, self.memory)?
        } else {
            op.node.prepare_pair(&ctx, self.memory)?
        };
        let build_counters = self.watch(reference, build_id, gathering, build_name, None);
        self.close(held_input, gathering, brew_pipeline::watch_sink(build, build_counters))?;
        driving_input.after.push(gathering);
        let counters = self.watch(reference, id, pipeline, op.node.name(), None);
        self.connect_probe(at, driving_input, pipeline, probe, schema, counters)
    }

    fn connect_probe(
        &mut self,
        at: usize,
        below: Segment<'a>,
        pipeline: PipelineRef,
        state: OperatorStates<'a>,
        schema: BoundSchema,
        counters: Arc<Counters>,
    ) -> Result<Segment<'a>> {
        if let Some(bound) = &self.topology
            && state.capabilities() != bound.graph.stages()[at].capabilities
        {
            return Err(Error::internal("physical probe role changed during binding"));
        }
        if let OperatorStates {
            stream: Some(stream),
            sink: None,
            source: None,
            pass_through: false,
        } = state
        {
            return Ok(below.then(brew_pipeline::watch_stream(stream, counters), schema));
        }
        self.connect_breaker(below, pipeline, state, schema, counters)
    }

    fn lower_physical_join(
        &mut self,
        physical: &PhysicalPlan,
        at: usize,
        mut options: InputOptions<'_, 'a>,
    ) -> Result<Segment<'a>> {
        let operator = &physical.operators()[at];
        let reference = operator.logical;
        let Some(join_op) = operator.node.downcast_ref::<brew_physical_planner::Join>() else {
            return Err(Error::internal("a join was built from a node that is not one"));
        };
        let plan = self.plan;
        let memory = self.memory;
        let (id, pipeline) = self.position(physical, at)?;
        let left_idx = join_op.inputs[0];
        let graph = self.session.rules().enabled(Rule::GraphReduction);
        let facts = std::mem::take(&mut self.join_dependencies[at]);
        if self.topology.is_none()
            && graph
            && let Some(found) = facts.sibling_walk(plan, self.catalog, physical)
        {
            let mut input = options.through_join(join_op, left_idx);
            if let Some(inner_join) =
                physical.operators()[left_idx].node.downcast_ref::<brew_physical_planner::Join>()
                && let Some(first) =
                    self.join_dependencies[left_idx].sibling_walk(plan, self.catalog, physical)
                && first.fuses_with(plan, &found)
            {
                let input = input.through_join(inner_join, inner_join.inputs[0]);
                let below = self.lower_input(physical, inner_join.inputs[0], input)?;
                let operator =
                    Siblings::new(plan, first, &below.schema, self.seams, self.cancel.clone())?
                        .also(plan, found, &below.schema)?
                        .in_session(self.session);
                let schema = below.schema.clone();
                let counters = self.watch(reference, id, pipeline, "Siblings", None);
                return Ok(below.then(Arc::new(Watched::new(operator, counters)), schema));
            }
            let below = self.lower_input(physical, left_idx, input)?;
            let operator =
                Siblings::new(plan, found, &below.schema, self.seams, self.cancel.clone())?
                    .in_session(self.session);
            let schema = below.schema.clone();
            let counters = self.watch(reference, id, pipeline, "Siblings", None);
            return Ok(below.then(Arc::new(Watched::new(operator, counters)), schema));
        }

        let (build_id, gathering, [held_idx, driving_idx]) =
            self.build_probe_inputs(physical, at)?;
        let parent = physical.operators()[held_idx].logical_output();
        let held = self.lower_physical_node(physical, held_idx)?;
        let held_schema = held.schema.clone();
        let built = join_op.prepare_build(memory);
        let watched = self.watch(reference, build_id, gathering, "Gather", None);
        self.close(held, gathering, brew_pipeline::watch_sink(Arc::clone(&built.sink), watched))?;
        let mut input = options.through_join(join_op, driving_idx);
        // Caller handoffs and reduction feeds are already bound. Only a
        // pending join on this path can use the filters we return.
        let inherited = input.above.last().is_some_and(|filter| filter.binding().is_none());
        input.sideways = Some(Arc::clone(&built.filter));
        let from = self.armed.len();
        let mut driving = self.lower_input(physical, driving_idx, input)?;
        let inputs = if held_idx == left_idx {
            [&held_schema, &driving.schema]
        } else {
            [&driving.schema, &held_schema]
        };
        let ctx = PrepareContext {
            plan,
            logical: reference,
            inputs: &inputs,
            seams: self.seams,
            session: self.session,
            marking: false,
        };
        let original = facts.original_relation();
        let filter = Arc::clone(&built.filter);
        let lookup = |key, binding| {
            if graph && original {
                let scan = physical.operator(filter.scan()?).ok()?;
                exact(plan, self.catalog, Some((parent, key)), scan.logical, binding)
            } else {
                None
            }
        };
        let filters = JoinFilters { physical, below: &self.armed[from..], exact: &lookup };
        let (state, schema, counters) =
            join_op.prepare_probe(&ctx, &self.resources(None), built, facts, filters, |name| {
                self.watch(reference, id, pipeline, name, None)
            })?;
        if !inherited {
            // This ends the driving path. Keep capacity for the next one.
            self.armed.truncate(from);
        } else if filter.binding().is_some() {
            self.armed.push(filter);
        }
        driving.after.push(gathering);
        self.connect_probe(at, driving, pipeline, state, schema, counters)
    }

    fn lower_physical_aggregate(
        &mut self,
        physical: &PhysicalPlan,
        at: usize,
    ) -> Result<Segment<'a>> {
        let (occurrence, operator) =
            physical.nodes().nth(at).ok_or_else(|| Error::internal("absent physical aggregate"))?;
        let reference = operator.logical;
        let Some(agg_op) = operator.node.downcast_ref::<Aggregate>() else {
            return Err(Error::internal("an aggregate was built from a node that is not one"));
        };
        let child_at = if let Some(topology) = &self.topology {
            let stage = topology.graph.stage(occurrence)?;
            let edge = stage.input.ok_or_else(|| Error::internal("missing aggregate input"))?;
            agg_op.inputs()[edge.port]
        } else {
            agg_op.input
        };
        let child = &physical.operators()[child_at];
        let input = child.logical_output();
        let (bound, stored) = match self.aggregate_statistics.take(occurrence) {
            Some(entry) => entry,
            None => {
                physical.resolve_aggregate(self.plan, self.catalog, self.session, occurrence)?
            }
        };
        if let Some(stored) = stored {
            if self.topology.is_some() {
                return Err(Error::internal("stored aggregate replaced a planned breaker"));
            }
            // A frequency synopsis replaces the scan. Register its zero counters
            // for EXPLAIN ANALYZE without preparing a cursor or reading rows.
            use statistics::StoredAggregate;
            if matches!(stored, StoredAggregate::Groups(..) | StoredAggregate::Records(_)) {
                let scan = match child.node.downcast_ref::<brew_physical_planner::Filter>() {
                    Some(filter) => filter.input,
                    None => child_at,
                };
                self.watch_physical(physical, scan)?;
            }
            return aggregate_statistics::into_segment(stored, self, reference, agg_op);
        }
        let marking = can_mark_input(self.plan, physical, agg_op)?;
        let below =
            self.lower_input(physical, child_at, InputOptions { marking, ..Default::default() })?;
        let schema = agg_op.output.clone();
        let (_, pipeline) = self.position(physical, at)?;
        let counters = self.watch_physical(physical, at)?;
        let context = PrepareContext {
            plan: self.plan,
            logical: reference,
            inputs: &[&below.schema],
            seams: self.seams,
            session: self.session,
            marking: false,
        };
        let counted_input = if agg_op.can_use_logical_statistics(self.plan) {
            count_scan_bound(self.plan, self.catalog, input)?
        } else {
            None
        };
        let state = agg_op.prepare_bounded_with_counters(
            &context,
            self.memory,
            bound,
            counted_input,
            Some(&counters),
        )?;
        self.connect_breaker(below, pipeline, state, schema, counters)
    }

    fn lower_physical_recursive_cte(
        &mut self,
        physical: &PhysicalPlan,
        at: usize,
        rec_op: &brew_physical_planner::RecursiveCte,
    ) -> Result<Segment<'a>> {
        let reference = physical.operators()[at].logical;
        let id = self.shape.operator(reference);
        let pipeline = self.shape.pipeline(reference);
        let plan = self.plan;
        let (term, operator) = physical
            .nodes()
            .nth(rec_op.inputs[1])
            .ok_or_else(|| Error::internal("missing recursive term"))?;
        let recursive = physical.subplan(term, plan)?;
        let mut below = self.lower_physical_node(physical, rec_op.inputs[0])?;
        below.after.extend(self.held.iter().filter_map(|held| held.filling));
        let round = Round {
            plan,
            catalog: self.catalog.share(),
            recursive,
            cancel: self.cancel.clone(),
            memory: self.memory.clone(),
            seams: self.seams.clone(),
            session: self.session.clone(),
            outer: self.held.iter().map(|held| (held.cte, held.chunks.clone())).collect(),
        };
        let counters = self.watch(reference, id, pipeline, "RecursiveCTE", None);
        let context = PrepareContext {
            plan,
            logical: reference,
            inputs: &[&below.schema, operator.output()],
            seams: self.seams,
            session: self.session,
            marking: false,
        };
        let state = rec_op.prepare_iterations(
            &context,
            &self.resources(Some(&counters)),
            operator.logical_output(),
            Box::new(round),
        )?;
        self.connect_breaker(below, pipeline, state, rec_op.output.clone(), counters)
    }

    fn lower_physical_consistent(
        &mut self,
        physical: &PhysicalPlan,
        at: usize,
        cons_op: &brew_physical_planner::Consistent,
    ) -> Result<Segment<'a>> {
        let plan = self.plan;
        let memory = self.memory;
        let reference = physical.operators()[at].logical;
        let (id, pipeline) = self.position(physical, at)?;
        let tree = plan.reducer(cons_op.reducer);
        let fetches = tree
            .extremes
            .iter()
            .map(|extreme| {
                let Some(name) = extreme.fetch else { return Ok(None) };
                let input = tree.leaves[extreme.leaf as usize].input;
                let lost = || Error::internal("a consistent node fetches from no table");
                let binding = relation_column(plan, input, extreme.column).ok_or_else(lost)?;
                let (table, _) =
                    scanned(plan, self.catalog, input, binding.table)?.ok_or_else(lost)?;
                let column = table.column_index(plan.string(name)).ok_or_else(|| {
                    Error::internal("a consistent node fetches a column its table lacks")
                })?;
                Ok(Some((table, column)))
            })
            .collect::<Result<Vec<_>>>()?;
        let reducing = self.session.rules().enabled(Rule::GraphReduction);
        let counters = self.watch(reference, id, pipeline, "Consistent", None);
        let stages = cons_op.prepare_reduction(plan, memory, fetches, Arc::clone(&counters))?;
        let mut filled = Vec::with_capacity(stages.inputs.len());
        for (position, stage) in stages.inputs.into_iter().enumerate() {
            let planned = if let Some(bound) = &self.topology {
                let node = bound.graph.stages()[at].node;
                Some(
                    bound
                        .graph
                        .reduction_inputs(node)?
                        .get(position)
                        .ok_or_else(|| Error::internal("missing physical reduction input"))?
                        .clone(),
                )
            } else {
                None
            };
            let mut input = InputOptions::default();
            for (column, feed) in stage.filters {
                if let Some(binding) = relation_column(plan, stage.logical, column) {
                    if reducing
                        && let Some(exact) = listing(plan, self.catalog, stage.logical, binding)
                    {
                        feed.exactly(exact);
                    }
                    feed.about(binding);
                    input.above.push(feed);
                }
            }
            let (own, mut below) = if let Some(leaf) = planned {
                // No recursive bind_plan: a hidden scan has its own operator
                // indices, but closes in the enclosing execution topology.
                let outer = std::mem::replace(
                    &mut self.join_dependencies,
                    leaf.input.join_dependencies(plan),
                );
                let below = self.lower_input(&leaf.input, leaf.input.operators().len() - 1, input);
                self.join_dependencies = outer;
                (leaf.pipeline, below?)
            } else {
                let own = self.shape.pipeline(stage.logical);
                let leaf = brew_physical_planner::plan_physical(plan, stage.logical)?;
                let below =
                    self.bind_plan(&leaf, false, None, leaf.join_dependencies(plan), input)?;
                (own, below.into_segment()?)
            };
            #[cfg(test)]
            tests::record_prepared_plan(stage.logical);
            below.after.extend(stage.after.iter().map(|&at| filled[at]));
            self.close(below, own, brew_pipeline::watch_sink(stage.sink, Arc::clone(&counters)))?;
            filled.push(own);
        }
        Ok(Segment {
            source: brew_pipeline::watch_source(stages.source, counters),
            streams: Vec::new(),
            schema: cons_op.output.clone(),
            after: filled,
            reads: false,
        })
    }
}

#[cfg(test)]
pub(super) fn record_cursor_open() {
    tests::SCAN_PREPARATIONS.with(|count| count.set(count.get() + 1));
}

/// Explain the vectorized physical plans using exactly the planner called by lowering.
///
/// # Errors
/// If a source, operator, or executable input layout is invalid; no execution or backend
/// preparation occurs.
pub fn explain(plan: &Plan, _catalog: &dyn TableResolver<'_>) -> Result<String> {
    plan.validate_logical_expressions()?;
    let physical = brew_physical_planner::plan_physical(plan, plan.root())?;
    let mut out = String::from("Vectorized physical plans\n");
    out.push_str(&physical.explain());
    Ok(out)
}

#[cfg(test)]
mod tests {
    use brew_catalog::QualifiedName;
    use brew_physical_planner::{Operator, PhysicalOperator};

    use std::cell::RefCell;

    use super::super::{TestCatalog, TestStore};
    use super::*;

    // Observe successful lowering, rather than EXPLAIN, so a legacy builder returning the same
    // rows cannot make the dispatch regression pass. Nothing is added to production builds.
    thread_local! {
        static PREPARED_PLANS: RefCell<Vec<NodeRef>> = const { RefCell::new(Vec::new()) };
    }

    pub(super) fn record_prepared_plan(root: NodeRef) {
        PREPARED_PLANS.with_borrow_mut(|roots| roots.push(root));
    }

    #[test]
    fn recursive_rounds_bind_the_selected_physical_term() -> Result<()> {
        use brew_physical_planner::{Limit, plan_physical};

        let plan = Plan::parse(concat!(
            "RecursiveCte c @0 @1 ALL WANTED 4 #2 [x::INTEGER]\n",
            "  Values #0 [x::INTEGER] rows=[[7::INTEGER]]\n",
            "  Limit 0 offset 0\n",
            "    CteScan c @0 #1 [x::INTEGER]"
        ))?;
        let original = plan_physical(&plan, plan.root())?;
        // A fixed limit owns no expression roots. Replanning would restore zero,
        // and reusing the limit state would stop after the first delta.
        let rewritten = original.rewrite(&plan, &mut |node, context| {
            if let Some(limit) = node.downcast_ref::<Limit>() {
                return Ok(Arc::new(Limit { count: logical::Bound::Rows(1), ..limit.clone() }));
            }
            node.with_new_expressions(node.expressions(), context)
        })?;
        let catalog = TestStore::new();
        let resolver = TestCatalog(&catalog);
        let pool = brew_pipeline::Pool::new(1);
        let memory = Memory::unlimited();
        for (physical, expected) in [(&rewritten, 4), (&original, 1), (&rewritten, 4)] {
            let cancel = Cancel::new();
            PREPARED_PLANS.with_borrow_mut(Vec::clear);
            let query = build_physical(
                &plan,
                physical,
                BuildContext::new(
                    &resolver,
                    brew_pipeline::Execution {
                        query_id: 1,
                        cancel: &cancel,
                        budget: brew_pipeline::Budget { memory: &memory, pool: &pool },
                        session: &Session::new(),
                    },
                    &Settings::new(),
                    &Report::new(),
                ),
            )?;
            let chunks = query.collect(&cancel, &pool)?;
            assert_eq!(chunks.iter().map(Chunk::len).sum::<usize>(), expected);
            assert!(PREPARED_PLANS.with_borrow(Vec::is_empty));
            drop((chunks, query));
            assert_eq!(memory.used(), 0);
        }
        Ok(())
    }

    #[test]
    fn marking_follows_the_physical_filter_and_rewritten_aggregate_roots() -> Result<()> {
        use brew_expr::{CompareExpr, CompareOp, FunctionExpr};
        use brew_physical_planner::{Filter, Project, plan_physical};

        let mut plan = Plan::parse(concat!(
            "Aggregate #2 groups=[#1.0::BIGINT] aggregates=[min(#1.0::BIGINT)::BIGINT]\n",
            "  Filter (#1.0::BIGINT > 1::BIGINT)::BOOLEAN\n",
            "    Project #1 [#0.0::BIGINT AS x]\n",
            "      TableScan memory.main.t AS t #0 [x::BIGINT]"
        ))?;
        let original = plan_physical(&plan, plan.root())?;
        let filter_id = original.input_id(original.root_id(), 0)?;
        let filter = original.operator(filter_id)?;
        let project = original.operator(original.input_id(filter_id, 0)?)?;
        // Re-emit the filter at the projection and bypass the original filter.
        let moved = original.rebuild(&plan, &mut |step| {
            if step.original().node.downcast_ref::<Project>().is_some() {
                let input = step.keep()?;
                step.push(filter.node.as_ref(), &[input])
            } else if step.original().node.downcast_ref::<Filter>().is_some() {
                Ok(step.inputs()[0])
            } else {
                step.keep()
            }
        })?;
        // Conversely, a projection with the old filter's origin cannot mark.
        let projected = original.rebuild(&plan, &mut |step| {
            if step.original().node.downcast_ref::<Project>().is_some() {
                Ok(step.inputs()[0])
            } else if step.id() == filter_id {
                step.push(project.node.as_ref(), &[step.inputs()[0]])
            } else {
                step.keep()
            }
        })?;
        let roots = original.root().node.expressions();
        let min = *plan.expr_as::<AggregateExpr>(roots[1]).unwrap();
        let name = plan.intern("nextval");
        let sequence = plan.add_constant(Value::Varchar("seq".into()));
        let args = plan.add_expr_list(&[sequence]);
        let next = plan.add_expression(FunctionExpr { name, args }, LogicalType::BigInt);
        let args = plan.add_expr_list(&[next]);
        let test = plan.add_expression(
            CompareExpr { op: CompareOp::Greater, left: next, right: roots[0] },
            LogicalType::Boolean,
        );
        let argument = plan.add_expression(AggregateExpr { args, ..min }, LogicalType::BigInt);
        let filtered =
            plan.add_expression(AggregateExpr { filter: Some(test), ..min }, LogicalType::BigInt);
        let distinct =
            plan.add_expression(AggregateExpr { distinct: true, ..min }, LogicalType::BigInt);
        let marking = |physical: &PhysicalPlan| {
            let aggregate = physical.root().node.downcast_ref::<Aggregate>().unwrap();
            can_mark_input(&plan, physical, aggregate)
        };
        assert!(marking(&moved)?);
        assert!(!marking(&projected)?);
        for replacement in
            [[next, roots[1]], [roots[0], argument], [roots[0], filtered], [roots[0], distinct]]
        {
            let rewritten = moved.rebuild(&plan, &mut |step| {
                if step.id() == moved.root_id() {
                    step.with_new_expressions(&replacement)
                } else {
                    step.keep()
                }
            })?;
            assert!(!marking(&rewritten)?);
        }
        assert!(marking(&original)?);
        Ok(())
    }

    #[test]
    fn execution_prepares_physical_plans_for_every_query_root() {
        let mut catalog = TestStore::new();
        let name = QualifiedName::new("memory", "main", "t");
        catalog
            .create_table(name.clone(), vec![Field::new("x", LogicalType::Integer)])
            .expect("table");
        catalog
            .table_mut(&name)
            .expect("table")
            .rows_mut()
            .append_rows(&[vec![Value::Integer(1)], vec![Value::Integer(2)]])
            .expect("rows");
        let scan = "TableScan memory.main.t AS t #0 [x::INTEGER]";
        let cases = [
            (scan.to_owned(), 2),
            (format!("Filter (#0.0::INTEGER > 1::INTEGER)::BOOLEAN\n  {scan}"), 1),
            (format!("Project #1 [#0.0::INTEGER AS x]\n  {scan}"), 2),
            (
                format!(
                    "Join INNER on=[]\n  {scan}\n  TableScan memory.main.t AS t #1 [x::INTEGER]"
                ),
                4,
            ),
            (
                format!(
                    "Aggregate #1 groups=[#0.0::INTEGER] aggregates=[count_star()::BIGINT]\n  {scan}"
                ),
                2,
            ),
            (
                format!(
                    "SetOp UNION ALL #2\n  {scan}\n  TableScan memory.main.t AS t #1 [x::INTEGER]"
                ),
                4,
            ),
            (
                format!(
                    "MaterializedCte c @0 [x::INTEGER]\n  {scan}\n  CteScan c @0 #2 [x::INTEGER]"
                ),
                2,
            ),
        ];
        for (text, expected_rows) in cases {
            let plan = Plan::parse(&text).expect("logical plan");
            let expected = vec![plan.root()];
            PREPARED_PLANS.with_borrow_mut(Vec::clear);
            let resolver = TestCatalog(&catalog);
            let query = build(&plan, &resolver).expect("execution preparation");
            let actual = PREPARED_PLANS.with_borrow_mut(std::mem::take);
            assert_eq!(actual, expected, "execution must consume physical planning: {text}");
            let chunks =
                query.collect(&Cancel::new(), &brew_pipeline::Pool::default()).expect("execution");
            assert_eq!(chunks.iter().map(|chunk| chunk.len()).sum::<usize>(), expected_rows);
            let explained = explain(&plan, &resolver).expect("explain");
            assert!(
                !explained.contains("Legacy"),
                "unexpected Legacy line in explain:\n{explained}"
            );
        }
    }

    #[derive(Debug, Clone)]
    struct TakeFirst {
        input: usize,
        output: BoundSchema,
        provided: brew_physical_planner::Properties,
        capabilities: Option<ExecutionCapabilities>,
        finished: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl PhysicalOperator for TakeFirst {
        fn execution_capabilities(&self) -> Result<ExecutionCapabilities> {
            self.capabilities.ok_or_else(|| Error::not_implemented("TakeFirst is not executable"))
        }
        fn create_state<'a>(
            self: Arc<Self>,
            _context: &PrepareContext<'_, '_>,
        ) -> Result<OperatorStates<'a>> {
            let kind = self.execution_capabilities()?;
            if kind.contains(ExecutionCapabilities::SINK) {
                let output = Buffered::new();
                let sink = Arc::new(CollectFirst {
                    operator: self,
                    first: std::sync::OnceLock::new(),
                    output: output.clone(),
                });
                return Ok(if kind == ExecutionCapabilities::BREAKER {
                    OperatorStates::breaker(sink, Arc::new(output))
                } else {
                    OperatorStates::sink(sink)
                });
            }
            Ok(OperatorStates::stream(Arc::new(TakeFirstState { operator: self })))
        }

        fn name(&self) -> &str {
            "TakeFirst"
        }
        fn inputs(&self) -> &[usize] {
            std::slice::from_ref(&self.input)
        }
        fn schema(&self) -> &BoundSchema {
            &self.output
        }
        fn properties(&self) -> brew_physical_planner::Properties {
            self.provided
        }
        fn expressions(&self) -> &[ExprRef] {
            &[]
        }
        fn validate(&self, context: &brew_physical_planner::OperatorContext<'_>) -> Result<()> {
            let input = context.input(self.input)?;
            if input.output() != &self.output || input.node.properties() != self.provided {
                return Err(Error::internal("TakeFirst input layout or properties changed"));
            }
            Ok(())
        }
        fn with_new_inputs(
            &self,
            inputs: &[usize],
            context: &brew_physical_planner::OperatorContext<'_>,
        ) -> Result<Arc<dyn PhysicalOperator>> {
            let [input] = inputs else {
                return Err(Error::internal("TakeFirst requires one input"));
            };
            let child = context.input(*input)?;
            Ok(Arc::new(Self {
                input: *input,
                output: child.output().clone(),
                provided: child.node.properties(),
                capabilities: self.capabilities,
                finished: Arc::clone(&self.finished),
            }))
        }
        fn with_new_expressions(
            &self,
            roots: &[ExprRef],
            context: &brew_physical_planner::OperatorContext<'_>,
        ) -> Result<Arc<dyn PhysicalOperator>> {
            if !roots.is_empty() {
                return Err(Error::internal("TakeFirst owns no expressions"));
            }
            self.with_new_inputs(self.inputs(), context)
        }
    }

    thread_local! {
        pub(super) static SCAN_PREPARATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    #[derive(Debug)]
    struct TakeFirstState {
        operator: Arc<TakeFirst>,
    }

    impl GlobalOperatorState for TakeFirstState {
        fn local_state(&self) -> brew_pipeline::OperatorState {
            brew_pipeline::OperatorState::new(())
        }
        fn parallel(&self) -> bool {
            false
        }
        fn may_stop(&self) -> bool {
            true
        }
        fn row_weight(&self) -> usize {
            0
        }
        fn prepare_once(&self, _: &brew_pipeline::Lease<'_>) -> Result<()> {
            Ok(())
        }
        fn drains_once(&self) -> bool {
            false
        }
        fn drain_once(
            &self,
            _: &mut dyn FnMut(&mut Chunk) -> Result<brew_pipeline::Progress>,
        ) -> Result<()> {
            Ok(())
        }
        fn push_state(
            &self,
            chunk: &mut Chunk,
            local: &mut brew_pipeline::OperatorState,
        ) -> Result<brew_pipeline::Progress> {
            local.downcast_mut::<()>()?;
            self.operator.execute(chunk)
        }
    }
    /// Publish the first row only at finalize, so reading a breaker too early loses the row.
    #[derive(Debug)]
    struct CollectFirst {
        operator: Arc<TakeFirst>,
        first: std::sync::OnceLock<Chunk>,
        output: Buffered,
    }

    impl brew_pipeline::Sink for CollectFirst {
        type Local = Option<Chunk>;

        fn parallel(&self) -> bool {
            false
        }

        fn local(&self) -> Self::Local {
            None
        }

        fn sink(&self, chunk: &Chunk, local: &mut Self::Local) -> Result<brew_pipeline::Progress> {
            if local.is_none() {
                let mut first = chunk.clone();
                self.operator.execute(&mut first)?;
                *local = Some(first);
            }
            Ok(brew_pipeline::Progress::More)
        }

        fn combine(&self, local: Self::Local) -> Result<()> {
            if let Some(chunk) = local {
                self.first.set(chunk).expect("one local");
            }
            Ok(())
        }

        fn finalize(&self, _: &brew_pipeline::Lease<'_>) -> Result<()> {
            let first = self.first.get().expect("received input");
            assert_eq!(first.value_at(0, 0), Value::Integer(7));
            self.operator.finished.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            self.output.fill(vec![first.clone()])
        }
    }

    impl TakeFirst {
        fn execute(&self, chunk: &mut Chunk) -> Result<brew_pipeline::Progress> {
            *chunk = chunk.clone().select(&brew_vector::Selection::identity(chunk.len().min(1)))?;
            Ok(brew_pipeline::Progress::Done)
        }
    }

    fn reduction_catalog() -> Result<TestStore> {
        let mut catalog = TestStore::new();
        let name = QualifiedName::new("memory", "main", "t");
        catalog.create_table(name.clone(), vec![Field::new("x", LogicalType::Integer)])?;
        catalog
            .table_mut(&name)?
            .rows_mut()
            .append_rows(&[1, 2, 3].map(|x| vec![Value::Integer(x)]))?;
        Ok(catalog)
    }

    // Two children in one class. The second waits for the first's filter
    // even though neither is the other's parent. The fourth trails the root.
    fn reduction(plan: &mut Plan, inputs: [NodeRef; 4], max: bool) -> NodeRef {
        use logical::{Edge, Extreme, Key, Leaf, Reducer};
        let leaves = inputs
            .into_iter()
            .enumerate()
            .map(|(i, input)| Leaf {
                input,
                keys: vec![Key { class: 0, column: 0 }],
                parent: (i != 2).then_some(Edge { leaf: 2, class: 0 }),
            })
            .collect();
        let reducer = plan.add_reducer(Reducer {
            leaves,
            classes: 1,
            extremes: vec![Extreme { leaf: 3, column: 0, max, fetch: None }],
        });
        let columns = plan.add_fields(&[Field::new("x", LogicalType::Integer)]);
        plan.add_node(logical::Consistent { index: 1, columns, reducer })
    }

    #[test]
    fn repeated_reduction_leaves_have_distinct_pipelines_and_filter_waits() -> Result<()> {
        let mut plan = Plan::parse("TableScan memory.main.t AS t #0 [x::INTEGER]")?;
        let inputs = [plan.root(); 4];
        let root = reduction(&mut plan, inputs, false);
        plan.set_root(root);
        let physical = brew_physical_planner::plan_physical(&plan, root)?;
        assert!(physical.root().node.inputs().is_empty());
        let catalog = reduction_catalog()?;
        let (rows, doc) = run_measured(&plan, &physical, &TestCatalog(&catalog), 4)?;
        assert_eq!(rows, [vec![Value::Integer(1)]]);
        assert_eq!(doc.operators.len(), 5);
        let source = doc.operators.iter().find(|op| op.kind == "Consistent").unwrap();
        assert_eq!((source.rows_in, source.rows_out), (12, 1));
        let waits: Vec<_> = doc.pipelines.iter().map(|p| p.depends_on.clone()).collect();
        assert_eq!(waits, [vec![1, 2, 3, 4], vec![], vec![1], vec![1, 2], vec![3]]);
        let shape = Shape::of(&plan);
        for pipeline in shape.all() {
            assert_eq!(waits[pipeline as usize], shape.waits_for(pipeline));
        }
        Ok(())
    }

    #[test]
    fn nested_reductions_rebind_only_the_rewritten_side_and_reuse_concurrently() -> Result<()> {
        let mut plan = Plan::parse(
            "Filter (#0.0::INTEGER > 1::INTEGER)::BOOLEAN\n  TableScan memory.main.t AS t #0 [x::INTEGER]",
        )?;
        let filtered = plan.root();
        let scan = plan.node(filtered).inputs().next().unwrap();
        let left = reduction(&mut plan, [filtered, scan, scan, scan], false);
        let right = reduction(&mut plan, [scan; 4], true);
        let root = plan.add_node(logical::SetOp {
            left,
            right,
            kind: logical::SetOpKind::Union,
            all: true,
            index: 2,
        });
        plan.set_root(root);
        let original = brew_physical_planner::plan_physical(&plan, root)?;
        let right_id = original.input_id(original.root_id(), 1)?;
        let left_id = original.input_id(original.root_id(), 0)?;
        let rebuilt = original.rebuild(&plan, &mut |step| {
            if step.id() == right_id {
                return step.push(original.operator(left_id)?.node.as_ref(), &[]);
            }
            step.keep()
        })?;
        // The two sources now share an origin as well as the same reducer.
        let mut operators = rebuilt.operators().to_vec();
        operators[1].logical = left;
        let shared = PhysicalPlan::new(operators, &plan)?;
        let catalog = reduction_catalog()?;
        let resolver = TestCatalog(&catalog);
        let check = |physical: &PhysicalPlan, high: i32| -> Result<()> {
            PREPARED_PLANS.with_borrow_mut(Vec::clear);
            let (mut rows, doc) = run_measured(&plan, physical, &resolver, 8)?;
            rows.sort_by_key(|row| row[0].as_i64());
            assert_eq!(rows, [vec![Value::Integer(2)], vec![Value::Integer(high)]]);
            let prepared = PREPARED_PLANS.with_borrow_mut(std::mem::take);
            assert_eq!(prepared.len(), 8);
            assert_eq!(
                prepared.iter().filter(|&&leaf| leaf == filtered).count(),
                if high == 3 { 1 } else { 2 }
            );
            let sources: Vec<_> =
                doc.operators.iter().filter(|op| op.kind == "Consistent").collect();
            assert_eq!(sources.len(), 2);
            assert_ne!(sources[0].pipeline, sources[1].pipeline);
            for source in sources {
                let children: Vec<_> =
                    doc.operators.iter().filter(|op| op.parent == Some(source.id)).collect();
                assert_eq!(children.len(), 4);
                assert_eq!(source.rows_out, 1);
                assert_eq!(source.rows_in, children.iter().map(|op| op.rows_out).sum::<u64>());
            }
            Ok(())
        };
        check(&original, 3)?;
        check(&rebuilt, 2)?;
        std::thread::scope(|scope| -> Result<()> {
            let other = scope.spawn(|| check(&shared, 2));
            check(&shared, 2)?;
            other.join().unwrap()
        })?;
        check(&original, 3)
    }

    #[test]
    fn nested_reduction_input_falls_back_as_a_whole() -> Result<()> {
        let mut plan = Plan::parse("TableScan memory.main.t AS t #0 [x::INTEGER]")?;
        let scan = *plan.node(plan.root()).catalog_scan().unwrap();
        let leaves = std::array::from_fn(|_| plan.add_node(logical::TableScan::Catalog(scan)));
        let input = reduction(&mut plan, leaves, true);
        let reducer = plan.add_reducer(logical::Reducer {
            leaves: vec![logical::Leaf { input, keys: vec![], parent: None }],
            classes: 0,
            extremes: vec![logical::Extreme { leaf: 0, column: 0, max: false, fetch: None }],
        });
        let root = plan.add_node(logical::Consistent { index: 2, columns: scan.columns, reducer });
        plan.set_root(root);
        let physical = brew_physical_planner::plan_physical(&plan, root)?;
        assert!(physical.execution_topology_with_joins(&plan, false)?.0.is_none());
        let catalog = reduction_catalog()?;
        SCAN_PREPARATIONS.set(0);
        let query = build(&plan, &TestCatalog(&catalog))?;
        assert_eq!(query.pipelines(), 6);
        let rows = query.collect(&Cancel::new(), &brew_pipeline::Pool::default())?;
        assert_eq!(rows[0].row(0).collect::<Vec<_>>(), [Value::Integer(3)]);
        assert_eq!(SCAN_PREPARATIONS.get(), 4);
        Ok(())
    }

    #[test]
    fn reduction_explain_only_opens_analyzed_leaves() -> Result<()> {
        let catalog = reduction_catalog()?;
        for analyze in [false, true] {
            let mut plan = Plan::parse("TableScan memory.main.t AS t #0 [x::INTEGER]")?;
            let scan = *plan.node(plan.root()).catalog_scan().unwrap();
            let inputs = std::array::from_fn(|_| plan.add_node(logical::TableScan::Catalog(scan)));
            let input = reduction(&mut plan, inputs, false);
            let root = plan.add_node(logical::Explain {
                input,
                index: 2,
                analyze,
                statistics: false,
                codegen: false,
                postgres: None,
            });
            plan.set_root(root);
            SCAN_PREPARATIONS.set(0);
            let query = build(&plan, &TestCatalog(&catalog))?;
            let rows = query.collect(&Cancel::new(), &brew_pipeline::Pool::default())?;
            assert_eq!(rows.iter().map(Chunk::len).sum::<usize>(), 1);
            assert_eq!(SCAN_PREPARATIONS.get(), if analyze { 4 } else { 0 });
        }
        Ok(())
    }

    #[test]
    fn a_replacement_reducer_cannot_open_scans_outside_the_query() -> Result<()> {
        let mut plan = Plan::parse("TableScan memory.main.t AS t #0 [x::INTEGER]")?;
        let scan = *plan.node(plan.root()).catalog_scan().unwrap();
        let original = [plan.root(); 4];
        let other = plan.add_node(logical::TableScan::Catalog(scan));
        let unused = reduction(&mut plan, [other; 4], true);
        let root = reduction(&mut plan, original, false);
        plan.set_root(root);
        let template = brew_physical_planner::plan_physical(&plan, unused)?;
        let physical = brew_physical_planner::plan_physical(&plan, root)?
            .rebuild(&plan, &mut |step| step.push(template.root().node.as_ref(), &[]))?;
        let catalog = reduction_catalog()?;
        SCAN_PREPARATIONS.set(0);
        let error =
            run_plan_twice(&plan, &TestCatalog(&catalog), &physical, false, |_| {}).unwrap_err();
        assert!(error.message().contains("physical origin"), "{error}");
        assert_eq!(SCAN_PREPARATIONS.get(), 0);
        Ok(())
    }

    #[test]
    fn reduction_fallback_rejects_ambiguous_leaves_before_opening_a_cursor() -> Result<()> {
        let mut plan = Plan::parse("TableScan memory.main.t AS t #0 [x::INTEGER]")?;
        let inputs = [plan.root(); 4];
        let input = reduction(&mut plan, inputs, false);
        let root = plan.add_node(logical::Explain {
            input,
            index: 2,
            analyze: true,
            statistics: false,
            codegen: false,
            postgres: None,
        });
        plan.set_root(root);
        let catalog = reduction_catalog()?;
        SCAN_PREPARATIONS.set(0);
        let Err(error) = build(&plan, &TestCatalog(&catalog)) else { panic!("ambiguous fallback") };
        assert!(error.message().contains("shared reduction input"), "{error}");
        assert_eq!(SCAN_PREPARATIONS.get(), 0);
        Ok(())
    }

    #[test]
    fn legacy_explain_prepares_only_the_analyzed_scan() -> Result<()> {
        let mut catalog = TestStore::new();
        let name = QualifiedName::new("memory", "main", "t");
        catalog.create_table(name.clone(), vec![Field::new("x", LogicalType::Integer)])?;
        catalog.table_mut(&name)?.rows_mut().append_rows(&[vec![Value::Integer(2)]])?;
        for (option, opens) in [("", 0), (" analyze", 1)] {
            let plan = Plan::parse(&format!(
                "Explain #1{option}\n  Sort [#0.0::INTEGER ASC NULLS LAST]\n    TableScan memory.main.t AS t #0 [x::INTEGER]"
            ))?;
            SCAN_PREPARATIONS.set(0);
            let physical = brew_physical_planner::plan_physical(&plan, plan.root())?;
            assert!(physical.execution_topology(false)?.is_none());
            let query = build(&plan, &TestCatalog(&catalog))?;
            let chunks = query.collect(&Cancel::new(), &brew_pipeline::Pool::default())?;
            assert_eq!(chunks.iter().map(Chunk::len).sum::<usize>(), 1);
            assert_eq!(SCAN_PREPARATIONS.get(), opens);
        }
        Ok(())
    }

    fn run_measured<'a>(
        plan: &'a Plan,
        physical: &PhysicalPlan,
        catalog: &dyn TableResolver<'a>,
        scans: usize,
    ) -> Result<(Vec<Vec<Value>>, brew_common::metrics::Document)> {
        let report = Report::new();
        let pool = brew_pipeline::Pool::default();
        let cancel = Cancel::new();
        let graph = physical.execution_topology_with_joins(plan, false)?.0.unwrap();
        SCAN_PREPARATIONS.set(0);
        let query = build_physical(
            plan,
            physical,
            BuildContext::new(
                catalog,
                brew_pipeline::Execution {
                    query_id: 1,
                    cancel: &cancel,
                    budget: brew_pipeline::Budget { memory: &Memory::unlimited(), pool: &pool },
                    session: &Session::new(),
                },
                &Settings::new(),
                &report,
            ),
        )?;
        assert_eq!(query.pipelines(), graph.dependencies().len());
        let mut rows = vec![];
        for chunk in query.collect(&cancel, &pool)? {
            for row in 0..chunk.len() {
                rows.push(chunk.row(row).collect());
            }
        }
        assert_eq!(SCAN_PREPARATIONS.get(), scans);
        let mut metrics = brew_common::metrics::Document::new("");
        report.fill(&mut metrics);
        assert_eq!(metrics.pipelines.len(), graph.dependencies().len());
        for pipeline in &metrics.pipelines {
            assert_eq!(pipeline.depends_on, graph.dependencies()[pipeline.id as usize]);
        }
        assert!(metrics.operators.windows(2).all(|pair| pair[0].id < pair[1].id));
        assert_eq!(metrics.operators.iter().filter(|op| op.parent.is_none()).count(), 1);
        for operator in &metrics.operators {
            let mut parent = operator.parent;
            let mut path = std::collections::HashSet::from([operator.id]);
            while let Some(id) = parent {
                assert!(path.insert(id));
                parent = metrics.operators.iter().find(|op| op.id == id).unwrap().parent;
            }
        }
        Ok((rows, metrics))
    }

    #[test]
    fn union_all_stream_follows_rebuilt_values_and_rebinds_the_output() -> Result<()> {
        let plan = Plan::parse(concat!(
            "Project #3 [#2.0::INTEGER AS renamed]\n",
            "  Limit 2 offset 1\n",
            "    SetOp UNION ALL #2\n",
            "      Values #0 [x::INTEGER] rows=[[1::INTEGER], [2::INTEGER]]\n",
            "      Sort [#1.0::INTEGER ASC NULLS LAST]\n",
            "        Values #1 [y::INTEGER] rows=[[4::INTEGER], [3::INTEGER]]"
        ))?;
        let original = brew_physical_planner::plan_physical(&plan, plan.root())?;
        let direct = original.rebuild(&plan, &mut |step| {
            if step.original().node.downcast_ref::<brew_physical_planner::Sort>().is_some() {
                Ok(step.inputs()[0])
            } else {
                step.keep()
            }
        })?;
        let store = TestStore::new();
        for (physical, pipelines, last) in [(&original, 4, 3), (&direct, 2, 4), (&direct, 2, 4)] {
            let (rows, metrics) = run_measured(&plan, physical, &TestCatalog(&store), 0)?;
            assert_eq!(rows, [vec![Value::Integer(2)], vec![Value::Integer(last)]]);
            assert_eq!(metrics.pipelines.len(), pipelines);
            let set = metrics.operators.iter().find(|op| op.kind == "SetOp").unwrap();
            assert_eq!(set.pipeline == ROOT, pipelines == 2);
            assert_eq!((set.rows_in, set.rows_out), (2, 4));
        }
        Ok(())
    }

    #[test]
    fn grouped_union_all_merges_equal_keys_across_the_resume() -> Result<()> {
        let left = vec!["[1::INTEGER]"; brew_vector::VECTOR_SIZE].join(", ");
        let plan = Plan::parse(&format!(
            "Aggregate #3 groups=[#2.0::INTEGER] aggregates=[count_star()::BIGINT]\n  SetOp UNION ALL #2\n    Values #0 [x::INTEGER] rows=[{left}]\n    Values #1 [y::INTEGER] rows=[[1::INTEGER], [2::INTEGER]]"
        ))?;
        let physical = brew_physical_planner::plan_physical(&plan, plan.root())?;
        let (rows, metrics) = run_measured(&plan, &physical, &TestCatalog(&TestStore::new()), 0)?;
        assert_eq!(metrics.pipelines.len(), 3);
        assert_eq!(
            rows,
            [
                vec![Value::Integer(1), Value::BigInt(brew_vector::VECTOR_SIZE as i64 + 1)],
                vec![Value::Integer(2), Value::BigInt(1)],
            ]
        );
        Ok(())
    }

    #[test]
    fn nested_grouped_breakers_follow_rebuilt_inputs_even_with_one_origin() -> Result<()> {
        let plan = Plan::parse(concat!(
            "Aggregate #2 groups=[#1.1::BIGINT] aggregates=[count_star()::BIGINT]\n",
            "  Sort [#1.0::INTEGER ASC NULLS LAST]\n",
            "    Aggregate #1 groups=[#0.0::INTEGER] aggregates=[count_star()::BIGINT]\n",
            "      Filter (#0.0::INTEGER > 0::INTEGER)::BOOLEAN\n",
            "        TableScan memory.main.t AS t #0 [x::INTEGER]"
        ))?;
        let mut catalog = TestStore::new();
        let name = QualifiedName::new("memory", "main", "t");
        catalog.create_table(name.clone(), vec![Field::new("x", LogicalType::Integer)])?;
        catalog
            .table_mut(&name)?
            .rows_mut()
            .append_rows(&[0, 1, 1, 2, 3].map(|x| vec![Value::Integer(x)]))?;
        let resolver = TestCatalog(&catalog);
        let original = brew_physical_planner::plan_physical(&plan, plan.root())?;
        let sort = original.input_id(original.root_id(), 0)?;
        let inner = original.input_id(sort, 0)?;
        // Drop the sort and emit both breakers at the outer aggregate.
        let rebuilt = original.rebuild(&plan, &mut |step| {
            if [inner, sort].contains(&step.id()) {
                return Ok(step.inputs()[0]);
            }
            if step.id() == original.root_id() {
                let first = step.push(original.operator(inner)?.node.as_ref(), step.inputs())?;
                return step.push(step.original().node.as_ref(), &[first]);
            }
            step.keep()
        })?;
        let check = |physical: &PhysicalPlan, inner_pipeline: u32| -> Result<()> {
            let (mut rows, doc) = run_measured(&plan, physical, &resolver, 1)?;
            rows.sort_by_key(|row| row[0].as_i64());
            assert_eq!(rows, [[1, 2], [2, 1]].map(|r| r.map(Value::BigInt).to_vec()));
            assert_eq!(doc.pipelines.len(), inner_pipeline as usize + 1);
            let mut groups: Vec<_> =
                doc.operators.iter().filter(|op| op.kind == "Aggregate").collect();
            groups.sort_by_key(|op| op.pipeline);
            let [outer, inner] = groups[..] else { panic!("expected two grouped breakers") };
            assert_eq!((outer.pipeline, outer.rows_in, outer.rows_out), (1, 3, 2));
            assert_eq!((inner.pipeline, inner.rows_in, inner.rows_out), (inner_pipeline, 4, 3));
            if inner_pipeline == 2 {
                assert_eq!(inner.parent, Some(outer.id));
                assert_eq!(outer.id, Shape::of(&plan).operator(plan.root()));
                assert!(inner.id >= Shape::of(&plan).operators());
            }
            Ok(())
        };
        std::thread::scope(|scope| -> Result<()> {
            let other = scope.spawn(|| check(&rebuilt, 2));
            check(&original, 3)?;
            other.join().unwrap()
        })?;
        check(&original, 3)
    }

    #[test]
    fn narrowing_uses_the_driving_scan_occurrence() -> Result<()> {
        let mut catalog = TestStore::new();
        let t = QualifiedName::new("memory", "main", "t");
        catalog.create_table(
            t.clone(),
            vec![Field::new("k", LogicalType::Integer), Field::new("v", LogicalType::Integer)],
        )?;
        catalog.table_mut(&t)?.rows_mut().append_rows(
            &[[1, 1], [2, 1], [2, 1], [3, 2]].map(|r| r.map(Value::Integer).to_vec()),
        )?;
        for (name, k) in [("a", 1), ("b", 2)] {
            let name = QualifiedName::new("memory", "main", name);
            catalog.create_table(name.clone(), vec![Field::new("k", LogicalType::Integer)])?;
            catalog.table_mut(&name)?.rows_mut().append_rows(&[vec![Value::Integer(k)]])?;
        }
        // Both occurrences expose #0.0, but only inside the build of the middle
        // join does a semi join establish that k = 1. The outer probe needs k = 2.
        let joins = concat!(
            "Join SEMI on=[(#0.0::INTEGER = #4.0::INTEGER)::BOOLEAN] build=right\n",
            "  Join SEMI on=[(#0.1::INTEGER = #3.0::INTEGER)::BOOLEAN] build=right\n",
            "    TableScan memory.main.t AS t #0 [k::INTEGER, v::INTEGER]\n",
            "    Project #3 [#0.0::INTEGER AS k]\n",
            "      Join SEMI on=[(#0.0::INTEGER = #1.0::INTEGER)::BOOLEAN] build=right\n",
            "        TableScan memory.main.t AS t #0 [k::INTEGER, v::INTEGER]\n",
            "        TableScan memory.main.a AS a #1 [k::INTEGER]\n",
            "  TableScan memory.main.b AS b #4 [k::INTEGER]"
        );
        let plan = Plan::parse(joins)?;
        let original = brew_physical_planner::plan_physical(&plan, plan.root())?;
        let mut ops = original.operators().to_vec();
        ops[1] = ops[0].clone();
        // The middle join now has no logical join at its diagnostic origin.
        // Its physical probe still carries the outer restriction.
        ops[5].logical = ops[0].logical;
        let shared = PhysicalPlan::new(ops.clone(), &plan)?;
        let middle = ops[5].node.downcast_ref::<brew_physical_planner::Join>().unwrap();
        let mut marking = middle.clone();
        marking.build = brew_physical_planner::BuildSide::Left;
        ops[5].node = Arc::new(marking);
        let swapped = PhysicalPlan::new(ops, &plan)?;
        for (physical, expected) in [(&original, 2), (&shared, 2), (&swapped, 4), (&shared, 2)] {
            let (rows, doc) = run_measured(&plan, physical, &TestCatalog(&catalog), 4)?;
            assert_eq!(rows, vec![vec![Value::Integer(2), Value::Integer(1)]; 2]);
            // A marking join cannot pass the outer filter into its build.
            let mut scans = doc
                .operators
                .iter()
                .filter(|op| op.kind == "Scan")
                .map(|op| op.rows_out)
                .collect::<Vec<_>>();
            scans.sort_unstable();
            assert_eq!(scans, [1, 1, 1, expected]);
        }

        // An enclosing left join forces the whole plan onto the legacy path.
        let legacy = Plan::parse(&format!(
            "Join LEFT on=[(#0.0::INTEGER = #5.0::INTEGER)::BOOLEAN]\n  {}\n  TableScan memory.main.b AS c #5 [k::INTEGER]",
            joins.replace('\n', "\n  ")
        ))?;
        let physical = brew_physical_planner::plan_physical(&legacy, legacy.root())?;
        assert!(physical.execution_topology_with_joins(&legacy, false)?.0.is_none());
        let chunks = build(&legacy, &TestCatalog(&catalog))?
            .collect(&Cancel::new(), &brew_pipeline::Pool::default())?;
        let rows: Vec<_> = chunks
            .iter()
            .flat_map(|chunk| (0..chunk.len()).map(|row| chunk.row(row).collect::<Vec<_>>()))
            .collect();
        assert_eq!(rows, vec![[2, 1, 2].map(Value::Integer).to_vec(); 2]);
        Ok(())
    }

    #[test]
    fn nested_self_join_binds_build_and_probe_per_occurrence() -> Result<()> {
        use brew_physical_planner::{BuildSide, Join};

        let mut catalog = TestStore::new();
        let name = QualifiedName::new("memory", "main", "t");
        catalog.create_table(
            name.clone(),
            vec![Field::new("k", LogicalType::Integer), Field::new("v", LogicalType::Integer)],
        )?;
        catalog
            .table_mut(&name)?
            .rows_mut()
            .append_rows(&[[1, 10], [1, 20], [2, 30]].map(|r| r.map(Value::Integer).to_vec()))?;
        let resolver = TestCatalog(&catalog);
        let plan = Plan::parse(concat!(
            "Join INNER on=[(#0.0::INTEGER = #2.0::INTEGER)::BOOLEAN] build=right\n",
            "  Join INNER on=[(#0.0::INTEGER = #1.0::INTEGER)::BOOLEAN, (#0.1::INTEGER < #1.1::INTEGER)::BOOLEAN] build=left\n",
            "    TableScan memory.main.t AS a #0 [k::INTEGER, v::INTEGER]\n",
            "    TableScan memory.main.t AS b #1 [k::INTEGER, v::INTEGER]\n",
            "  TableScan memory.main.t AS c #2 [k::INTEGER, v::INTEGER]"
        ))?;
        let original = brew_physical_planner::plan_physical(&plan, plan.root())?;
        let mut ops = original.operators().to_vec();
        let scan_origin = ops[0].logical;
        for op in &mut ops {
            if let Some(join) = op.node.downcast_ref::<Join>() {
                if op.logical == plan.root() {
                    let mut swapped = join.clone();
                    swapped.build = BuildSide::Left;
                    op.node = Arc::new(swapped);
                }
                op.logical = plan.root();
            } else {
                op.logical = scan_origin;
            }
        }
        let swapped = PhysicalPlan::new(ops, &plan)?;
        let check = |physical: &PhysicalPlan, left: bool| -> Result<()> {
            let (mut rows, doc) = run_measured(&plan, physical, &resolver, 3)?;
            rows.sort_by_key(|row| row[5].as_i64());
            assert_eq!(
                rows,
                [[1, 10, 1, 20, 1, 10], [1, 10, 1, 20, 1, 20]]
                    .map(|r| r.map(Value::Integer).to_vec())
            );
            // Shape reports two separate probe pipelines here. A streaming probe
            // executes on its consumer's pipeline, including a parent's build.
            assert_eq!(Shape::of(&plan).pipelines(), 5);
            assert_eq!(doc.pipelines.len(), 3);
            assert_eq!(doc.operators.len(), 7);
            let outer = doc.operators.iter().find(|op| op.parent.is_none()).unwrap();
            let inner =
                doc.operators.iter().find(|op| op.kind == "Probe" && op.parent.is_some()).unwrap();
            assert_eq!(outer.kind, "Probe");
            assert_eq!((outer.pipeline, outer.rows_out), (0, 2));
            assert_eq!((inner.pipeline, inner.rows_out), (u32::from(left), 1));
            let gather = |pipeline| {
                doc.operators
                    .iter()
                    .find(|op| op.kind == "Gather" && op.pipeline == pipeline)
                    .unwrap()
            };
            assert_eq!((gather(2).parent, gather(2).rows_in), (Some(inner.id), 3));
            for (probe, build) in [(outer, gather(1)), (inner, gather(2))] {
                let joined = probe.joined.as_ref().unwrap();
                assert_eq!(joined.algorithm, brew_common::metrics::Algorithm::Hash);
                assert_eq!(joined.build_rows, build.rows_in);
            }
            assert_eq!(gather(1).parent, Some(outer.id));
            assert_eq!(gather(1).rows_in, if left { 1 } else { 3 });
            assert_eq!(inner.parent, Some(if left { gather(1).id } else { outer.id }));
            for parent in [gather(2), inner, if left { outer } else { gather(1) }] {
                let scan = doc
                    .operators
                    .iter()
                    .find(|op| op.parent == Some(parent.id) && op.kind == "Scan")
                    .unwrap();
                assert_eq!(scan.pipeline, parent.pipeline);
                assert_eq!(scan.rows_out, parent.rows_in);
            }
            Ok(())
        };
        check(&original, false)?;
        std::thread::scope(|scope| -> Result<()> {
            let other = scope.spawn(|| check(&swapped, true));
            check(&swapped, true)?;
            other.join().unwrap()
        })?;
        check(&original, false)
    }

    #[test]
    fn nested_semi_anti_keep_subject_columns_and_separate_build_counters() -> Result<()> {
        use brew_physical_planner::{BuildSide, Join};

        let mut catalog = TestStore::new();
        let name = QualifiedName::new("memory", "main", "t");
        catalog.create_table(
            name.clone(),
            vec![Field::new("k", LogicalType::Integer), Field::new("v", LogicalType::Integer)],
        )?;
        catalog.table_mut(&name)?.rows_mut().append_rows(&[
            vec![Value::Integer(1), Value::Integer(10)],
            vec![Value::Integer(1), Value::Integer(20)],
            vec![Value::Integer(2), Value::Integer(30)],
            vec![Value::Null, Value::Integer(40)],
        ])?;
        let resolver = TestCatalog(&catalog);
        let plan = Plan::parse(concat!(
            "Project #3 [#0.1::INTEGER AS v]\n",
            "  Join ANTI on=[(#0.0::INTEGER = #2.0::INTEGER)::BOOLEAN, (#0.1::INTEGER < #2.1::INTEGER)::BOOLEAN] build=right\n",
            "    Join SEMI on=[(#1.0::INTEGER = #0.0::INTEGER)::BOOLEAN] build=left\n",
            "      TableScan memory.main.t AS a #0 [k::INTEGER, v::INTEGER]\n",
            "      TableScan memory.main.t AS b #1 [k::INTEGER, v::INTEGER]\n",
            "    TableScan memory.main.t AS c #2 [k::INTEGER, v::INTEGER]"
        ))?;
        let original = brew_physical_planner::plan_physical(&plan, plan.root())?;
        let mut ops = original.operators().to_vec();
        let origin = ops[4].logical;
        for (at, side) in [(2, BuildSide::Right), (4, BuildSide::Left)] {
            let mut join = ops[at].node.downcast_ref::<Join>().unwrap().clone();
            join.build = side;
            ops[at].node = Arc::new(join);
            ops[at].logical = origin;
        }
        ops[0].logical = ops[1].logical;
        ops[3].logical = ops[1].logical;
        let swapped = PhysicalPlan::new(ops, &plan)?;
        let check = |physical: &PhysicalPlan, outer_marks: bool| -> Result<()> {
            let (mut rows, doc) = run_measured(&plan, physical, &resolver, 3)?;
            rows.sort_by_key(|r| r[0].as_i64());
            assert_eq!(rows, [vec![Value::Integer(20)], vec![Value::Integer(30)]]);
            assert_eq!(doc.pipelines.len(), 4);
            assert_eq!(doc.operators.len(), 8);
            assert_eq!(doc.operators.iter().filter(|op| op.kind == "Scan").count(), 3);
            for (kind, outer) in [("Mark", outer_marks), ("Probe", !outer_marks)] {
                let join = doc.operators.iter().find(|op| op.kind == kind).unwrap();
                let gather = doc
                    .operators
                    .iter()
                    .find(|op| op.kind == "Gather" && op.parent == Some(join.id))
                    .unwrap();
                assert_eq!(join.rows_out, if outer { 2 } else { 3 });
                assert_eq!(gather.rows_in, if outer && outer_marks { 3 } else { 4 });
                let joined = join.joined.as_ref().unwrap();
                assert_eq!(joined.build_rows, gather.rows_in);
                assert_eq!(joined.algorithm, brew_common::metrics::Algorithm::Hash);
                assert!(
                    doc.pipelines[join.pipeline as usize].depends_on.contains(&gather.pipeline)
                );
            }
            Ok(())
        };
        check(&original, false)?;
        std::thread::scope(|scope| -> Result<()> {
            let other = scope.spawn(|| check(&swapped, true));
            check(&swapped, true)?;
            other.join().unwrap()
        })?;
        check(&original, false)
    }

    #[test]
    fn projected_self_join_reads_the_build_alias_after_reusing_a_scan_origin() -> Result<()> {
        let plan = Plan::parse(concat!(
            "Project #2 [#1.1::INTEGER AS value]\n",
            "  Join INNER on=[(#0.0::INTEGER = #1.0::INTEGER)::BOOLEAN] build=right\n",
            "    TableScan memory.main.t AS a #0 [k::INTEGER, v::INTEGER]\n",
            "    TableScan memory.main.t AS b #1 [k::INTEGER, v::INTEGER]"
        ))?;
        let mut catalog = TestStore::new();
        let name = QualifiedName::new("memory", "main", "t");
        catalog.create_table(
            name.clone(),
            vec![Field::new("k", LogicalType::Integer), Field::new("v", LogicalType::Integer)],
        )?;
        catalog
            .table_mut(&name)?
            .rows_mut()
            .append_rows(&[vec![Value::Integer(1), Value::Integer(42)]])?;
        let original = brew_physical_planner::plan_physical(&plan, plan.root())?;
        let mut ops = original.operators().to_vec();
        ops[1].logical = ops[0].logical;
        let changed = PhysicalPlan::new(ops, &plan)?;
        for physical in [&original, &changed, &original] {
            let (rows, _) = run_measured(&plan, physical, &TestCatalog(&catalog), 2)?;
            assert_eq!(rows, [vec![Value::Integer(42)]]);
        }
        Ok(())
    }

    #[test]
    fn mixed_hash_and_range_joins_fall_back_before_scans_open() -> Result<()> {
        let mut catalog = TestStore::new();
        let name = QualifiedName::new("memory", "main", "t");
        catalog.create_table(name.clone(), vec![Field::new("x", LogicalType::Integer)])?;
        catalog
            .table_mut(&name)?
            .rows_mut()
            .append_rows(&[vec![Value::Integer(1)], vec![Value::Integer(2)]])?;
        let plan = Plan::parse(concat!(
            "Join INNER on=[(#0.0::INTEGER = #2.0::INTEGER)::BOOLEAN] build=right\n",
            "  Join INNER on=[(#0.0::INTEGER < #1.0::INTEGER)::BOOLEAN]\n",
            "    TableScan memory.main.t AS a #0 [x::INTEGER]\n",
            "    TableScan memory.main.t AS b #1 [x::INTEGER]\n",
            "  TableScan memory.main.t AS c #2 [x::INTEGER]"
        ))?;
        let physical = brew_physical_planner::plan_physical(&plan, plan.root())?;
        assert!(physical.execution_topology_with_joins(&plan, false)?.0.is_none());
        SCAN_PREPARATIONS.set(0);
        let report = Report::new();
        let query = build_measured(
            &plan,
            &TestCatalog(&catalog),
            &Cancel::new(),
            &Memory::unlimited(),
            &Settings::new(),
            &Session::new(),
            &report,
        )?;
        let chunks = query.collect(&Cancel::new(), &brew_pipeline::Pool::default())?;
        assert_eq!(SCAN_PREPARATIONS.get(), 3);
        assert_eq!(chunks.iter().map(Chunk::len).sum::<usize>(), 1);
        assert_eq!(chunks[0].row(0).collect::<Vec<_>>(), [1, 2, 1].map(Value::Integer));
        let mut doc = brew_common::metrics::Document::new("");
        report.fill(&mut doc);
        assert_eq!(doc.pipelines.len(), Shape::of(&plan).pipelines());
        for kind in ["Probe", "Join"] {
            assert_eq!(doc.operators.iter().filter(|op| op.kind == kind).count(), 1);
        }
        Ok(())
    }

    #[test]
    fn same_origin_sorts_bind_distinct_pipelines_and_counters_per_execution() -> Result<()> {
        let plan = Plan::parse(concat!(
            "Limit 2 offset 0\n",
            "  Sort [#0.0::INTEGER ASC NULLS LAST]\n",
            "    TableScan memory.main.t AS t #0 [x::INTEGER]"
        ))?;
        let mut catalog = TestStore::new();
        let name = QualifiedName::new("memory", "main", "t");
        catalog.create_table(name.clone(), vec![Field::new("x", LogicalType::Integer)])?;
        catalog.table_mut(&name)?.rows_mut().append_rows(&[
            vec![Value::Integer(3)],
            vec![Value::Integer(1)],
            vec![Value::Integer(2)],
        ])?;
        let resolver = TestCatalog(&catalog);
        let original = brew_physical_planner::plan_physical(&plan, plan.root())?;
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
        let restored = expanded.rebuild(&plan, &mut |step| {
            if added.contains(&step.id()) {
                return Ok(step.inputs()[0]);
            }
            step.keep()
        })?;
        let check = |physical: &PhysicalPlan, sorts: usize| -> Result<()> {
            let (rows, metrics) = run_measured(&plan, physical, &resolver, 1)?;
            assert_eq!(rows, [vec![Value::Integer(1)], vec![Value::Integer(2)]]);
            let mut operators: Vec<_> =
                metrics.operators.iter().filter(|op| op.kind == "Sort").collect();
            operators.sort_by_key(|op| op.pipeline);
            assert_eq!(operators.len(), sorts);
            for (index, op) in operators.iter().enumerate() {
                assert_eq!(op.pipeline as usize, index + 1);
                assert_eq!((op.rows_in, op.rows_out), (3, 3));
                if index != 0 {
                    assert_eq!(op.parent, Some(operators[index - 1].id));
                }
            }
            Ok(())
        };
        std::thread::scope(|scope| -> Result<()> {
            let other = scope.spawn(|| check(&expanded, 3));
            check(&original, 1)?;
            other.join().unwrap()
        })?;
        check(&restored, 1)?;
        check(&original, 1)
    }

    #[test]
    fn same_origin_scan_on_two_ports_opens_once_per_occurrence() -> Result<()> {
        let mut catalog = TestStore::new();
        let name = QualifiedName::new("memory", "main", "t");
        catalog.create_table(name.clone(), vec![Field::new("x", LogicalType::Integer)])?;
        catalog
            .table_mut(&name)?
            .rows_mut()
            .append_rows(&[vec![Value::Integer(2)], vec![Value::Integer(1)]])?;
        for pair in ["SetOp UNION ALL #2", "CrossProduct"] {
            let plan = Plan::parse(&format!(
                "{pair}\n  Sort [#0.0::INTEGER ASC NULLS LAST]\n    TableScan memory.main.t AS a #0 [x::INTEGER]\n  TableScan memory.main.t AS b #1 [x::INTEGER]"
            ))?;
            let original = brew_physical_planner::plan_physical(&plan, plan.root())?;
            let mut operators = original.operators().to_vec();
            let left = original.input_id(original.root_id(), 0)?;
            let origin = original.operator(original.input_id(left, 0)?)?.logical;
            for op in &mut operators {
                if op.node.downcast_ref::<brew_physical_planner::TableScan>().is_some() {
                    op.logical = origin;
                }
            }
            let physical = PhysicalPlan::new(operators, &plan)?;
            let (mut rows, metrics) = run_measured(&plan, &physical, &TestCatalog(&catalog), 2)?;
            let scans: Vec<_> = metrics.operators.iter().filter(|op| op.kind == "Scan").collect();
            assert_eq!(scans.len(), 2);
            assert!(scans.iter().all(|scan| scan.rows_out == 2));
            assert_ne!(scans[0].parent, scans[1].parent);
            assert_ne!(scans[0].pipeline, scans[1].pipeline);
            rows.sort_by_key(|row| row.iter().map(Value::as_i64).collect::<Vec<_>>());
            let one = Value::Integer(1);
            let two = Value::Integer(2);
            if pair == "CrossProduct" {
                assert_eq!(
                    rows,
                    [
                        vec![one.clone(), one.clone()],
                        vec![one.clone(), two.clone()],
                        vec![two.clone(), one],
                        vec![two.clone(), two],
                    ]
                );
            } else {
                assert_eq!(rows, [vec![one.clone()], vec![one], vec![two.clone()], vec![two]]);
            }
        }
        Ok(())
    }

    fn run_custom_node(
        capabilities: Option<ExecutionCapabilities>,
        concurrent: bool,
    ) -> Result<Vec<Vec<Value>>> {
        // A physical extension may introduce a pipeline boundary over a logical stream.
        let plan = Plan::parse("Limit 1 offset 0\n  TableScan memory.main.t AS t #0 [x::INTEGER]")?;
        let mut catalog = TestStore::new();
        let name = QualifiedName::new("memory", "main", "t");
        catalog.create_table(name.clone(), vec![Field::new("x", LogicalType::Integer)])?;
        catalog
            .table_mut(&name)?
            .rows_mut()
            .append_rows(&[vec![Value::Integer(7)], vec![Value::Integer(9)]])?;
        let resolver = TestCatalog(&catalog);
        let input = plan.node(plan.root()).inputs().next().expect("limit input");
        let scan = brew_physical_planner::plan_physical(&plan, input)?;
        let mut operators = scan.operators().to_vec();
        let output = operators[0].output().clone();
        let provided = operators[0].node.properties();
        let finished = Arc::<std::sync::atomic::AtomicUsize>::default();
        operators.push(Operator {
            logical: plan.root(),
            node: Arc::new(TakeFirst {
                input: 0,
                output,
                provided,
                capabilities,
                finished: Arc::clone(&finished),
            }),
        });
        let physical = PhysicalPlan::new(operators, &plan)?;
        assert!(physical.explain().contains("TakeFirst"));
        let physical = physical.rewrite(&plan, &mut |node, context| {
            node.with_new_expressions(node.expressions(), context)
        })?;
        if capabilities == Some(ExecutionCapabilities::SINK) {
            assert!(physical.execution_topology(false).is_err());
            let graph = physical.execution_topology(true)?.unwrap();
            let stage = graph.stage(physical.root_id())?;
            assert_eq!(stage.output_pipeline, None);
            assert_eq!(stage.pipeline, ROOT);
        }
        let rows = run_reused_plan(&plan, &resolver, &physical, concurrent)?;
        if capabilities.is_some_and(|c| c.contains(ExecutionCapabilities::SINK)) {
            assert_eq!(finished.load(std::sync::atomic::Ordering::Relaxed), 2);
        }
        Ok(rows)
    }

    fn run_reused_plan<'a>(
        plan: &'a Plan,
        catalog: &dyn TableResolver<'a>,
        physical: &PhysicalPlan,
        concurrent: bool,
    ) -> Result<Vec<Vec<Value>>> {
        run_plan_twice(plan, catalog, physical, concurrent, |_| {
            // Each binding holds the exact same Arc as the reusable plan. A config-to-operator
            // conversion (even one returning identical rows) would leave these counts at one.
            for operator in physical.operators() {
                assert!(
                    Arc::strong_count(&operator.node) >= 2,
                    "pipeline must retain the same physical operator"
                );
            }
        })
    }

    fn run_plan_twice<'a>(
        plan: &'a Plan,
        catalog: &dyn TableResolver<'a>,
        physical: &PhysicalPlan,
        concurrent: bool,
        check: impl Fn(&[Pipeline<'a>]) + Sync,
    ) -> Result<Vec<Vec<Value>>> {
        let execute = || -> Result<Vec<Value>> {
            let cancel = Cancel::new();
            let memory = Memory::unlimited();
            let seams = Settings::new();
            let session = Session::new();
            let report = Report::new();
            let mut building = Building {
                join_dependencies: Vec::new(),
                aggregate_statistics: Default::default(),
                insert: None,
                plan,
                catalog,
                cancel: &cancel,
                memory: &memory,
                seams: &seams,
                session: &session,
                report: &report,
                explain: None,
                force_profiling: false,
                pipeline_offset: 0,
                shape: Shape::under(plan, plan.root()),
                topology: None,
                done: vec![],
                reads: false,
                drivers: vec![],
                armed: vec![],
                held: vec![],
            };
            let segment = match building.prepare_plan(physical, true, InputOptions::default())? {
                PreparedRoot::Terminal(schema) => {
                    let query = Query::new(building.done, building.drivers, None, schema)?;
                    assert_eq!(query.pipelines(), 1);
                    query.run(&cancel, &brew_pipeline::Pool::default())?;
                    return Ok(Vec::new());
                }
                PreparedRoot::Open(segment) => segment,
            };
            check(&building.done);
            if physical.root().node.execution_capabilities()? == ExecutionCapabilities::BREAKER {
                assert_eq!(segment.after, [1]);
                assert_eq!(building.topology.as_ref().unwrap().graph.dependencies()[0], [1]);
            }
            let schema = segment.schema.clone();
            let (sink, reader) = root_in_order(BufferId(0), None);
            building.close(segment, ROOT, Arc::new(sink))?;
            let query = Query::new(building.done, building.drivers, Some(reader), schema)?;
            let chunks = query.collect(&cancel, &brew_pipeline::Pool::default())?;
            let mut values = vec![];
            for chunk in chunks {
                for row in 0..chunk.len() {
                    values.extend(chunk.row(row));
                }
            }
            Ok(values)
        };
        if concurrent {
            std::thread::scope(|scope| {
                let first = scope.spawn(execute);
                let second = scope.spawn(execute);
                Ok(vec![
                    first.join().expect("first execution")?,
                    second.join().expect("second execution")?,
                ])
            })
        } else {
            Ok(vec![execute()?, execute()?])
        }
    }

    #[test]
    fn a_new_physical_operator_executes_itself_with_fresh_state_each_time() {
        SCAN_PREPARATIONS.with(|count| count.set(0));
        assert_eq!(
            run_custom_node(Some(ExecutionCapabilities::STREAM), false)
                .expect("operator execution"),
            vec![vec![Value::Integer(7)], vec![Value::Integer(7)]]
        );
        assert_eq!(SCAN_PREPARATIONS.with(std::cell::Cell::get), 2);
    }

    #[test]
    fn one_physical_plan_can_execute_concurrently_with_independent_cursors() {
        assert_eq!(
            run_custom_node(Some(ExecutionCapabilities::STREAM), true)
                .expect("concurrent execution"),
            vec![vec![Value::Integer(7)], vec![Value::Integer(7)]]
        );
    }

    #[test]
    fn external_scan_runs_in_the_same_pipeline_with_fresh_cursors() {
        use brew_storage::table_scanner::{
            LocalScanCursor, MorselPlan, ScanHints, ScanStatus, TableScanner,
        };
        use brew_vector::{Chunk, Vector};

        #[derive(Debug)]
        struct StaticSource {
            schema: Vec<Field>,
            chunks: Vec<Chunk>,
        }

        #[derive(Debug)]
        struct StaticCursor {
            chunks: Vec<Chunk>,
            pos: usize,
        }

        impl LocalScanCursor for StaticCursor {
            fn next_chunk(&mut self, out: &mut Chunk) -> Result<ScanStatus> {
                if self.pos >= self.chunks.len() {
                    return Ok(ScanStatus::Finished);
                }
                *out = self.chunks[self.pos].clone();
                self.pos += 1;
                Ok(ScanStatus::HaveMore)
            }
        }

        impl TableScanner for StaticSource {
            fn name(&self) -> &'static str {
                "static"
            }

            fn schema(&self) -> &[Field] {
                &self.schema
            }

            fn prepare(&self, hints: &ScanHints) -> Result<MorselPlan> {
                Ok(MorselPlan {
                    morsel_count: Some(self.chunks.len()),
                    estimated_rows: None,
                    max_threads: hints.max_threads.min(1),
                })
            }

            fn init_local(&self) -> Result<Box<dyn LocalScanCursor>> {
                Ok(Box::new(StaticCursor { chunks: self.chunks.clone(), pos: 0 }))
            }
        }

        let plan = Plan::parse("TableScan memory.main.t AS t #0 [id::BIGINT]").unwrap();
        let rows = vec![Value::BigInt(10), Value::BigInt(20), Value::BigInt(30)];
        let source = Arc::new(StaticSource {
            schema: vec![Field::new("id", LogicalType::BigInt)],
            chunks: vec![
                Chunk::new(vec![Vector::from_values(LogicalType::BigInt, &rows).unwrap()]).unwrap(),
            ],
        });
        let scan = brew_physical_planner::TableScan::from_scanner(source, 0).unwrap();
        let physical =
            PhysicalPlan::new(vec![Operator { logical: plan.root(), node: Arc::new(scan) }], &plan)
                .unwrap();
        assert!(physical.explain().contains("Scan (static)"));
        let store = TestStore::new();
        let results = run_reused_plan(&plan, &TestCatalog(&store), &physical, true).unwrap();
        assert_eq!(results, vec![rows; 2]);
    }

    #[test]
    fn ordering_executes_rewritten_roots_with_the_original_direction_and_null_order() -> Result<()>
    {
        let catalog = TestStore::new();
        let resolver = TestCatalog(&catalog);
        let pair = |a, b| [Value::Integer(a), Value::Integer(b)];
        let a = pair(1, 7);
        let b = pair(2, 7);
        let c = [Value::Integer(3), Value::Null];
        let d = pair(4, 2);
        for (op, original, changed) in [
            (
                "Sort",
                vec![d.clone(), c.clone(), b.clone(), a.clone()],
                vec![a.clone(), b.clone(), d.clone(), c.clone()],
            ),
            ("TopN 2 offset 1", vec![c, b.clone()], vec![b, d]),
        ] {
            let plan = Plan::parse(&format!(
                "{op} [#0.0::INTEGER DESC NULLS LAST, #0.1::INTEGER ASC NULLS FIRST]\n  \
                Values #0 [x::INTEGER, y::INTEGER] rows=[[1::INTEGER, 7::INTEGER], \
                [2::INTEGER, 7::INTEGER], [3::INTEGER, NULL::INTEGER], [4::INTEGER, 2::INTEGER]]"
            ))?;
            let physical = brew_physical_planner::plan_physical(&plan, plan.root())?;
            let rewrite = physical.rewrite(&plan, &mut |node, ctx| {
                let mut roots = node.expressions().to_vec();
                if ctx.logical == plan.root() {
                    roots.reverse();
                }
                node.with_new_expressions(&roots, ctx)
            })?;
            for (candidate, expected, unchanged) in
                [(&rewrite, changed, false), (&physical, original, true)]
            {
                let expected = expected.into_iter().flatten().collect::<Vec<_>>();
                let rows = run_plan_twice(&plan, &resolver, candidate, true, |_| {
                    if let Some(top) = candidate.root().node.downcast_ref::<TopN>() {
                        assert_eq!(top.logical_keys(&plan).is_some(), unchanged);
                    }
                })?;
                assert_eq!(rows, vec![expected; 2]);
            }
        }
        Ok(())
    }

    #[test]
    fn caller_feedback_rejects_a_different_column_in_the_same_slot() -> Result<()> {
        let mut catalog = TestStore::new();
        let name = QualifiedName::new("memory", "main", "t");
        catalog.create_table(
            name.clone(),
            vec![Field::new("x", LogicalType::Integer), Field::new("y", LogicalType::Integer)],
        )?;
        catalog
            .table_mut(&name)?
            .rows_mut()
            .append_rows(&[vec![Value::Integer(1), Value::Integer(9)]])?;
        let plan = Plan::parse(concat!(
            "TopN 1 offset 0 [#0.0::INTEGER ASC NULLS LAST]\n",
            "  TableScan memory.main.t AS t #0 [x::INTEGER, y::INTEGER]"
        ))?;
        let cut = TopCut::of(&plan, plan.root()).unwrap();
        cut.reached(&Value::Integer(2));
        // A caller planning the input separately can reuse both the index and slot.
        // Applying x's threshold or join keys to y would drop the winning row.
        let input = Plan::parse("TableScan memory.main.t AS t #0 [y::INTEGER, x::INTEGER]")?;
        let cancel = Cancel::new();
        let session = Session::new();
        let resolver = TestCatalog(&catalog);
        let source = plan.node(plan.root()).inputs().next().unwrap();
        let own = Handoff::for_scan(&plan, &resolver, &session, source, 0, false);
        own.fill(&LogicalType::Integer, &[1])?;
        let also = Handoff::for_scan(&plan, &resolver, &session, source, 1, true);
        also.fill(&LogicalType::Integer, &[9])?;
        for hands in [vec![], vec![own, also]] {
            let (sink, reader) = root(BufferId(0), None);
            let query = build_handed_into(
                &input,
                &resolver,
                &cancel,
                &Memory::unlimited(),
                &Settings::new(),
                &session,
                Arc::new(sink),
                false,
                Some(&cut),
                &hands,
            )?;
            query.run(&cancel, &brew_pipeline::Pool::default())?;
            let chunks = reader.drain()?;
            assert_eq!(chunks.iter().map(Chunk::len).sum::<usize>(), 1);
            assert_eq!(chunks[0].value_at(0, 1), Value::Integer(1));
        }
        Ok(())
    }

    #[test]
    fn join_feedback_stops_at_an_unknown_stream() -> Result<()> {
        let plan = Plan::parse(concat!(
            "Join SEMI on=[(#0.0::INTEGER = #1.0::INTEGER)::BOOLEAN] build=right\n",
            "  Limit 1 offset 0\n",
            "    TableScan memory.main.t AS t #0 [x::INTEGER]\n",
            "  Values #1 [k::INTEGER] rows=[[2::INTEGER]]"
        ))?;
        let original = brew_physical_planner::plan_physical(&plan, plan.root())?;
        let mut ops = original.operators().to_vec();
        ops[1].node = Arc::new(TakeFirst {
            input: 0,
            output: ops[0].output().clone(),
            provided: ops[0].node.properties(),
            capabilities: Some(ExecutionCapabilities::STREAM),
            finished: Arc::default(),
        });
        let physical = PhysicalPlan::new(ops, &plan)?;
        let catalog = reduction_catalog()?;
        for candidate in [&original, &physical] {
            let (rows, doc) = run_measured(&plan, candidate, &TestCatalog(&catalog), 1)?;
            // Filtering before TakeFirst would turn the first row (1) into 2.
            assert!(rows.is_empty());
            assert_eq!(doc.operators.iter().find(|op| op.kind == "Scan").unwrap().rows_out, 3);
        }
        Ok(())
    }

    #[test]
    fn top_n_feedback_stops_at_an_unknown_stream() -> Result<()> {
        let plan = Plan::parse(concat!(
            "TopN 1 offset 0 [#0.0::INTEGER DESC NULLS LAST]\n",
            "  Limit 1 offset 0\n",
            "    TableScan memory.main.t AS t #0 [x::INTEGER]"
        ))?;
        let original = brew_physical_planner::plan_physical(&plan, plan.root())?;
        let mut ops = original.operators().to_vec();
        ops[1].node = Arc::new(TakeFirst {
            input: 0,
            output: ops[0].output().clone(),
            provided: ops[0].node.properties(),
            capabilities: Some(ExecutionCapabilities::STREAM),
            finished: Arc::default(),
        });
        let physical = PhysicalPlan::new(ops, &plan)?;
        let catalog = reduction_catalog()?;
        for candidate in [&original, &physical] {
            let graph = candidate.execution_topology(false)?.unwrap();
            assert_eq!(graph.stage(candidate.root_id())?.cutoff_scan, None);
            let rows =
                run_plan_twice(&plan, &TestCatalog(&catalog), candidate, true, |pipelines| {
                    assert!(pipelines[0].source().ordered_morsels());
                })?;
            assert_eq!(rows, vec![vec![Value::Integer(1)]; 2]);
        }
        Ok(())
    }

    #[test]
    fn top_n_feedback_follows_the_port_even_for_the_same_scan_and_origin() -> Result<()> {
        let plan = Plan::parse(concat!(
            "Project #3 [#2.0::INTEGER AS x]\n",
            "  SetOp UNION ALL #2\n",
            "    TopN 1 offset 0 [#0.0::INTEGER ASC NULLS LAST]\n",
            "      TableScan memory.main.t AS a #0 [x::INTEGER]\n",
            "    TopN 1 offset 0 [#1.0::INTEGER DESC NULLS FIRST]\n",
            "      TableScan memory.main.t AS b #1 [x::INTEGER]"
        ))?;
        let original = brew_physical_planner::plan_physical(&plan, plan.root())?;
        let mut ops = original.operators().to_vec();
        // Share the scan description and rewrite the second key to that layout.
        // Only the physical occurrence distinguishes the two cursors.
        ops[2] = ops[0].clone();
        let left = ops[1].node.downcast_ref::<TopN>().unwrap();
        let right = ops[3].node.downcast_ref::<TopN>().unwrap();
        ops[3].node = Arc::new(TopN {
            exprs: left.exprs.clone(),
            output: left.output.clone(),
            ..right.clone()
        });
        let physical = PhysicalPlan::new(ops, &plan)?;
        let graph = physical.execution_topology(false)?.unwrap();
        let union = physical.input_id(physical.root_id(), 0)?;
        let mut catalog = TestStore::new();
        let name = QualifiedName::new("memory", "main", "t");
        catalog.create_table(name.clone(), vec![Field::new("x", LogicalType::Integer)])?;
        catalog
            .table_mut(&name)?
            .rows_mut()
            .append_rows(&[vec![Value::Integer(7)], vec![Value::Null]])?;
        let rows = run_plan_twice(&plan, &TestCatalog(&catalog), &physical, true, |pipelines| {
            for port in [0, 1] {
                let top = physical.input_id(union, port).unwrap();
                let scan = physical.input_id(top, 0).unwrap();
                assert_eq!(graph.stage(top).unwrap().cutoff_scan, Some(scan));
                let id = graph.stage(scan).unwrap().pipeline;
                let pipeline = pipelines.iter().find(|p| p.id().0 == id).unwrap();
                assert_eq!(pipeline.source().ordered_morsels(), port == 1);
            }
        })?;
        assert_eq!(rows, vec![vec![Value::Integer(7), Value::Null]; 2]);
        Ok(())
    }

    #[test]
    fn pruning_stops_at_a_projection_with_the_scans_origin() -> Result<()> {
        use brew_physical_planner::{Project, TableScan};
        let mut catalog = TestStore::new();
        let name = QualifiedName::new("memory", "main", "t");
        catalog.create_table(name.clone(), vec![Field::new("s", LogicalType::Varchar)])?;
        catalog
            .table_mut(&name)?
            .rows_mut()
            .append_rows(&[vec![Value::Varchar("absent".into())], vec![Value::Null]])?;
        for predicate in [
            "(#0.0::VARCHAR = 'found'::VARCHAR)::BOOLEAN",
            "\"~~\"(#0.0::VARCHAR, '%found%'::VARCHAR)::BOOLEAN",
        ] {
            let plan = Plan::parse(&format!(
                "Filter {predicate}\n  Project #0 ['found'::VARCHAR AS s]\n    TableScan memory.main.t AS t #0 [s::VARCHAR]"
            ))?;
            let original = brew_physical_planner::plan_physical(&plan, plan.root())?;
            // A rewrite may emit a projection at the scan's logical origin.
            let project = &original.operators()[1];
            let physical = original.rebuild(&plan, &mut |step| {
                if step.original().node.downcast_ref::<TableScan>().is_some() {
                    let scan = step.keep()?;
                    step.push(project.node.as_ref(), &[scan])
                } else if step.original().node.downcast_ref::<Project>().is_some() {
                    Ok(step.inputs()[0])
                } else {
                    step.keep()
                }
            })?;
            let (rows, doc) = run_measured(&plan, &physical, &TestCatalog(&catalog), 1)?;
            assert_eq!(rows, vec![vec![Value::Varchar("found".into())]; 2], "{predicate}");
            let scan = doc.operators.iter().find(|op| op.kind == "Scan").unwrap();
            assert_eq!((scan.rows_out, scan.parts_pruned), (2, 0));
        }
        Ok(())
    }

    #[test]
    fn pruning_uses_bound_slots_after_a_scan_reorders_columns() -> Result<()> {
        use brew_physical_planner::{ScanPredicate, TableScan};
        let mut catalog = TestStore::new();
        let name = QualifiedName::new("memory", "main", "t");
        let fields =
            vec![Field::new("a", LogicalType::Integer), Field::new("b", LogicalType::Integer)];
        catalog.create_table(name.clone(), fields.clone())?;
        catalog.table_mut(&name)?.rows_mut().append_rows(&[
            vec![Value::Integer(1), Value::Integer(2)],
            vec![Value::Null, Value::Integer(3)],
        ])?;
        let plan = Plan::parse(
            "Filter (#0.0::INTEGER = 1::INTEGER)::BOOLEAN\n  TableScan memory.main.t AS t #0 [a::INTEGER, b::INTEGER]",
        )?;
        let original = brew_physical_planner::plan_physical(&plan, plan.root())?;
        let mut ops = original.operators().to_vec();
        let mut scan = ops[0].node.downcast_ref::<TableScan>().unwrap().clone();
        scan.output = BoundSchema::new(
            fields.into_iter().rev().collect(),
            vec![ColumnBinding::new(0, 1), ColumnBinding::new(0, 0)],
        )?;
        // Rebuilding an existing scan must invalidate old proofs even when
        // the predicate expression itself stays the same.
        let rebuilt = original.rebuild(&plan, &mut |step| step.push(&scan, &[]))?;
        scan.predicate = ScanPredicate::bind(&plan, plan.root(), &scan.output)?;
        ops[0].node = Arc::new(scan);
        let physical = PhysicalPlan::new(ops, &plan)?;
        for candidate in [&rebuilt, &physical] {
            let (rows, _) = run_measured(&plan, candidate, &TestCatalog(&catalog), 1)?;
            assert_eq!(rows, [vec![Value::Integer(2), Value::Integer(1)]]);
        }
        Ok(())
    }

    #[test]
    fn pruning_only_leaves_exact_evaluation_to_the_sink() -> Result<()> {
        let catalog = reduction_catalog()?;
        let scan = "TableScan memory.main.t AS t #0 [x::INTEGER]";
        for (predicate, input, expected) in [
            ("< 0", scan.to_owned(), vec![]),
            ("> 1", scan.to_owned(), vec![1, 2, 3]),
            ("< 0", format!("Limit 1 offset 0\n    {scan}"), vec![1]),
            (
                "< 0",
                format!("Filter (#0.0::INTEGER > 1::INTEGER)::BOOLEAN\n    {scan}"),
                vec![2, 3],
            ),
        ] {
            let plan = Plan::parse(&format!(
                "Filter (#0.0::INTEGER {predicate}::INTEGER)::BOOLEAN\n  {input}"
            ))?;
            let (sink, reader) = root(BufferId(0), None);
            let cancel = Cancel::new();
            let query = build_pruned_into(
                &plan,
                &TestCatalog(&catalog),
                &cancel,
                &Memory::unlimited(),
                &Settings::new(),
                &Session::new(),
                Arc::new(sink),
            )?;
            query.run(&cancel, &brew_pipeline::Pool::default())?;
            let chunks = reader.drain()?;
            let rows: Vec<_> = chunks
                .iter()
                .flat_map(|chunk| (0..chunk.len()).map(|row| chunk.value_at(row, 0)))
                .collect();
            assert_eq!(rows, expected.into_iter().map(Value::Integer).collect::<Vec<_>>());
        }
        Ok(())
    }

    #[test]
    fn rewritten_scan_keeps_its_original_plan_reusable() {
        let mut plan = Plan::parse("Filter (#0.0::INTEGER < 0::INTEGER)::BOOLEAN\n  TableScan memory.main.t AS t #0 [x::INTEGER]").unwrap();
        let replacement = plan.add_constant(Value::Boolean(true));
        let mut catalog = TestStore::new();
        let name = QualifiedName::new("memory", "main", "t");
        catalog
            .create_table(name.clone(), vec![Field::new("x", LogicalType::Integer)])
            .expect("table");
        catalog
            .table_mut(&name)
            .expect("table")
            .rows_mut()
            .append_rows(&[vec![Value::Integer(7)], vec![Value::Integer(9)]])
            .expect("rows");
        let resolver = TestCatalog(&catalog);
        let physical =
            brew_physical_planner::plan_physical(&plan, plan.root()).expect("physical plan");
        let rewritten = physical
            .rewrite(&plan, &mut |node, context| node.with_new_expressions(&[replacement], context))
            .unwrap();
        assert_eq!(
            run_reused_plan(&plan, &resolver, &rewritten, true).unwrap(),
            vec![vec![Value::Integer(7), Value::Integer(9)]; 2]
        );
        assert_eq!(
            run_reused_plan(&plan, &resolver, &physical, true).unwrap(),
            vec![Vec::<Value>::new(); 2]
        );
    }

    #[test]
    fn scan_project_and_stream_filter_share_only_immutable_configuration() {
        let plan = Plan::parse("Filter (#1.0::INTEGER > 8::INTEGER)::BOOLEAN\n  Project #1 [\"+\"(#0.0::INTEGER, 1::INTEGER)::INTEGER AS x]\n    TableScan memory.main.t AS t #0 [x::INTEGER]").expect("logical plan");
        let mut catalog = TestStore::new();
        let name = QualifiedName::new("memory", "main", "t");
        catalog
            .create_table(name.clone(), vec![Field::new("x", LogicalType::Integer)])
            .expect("table");
        catalog
            .table_mut(&name)
            .expect("table")
            .rows_mut()
            .append_rows(&[vec![Value::Integer(7)], vec![Value::Integer(9)]])
            .expect("rows");
        let resolver = TestCatalog(&catalog);
        let physical =
            brew_physical_planner::plan_physical(&plan, plan.root()).expect("physical plan");
        assert_eq!(physical.operators().len(), 3);
        assert_eq!(
            physical.operators()[2].node.execution_capabilities().expect("filter role"),
            ExecutionCapabilities::STREAM
        );
        for concurrent in [false, true] {
            assert_eq!(
                run_reused_plan(&plan, &resolver, &physical, concurrent).expect("execution"),
                vec![vec![Value::Integer(10)], vec![Value::Integer(10)]]
            );
        }
    }

    #[test]
    fn invalid_origin_fails_before_opening_a_scan() -> Result<()> {
        SCAN_PREPARATIONS.with(|count| count.set(0));
        let plan = Plan::parse(
            "Sort [#0.0::INTEGER ASC NULLS LAST]\n  TableScan memory.main.t AS t #0 [x::INTEGER]",
        )?;
        let mut operators =
            brew_physical_planner::plan_physical(&plan, plan.root())?.operators().to_vec();
        operators[0].logical = NodeRef::MAX;
        let physical = PhysicalPlan::new(operators, &plan)?;
        let catalog = TestStore::new();
        let error =
            run_plan_twice(&plan, &TestCatalog(&catalog), &physical, false, |_| {}).unwrap_err();
        assert!(error.message().contains("physical origin"), "{error}");
        assert_eq!(SCAN_PREPARATIONS.with(std::cell::Cell::get), 0);
        Ok(())
    }

    #[test]
    fn an_unsupported_operator_is_rejected_before_any_cursor_opens() {
        SCAN_PREPARATIONS.with(|count| count.set(0));
        let error = run_custom_node(None, false).expect_err("unsupported execution");
        assert!(error.message().contains("TakeFirst"), "{error}");
        assert_eq!(SCAN_PREPARATIONS.with(std::cell::Cell::get), 0);
    }

    #[test]
    fn incompatible_roles_are_rejected_before_opening_resources() {
        SCAN_PREPARATIONS.with(|count| count.set(0));
        let capabilities = ExecutionCapabilities::SOURCE | ExecutionCapabilities::STREAM;
        let error =
            run_custom_node(Some(capabilities), false).expect_err("unsupported combination");
        assert!(error.message().contains("unsupported physical execution capabilities"), "{error}");
        assert_eq!(SCAN_PREPARATIONS.with(std::cell::Cell::get), 0);
    }

    #[test]
    fn terminal_sink_finishes_once_without_a_result_collector() {
        let rows = run_custom_node(Some(ExecutionCapabilities::SINK), true).expect("terminal");
        assert_eq!(rows, vec![Vec::<Value>::new(), Vec::new()]);
    }

    #[test]
    fn breaker_reads_each_executions_finalized_output() {
        for concurrent in [false, true] {
            let rows =
                run_custom_node(Some(ExecutionCapabilities::BREAKER), concurrent).expect("breaker");
            assert_eq!(rows, vec![vec![Value::Integer(7)], vec![Value::Integer(7)]]);
        }
    }
}
