//! Builds execution pipelines from executable physical operators produced by
//! `brew_physical_planner`.

use super::*;
use brew_physical_planner::{
    ExecutionCapabilities, OperatorStates, PhysicalOperator, PhysicalOperatorVisitor, PhysicalPlan,
    PrepareContext,
};

/// A terminal operator already owns its consumer. Only an open segment needs a root.
pub(super) enum PreparedRoot<'a> {
    Open(Segment<'a>),
    Terminal(BoundSchema),
}

struct PreparedExecution<'a> {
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
        mode: RootMode<'_>,
    ) -> Result<PreparedRoot<'a>> {
        match mode {
            RootMode::Insert(physical, state) => {
                self.insert = Some(state);
                self.prepare_plan(physical, allow_terminal)
            }
            RootMode::Planned(physical) => self.prepare_plan(physical, allow_terminal),
            RootMode::Execute => self.prepare_physical(reference, allow_terminal),
            RootMode::CompiledScan(operator) => {
                let mut scan = operator
                    .node
                    .downcast_ref::<brew_physical_planner::TableScan>()
                    .ok_or_else(|| Error::internal("compiled scan requires a TableScan"))?
                    .clone();
                if let Some(predicate) = scan.predicate.take() {
                    self.pruning = predicate.bounds.tests;
                    self.needles = predicate.bounds.needles;
                }
                let scan =
                    brew_physical_planner::Operator { logical: reference, node: Arc::new(scan) };
                let physical = PhysicalPlan::new(vec![scan], self.plan)?;
                self.prepare_plan(&physical, false)
            }
            RootMode::PruneFilter => {
                let Some(logical::Filter { input, predicate }) =
                    self.plan.node(reference).downcast_ref::<logical::Filter>().copied()
                else {
                    return Err(Error::internal("a pruned scan whose root is not a filter"));
                };
                self.pruning =
                    brew_logical_planner::optimizer::bounds::of(self.plan, input, predicate);
                self.needles =
                    brew_logical_planner::optimizer::bounds::needles(self.plan, input, predicate);
                self.prepare_physical(input, false)
            }
        }
    }

    fn prepare_physical(
        &mut self,
        reference: NodeRef,
        allow_terminal: bool,
    ) -> Result<PreparedRoot<'a>> {
        let physical = brew_physical_planner::plan_physical(self.plan, reference)?;
        let segment = self.prepare_plan(&physical, allow_terminal)?;
        #[cfg(test)]
        tests::record_prepared_plan(reference);
        Ok(segment)
    }

    fn prepare_plan(
        &mut self,
        physical: &PhysicalPlan,
        allow_terminal: bool,
    ) -> Result<PreparedRoot<'a>> {
        // Admit the complete graph before a cursor opens or any expression runs.
        let root_idx = physical.operators().len() - 1;
        let (terminal, extra_breakers) = physical.admit_execution(allow_terminal)?;
        if !extra_breakers.is_empty() {
            self.shape = Shape::under_with_breakers(
                self.plan,
                physical.root().logical_output(),
                &extra_breakers,
            );
            for id in self.shape.all() {
                self.report.pipeline(id);
                for &before in self.shape.waits_for(id) {
                    self.report.depends(id, before);
                }
            }
        }
        let segment = if terminal {
            let PreparedExecution { below, role: state, counters } =
                self.prepare_execution(physical, root_idx, ExecutionCapabilities::SINK)?;
            let sink = state.sink.ok_or_else(|| Error::internal("missing terminal sink"))?;
            let below = below.ok_or_else(|| Error::internal("missing terminal input"))?;
            self.close(
                below,
                ROOT,
                brew_pipeline::watch_sink(
                    sink,
                    counters.ok_or_else(|| Error::internal("missing operator counters"))?,
                ),
            );
            PreparedRoot::Terminal(physical.root().output().clone())
        } else {
            PreparedRoot::Open(self.lower_physical_node(physical, root_idx)?)
        };
        self.pruning.clear();
        self.needles.clear();
        Ok(segment)
    }

    fn lower_physical_node(&mut self, physical: &PhysicalPlan, at: usize) -> Result<Segment<'a>> {
        let operator = &physical.operators()[at];
        let reference = operator.logical;
        let id = self.shape.operator(reference);
        let pipeline = self.shape.pipeline(reference);

        // A runtime filter reaches a scan through a filter, projection, or table function and
        // through nothing else; a join that passes a driving row through unchanged passes its
        // inherited filters into `above`.
        let is_scan_like =
            operator.node.downcast_ref::<brew_physical_planner::TableScan>().is_some()
                || operator.node.downcast_ref::<brew_physical_planner::Filter>().is_some()
                || operator.node.downcast_ref::<brew_physical_planner::Project>().is_some();
        if !is_scan_like {
            let inherited = self.sideways.take();
            if sideways::through(self.plan.node(reference)).is_some() {
                self.above.extend(inherited);
            } else {
                self.above.clear();
            }
        }
        if !is_scan_like {
            self.cutoff = None;
        }

        struct LowerVisitor<'b, 'a, 's> {
            builder: &'b mut Building<'a, 's>,
            physical: &'b PhysicalPlan,
            at: usize,
            reference: NodeRef,
            id: u32,
            pipeline: u32,
            out: Option<Result<Segment<'a>>>,
        }

        impl<'a> PhysicalOperatorVisitor for LowerVisitor<'_, 'a, '_> {
            fn visit_dummy(&mut self, _: &brew_physical_planner::Dummy) {
                self.out = Some(self.builder.lower_executable_operator(self.physical, self.at));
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
                            done: Vec::new(),
                            reads: false,
                            drivers: Vec::new(),
                            pruning: Vec::new(),
                            needles: Vec::new(),
                            sideways: None,
                            above: Vec::new(),
                            armed: Vec::new(),
                            cutoff: None,
                            top_counts: Vec::new(),
                            marking: None,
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
                        child.close(below, ROOT, Arc::new(sink));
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
                self.out = Some(self.builder.lower_executable_operator(self.physical, self.at));
            }

            fn visit_lateral_function(&mut self, _: &brew_physical_planner::LateralFunction) {
                self.out = Some(self.builder.lower_executable_operator(self.physical, self.at));
            }

            fn visit_fetch(&mut self, _: &brew_physical_planner::Fetch) {
                self.out = Some(self.builder.lower_executable_operator(self.physical, self.at));
            }

            fn visit_filter(&mut self, filter_op: &brew_physical_planner::Filter) {
                self.out = Some((|| {
                    let operator = &self.physical.operators()[self.at];
                    let plan = self.builder.plan;
                    let input_idx = filter_op.input;
                    let input_logical = self.physical.operators()[input_idx].logical_output();
                    let logical_predicate = plan
                        .node(self.reference)
                        .downcast_ref::<logical::Filter>()
                        .map(|_| filter_op.predicate);
                    if let Some(pred) = logical_predicate {
                        self.builder.pruning =
                            brew_logical_planner::optimizer::bounds::of(plan, input_logical, pred);
                        self.builder.needles = brew_logical_planner::optimizer::bounds::needles(
                            plan,
                            input_logical,
                            pred,
                        );
                    }
                    let below = if let Some(pred) = logical_predicate
                        && let Some((agg_logical, call, minimum)) =
                            count_having_aggregate(plan, input_logical, pred)
                        && self.physical.operators()[input_idx]
                            .node
                            .downcast_ref::<brew_physical_planner::Aggregate>()
                            .is_some()
                    {
                        debug_assert_eq!(agg_logical, input_logical);
                        self.builder.lower_physical_aggregate(
                            self.physical,
                            input_idx,
                            AggregateBound {
                                max_groups: None,
                                top_counts: None,
                                having_count: Some((call, minimum)),
                                having_total: None,
                            },
                        )?
                    } else if let Some(pred) = logical_predicate
                        && let Some((agg_logical, call, minimum)) =
                            total_having_aggregate(plan, input_logical, pred)
                        && self.physical.operators()[input_idx]
                            .node
                            .downcast_ref::<brew_physical_planner::Aggregate>()
                            .is_some()
                    {
                        debug_assert_eq!(agg_logical, input_logical);
                        self.builder.lower_physical_aggregate(
                            self.physical,
                            input_idx,
                            AggregateBound {
                                max_groups: None,
                                top_counts: None,
                                having_count: None,
                                having_total: Some((call, minimum)),
                            },
                        )?
                    } else {
                        self.builder.lower_physical_node(self.physical, input_idx)?
                    };
                    self.builder.pruning.clear();
                    self.builder.needles.clear();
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
                        marking: self.builder.marking == Some(self.reference),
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

            fn visit_aggregate(&mut self, _: &brew_physical_planner::Aggregate) {
                let top_counts =
                    self.builder.top_counts.iter().find_map(|&(aggregate, bound, call)| {
                        (aggregate == self.reference).then_some((bound, call))
                    });
                self.out = Some(self.builder.lower_physical_aggregate(
                    self.physical,
                    self.at,
                    AggregateBound {
                        max_groups: None,
                        top_counts,
                        having_count: None,
                        having_total: None,
                    },
                ));
            }

            fn visit_grouping_sets(&mut self, _: &brew_physical_planner::GroupingSets) {
                self.out = Some(self.builder.lower_executable_operator(self.physical, self.at));
            }

            fn visit_insert(&mut self, _: &brew_physical_planner::Insert) {
                self.out = Some(Err(Error::internal("Insert cannot be an input relation")));
            }
            fn visit_limit(&mut self, _: &brew_physical_planner::Limit) {
                self.out = Some(self.builder.lower_executable_operator(self.physical, self.at));
            }

            fn visit_limit_ties(&mut self, _: &brew_physical_planner::LimitTies) {
                self.out = Some(self.builder.lower_executable_operator(self.physical, self.at));
            }

            fn visit_limit_percent(&mut self, _: &brew_physical_planner::LimitPercent) {
                self.out = Some(self.builder.lower_executable_operator(self.physical, self.at));
            }

            fn visit_sort(&mut self, _: &brew_physical_planner::Sort) {
                self.out = Some(self.builder.lower_executable_operator(self.physical, self.at));
            }

            fn visit_top_n(&mut self, _: &brew_physical_planner::TopN) {
                self.out = Some(self.builder.lower_executable_operator(self.physical, self.at));
            }

            fn visit_distinct(&mut self, _: &brew_physical_planner::Distinct) {
                self.out = Some(self.builder.lower_executable_operator(self.physical, self.at));
            }

            fn visit_link_join(&mut self, link_op: &brew_physical_planner::LinkJoin) {
                self.out =
                    Some(self.builder.lower_physical_link_join(self.physical, self.at, link_op));
            }

            fn visit_join(&mut self, _: &brew_physical_planner::Join) {
                self.out = Some(self.builder.lower_physical_join(self.physical, self.at));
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
                self.out = Some(self.builder.lower_executable_operator(self.physical, self.at));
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
                    );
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
                self.out = Some(self.builder.lower_physical_consistent(self.reference, cons_op));
            }

            fn visit_cte_scan(&mut self, cte_op: &brew_physical_planner::CteScan) {
                self.out = Some((|| {
                    let filling = self
                        .builder
                        .held
                        .iter()
                        .rev()
                        .find(|held| held.cte == cte_op.cte)
                        .and_then(|held| held.filling);
                    let mut segment =
                        self.builder.lower_executable_operator(self.physical, self.at)?;
                    segment.after.extend(filling);
                    Ok(segment)
                })());
            }

            fn visit_table_scan(&mut self, _: &brew_physical_planner::TableScan) {
                self.out = Some(self.builder.lower_executable_operator(self.physical, self.at));
            }

            fn visit_project(&mut self, _: &brew_physical_planner::Project) {
                self.out = Some(self.builder.lower_executable_operator(self.physical, self.at));
            }

            fn visit_extension(&mut self, _: &dyn PhysicalOperator) {
                self.out = Some(self.builder.lower_executable_operator(self.physical, self.at));
            }
        }

        let mut visitor =
            LowerVisitor { builder: self, physical, at, reference, id, pipeline, out: None };
        operator.node.accept(&mut visitor);
        visitor.out.expect("PhysicalOperatorVisitor sets out")
    }

    fn lower_executable_operator(
        &mut self,
        physical: &PhysicalPlan,
        at: usize,
    ) -> Result<Segment<'a>> {
        let operator = &physical.operators()[at];
        let reference = operator.logical;
        let kind = operator.node.execution_capabilities()?;
        let PreparedExecution { below, role, counters } =
            self.prepare_execution(physical, at, kind)?;
        let pipeline = self.shape.pipeline(reference);
        match (kind, role, below) {
            (ExecutionCapabilities::BREAKER, state, Some(below)) => {
                let counters =
                    counters.ok_or_else(|| Error::internal("missing operator counters"))?;
                self.connect_breaker(below, pipeline, state, operator.output().clone(), counters)
            }
            (ExecutionCapabilities::SOURCE, OperatorStates { source: Some(source), .. }, None) => {
                let segment = Segment::new(
                    brew_pipeline::watch_source(
                        source,
                        counters.ok_or_else(|| Error::internal("missing operator counters"))?,
                    ),
                    operator.output().clone(),
                );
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
        self.close(below, pipeline, brew_pipeline::watch_sink(sink, Arc::clone(&counters)));
        Ok(Segment::reading(brew_pipeline::watch_source(source, counters), schema, pipeline))
    }

    fn prepare_execution(
        &mut self,
        physical: &PhysicalPlan,
        at: usize,
        kind: ExecutionCapabilities,
    ) -> Result<PreparedExecution<'a>> {
        let operator = &physical.operators()[at];
        let reference = operator.logical;
        let id = self.shape.operator(reference);
        let pipeline = self.shape.pipeline(reference);
        let mut feedback = None;
        let below = match operator.node.inputs() {
            [] => None,
            [child] => {
                let max_groups = operator
                    .node
                    .downcast_ref::<brew_physical_planner::Limit>()
                    .and_then(brew_physical_planner::Limit::group_bound);
                if let Some(top) = operator.node.downcast_ref::<brew_physical_planner::TopN>()
                    && let Some(keys) = top.logical_keys(self.plan)
                {
                    let input = physical.operators()[*child].logical_output();
                    let saved = self.top_counts.len();
                    if let Some((aggregate, call)) = count_top_aggregate(self.plan, input, keys)
                        && let Ok(bound) = usize::try_from(top.count.saturating_add(top.offset))
                    {
                        self.top_counts.push((aggregate, bound, call));
                    }
                    let cutoff = Cutoff::new();
                    self.cutoff = Some(Arc::clone(&cutoff));
                    let child = self.lower_physical_node(physical, *child);
                    self.cutoff = None;
                    self.top_counts.truncate(saved);
                    let _ = cutoff::arm(&cutoff, self.plan, input, keys);
                    feedback = Some(cutoff);
                    Some(child?)
                } else if let Some(max_groups) = max_groups
                    && physical.operators()[*child]
                        .node
                        .downcast_ref::<brew_physical_planner::Aggregate>()
                        .is_some()
                {
                    Some(self.lower_physical_aggregate(
                        physical,
                        *child,
                        AggregateBound {
                            max_groups: Some(max_groups),
                            top_counts: None,
                            having_count: None,
                            having_total: None,
                        },
                    )?)
                } else {
                    Some(self.lower_physical_node(physical, *child)?)
                }
            }
            _ => {
                return Err(Error::internal(
                    "physical execution role has incompatible input arity",
                ));
            }
        };
        let fused = operator.node.fused_predicate();
        let counters = (kind != ExecutionCapabilities::PASS_THROUGH).then(|| {
            self.watch_doing(
                reference,
                fused,
                id,
                pipeline,
                operator.node.execution_name(),
                operator.node.source_name(),
            )
        });
        let input = below.as_ref().map(|s| &s.schema);
        let context = PrepareContext {
            plan: self.plan,
            logical: reference,
            inputs: input.as_slice(),
            seams: self.seams,
            session: self.session,
            marking: self.marking == Some(reference),
        };
        let role = match table_scan::try_prepare(self, operator, counters.clone())? {
            Some(state) => state,
            None => operator.node.clone().prepare_state_for_query(
                &context,
                &brew_physical_planner::ExecutionResources {
                    cutoff: feedback,
                    materialized: operator
                        .node
                        .downcast_ref::<brew_physical_planner::CteScan>()
                        .and_then(|cte| {
                            self.held
                                .iter()
                                .rev()
                                .find(|held| held.cte == cte.cte)
                                .map(|held| &held.chunks)
                        }),
                    ..self.resources(counters.as_ref())
                },
            )?,
        };
        if role.capabilities() != kind {
            return Err(Error::internal(
                "physical operator prepared different execution capabilities",
            ));
        }
        Ok(PreparedExecution { below, role, counters })
    }

    fn lower_physical_link_join(
        &mut self,
        physical: &PhysicalPlan,
        at: usize,
        link_op: &brew_physical_planner::LinkJoin,
    ) -> Result<Segment<'a>> {
        let reference = physical.operators()[at].logical;
        let id = self.shape.operator(reference);
        let pipeline = self.shape.pipeline(reference);
        let plan = self.plan;
        let child_logical = physical.operators()[link_op.inputs[0]].logical_output();
        let parent_logical = physical.operators()[link_op.inputs[1]].logical_output();
        let found = self.linked(
            reference,
            child_logical,
            parent_logical,
            link_op.conditions,
            link_op.keyed,
        )?;
        let below = self.lower_physical_node(physical, link_op.inputs[0])?;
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
        self.connect_probe(below, pipeline, state, schema, counters)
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

    fn lower_pair(&mut self, physical: &PhysicalPlan, at: usize) -> Result<Segment<'a>> {
        let op = &physical.operators()[at];
        let reference = op.logical;
        let order = op.node.input_order().ok_or_else(|| Error::internal("missing build phase"))?;
        let [held, driving] = order.ordered(op.node.inputs())?;
        let gathering = self
            .shape
            .build_pipeline(reference)
            .ok_or_else(|| Error::internal("missing build pipeline"))?;
        let pipeline = self.shape.pipeline(reference);
        let right = self.lower_physical_node(physical, held)?;
        let mut left = self.lower_physical_node(physical, driving)?;
        let ctx = PrepareContext {
            plan: self.plan,
            logical: reference,
            inputs: &[&left.schema, &right.schema],
            seams: self.seams,
            session: self.session,
            marking: false,
        };
        let BinaryStates { build, build_name, schema, probe } =
            op.node.prepare_pair(&ctx, self.memory)?;
        let build_counters =
            self.watch(reference, self.gathered(reference), gathering, build_name, None);
        self.close(right, gathering, brew_pipeline::watch_sink(build, build_counters));
        left.after.push(gathering);
        let counters =
            self.watch(reference, self.shape.operator(reference), pipeline, op.node.name(), None);
        self.connect_probe(left, pipeline, probe, schema, counters)
    }

    fn connect_probe(
        &mut self,
        below: Segment<'a>,
        pipeline: PipelineRef,
        state: OperatorStates<'a>,
        schema: BoundSchema,
        counters: Arc<Counters>,
    ) -> Result<Segment<'a>> {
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

    fn lower_physical_join(&mut self, physical: &PhysicalPlan, at: usize) -> Result<Segment<'a>> {
        let operator = &physical.operators()[at];
        let reference = operator.logical;
        let Some(join_op) = operator.node.downcast_ref::<brew_physical_planner::Join>() else {
            return Err(Error::internal("a join was built from a node that is not one"));
        };
        let plan = self.plan;
        let memory = self.memory;
        let id = self.shape.operator(reference);
        let pipeline = self.shape.pipeline(reference);
        let left_idx = join_op.inputs[0];
        let right_idx = join_op.inputs[1];
        let right_logical = physical.operators()[right_idx].logical_output();
        let kind = join_op.kind;
        let conditions = join_op.conditions;

        if self.session.rules().enabled(Rule::GraphReduction)
            && let Some(found) = walk(plan, self.catalog, kind, right_logical, conditions)
        {
            if let Some(inner_join) =
                physical.operators()[left_idx].node.downcast_ref::<brew_physical_planner::Join>()
            {
                let inner_right = physical.operators()[inner_join.inputs[1]].logical_output();
                if let Some(first) =
                    walk(plan, self.catalog, inner_join.kind, inner_right, inner_join.conditions)
                    && first.fuses_with(plan, &found)
                {
                    let below = self.lower_physical_node(physical, inner_join.inputs[0])?;
                    let operator =
                        Siblings::new(plan, first, &below.schema, self.seams, self.cancel.clone())?
                            .also(plan, found, &below.schema)?
                            .in_session(self.session);
                    let schema = below.schema.clone();
                    let counters = self.watch(reference, id, pipeline, "Siblings", None);
                    return Ok(below.then(Arc::new(Watched::new(operator, counters)), schema));
                }
            }
            let below = self.lower_physical_node(physical, left_idx)?;
            let operator =
                Siblings::new(plan, found, &below.schema, self.seams, self.cancel.clone())?
                    .in_session(self.session);
            let schema = below.schema.clone();
            let counters = self.watch(reference, id, pipeline, "Siblings", None);
            return Ok(below.then(Arc::new(Watched::new(operator, counters)), schema));
        }

        let order =
            join_op.input_order().ok_or_else(|| Error::internal("missing join input order"))?;
        let [held_idx, driving_idx] = order.ordered(&join_op.inputs)?;
        let parent = physical.operators()[held_idx].logical_output();
        let driving_logical = physical.operators()[driving_idx].logical_output();
        let gathering = self
            .shape
            .build_pipeline(reference)
            .ok_or_else(|| Error::internal("missing join build pipeline"))?;
        let above = std::mem::take(&mut self.above);
        let held = self.lower_physical_node(physical, held_idx)?;
        self.above = above;
        let held_schema = held.schema.clone();
        let built = join_op.prepare_build(memory);
        let watched = self.watch(reference, self.gathered(reference), gathering, "Gather", None);
        self.close(held, gathering, brew_pipeline::watch_sink(Arc::clone(&built.sink), watched));
        self.sideways = Some(Arc::clone(&built.filter));
        let from = self.armed.len();
        let mut driving = self.lower_physical_node(physical, driving_idx)?;
        self.sideways = None;
        self.above.clear();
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
        let lookup = |key, binding| {
            if self.session.rules().enabled(Rule::GraphReduction) {
                exact(plan, self.catalog, Some((parent, key)), driving_logical, binding)
            } else {
                None
            }
        };
        let filters = JoinFilters {
            relations: [parent, driving_logical],
            below: &self.armed[from..],
            exact: &lookup,
        };
        let filter = Arc::clone(&built.filter);
        let (state, schema, counters) =
            join_op.prepare_probe(&ctx, &self.resources(None), built, filters, |name| {
                self.watch(reference, id, pipeline, name, None)
            })?;
        self.armed.push(filter);
        driving.after.push(gathering);
        self.connect_probe(driving, pipeline, state, schema, counters)
    }

    fn lower_physical_aggregate(
        &mut self,
        physical: &PhysicalPlan,
        at: usize,
        bound: AggregateBound,
    ) -> Result<Segment<'a>> {
        self.sideways = None;
        self.above.clear();
        self.cutoff = None;
        let operator = &physical.operators()[at];
        let reference = operator.logical;
        let Some(agg_op) = operator.node.downcast_ref::<brew_physical_planner::Aggregate>() else {
            return Err(Error::internal("an aggregate was built from a node that is not one"));
        };
        let child = &physical.operators()[agg_op.input];
        let input = child.logical_output();
        // Stored answers inspect the logical predicate. A physical rewrite can
        // change which rows reach this aggregate without editing that arena.
        let original = child
            .node
            .downcast_ref::<brew_physical_planner::TableScan>()
            .and_then(|scan| scan.predicate.as_ref())
            .is_none_or(|p| p.is_original(self.plan));
        let index = agg_op.index;
        let groups = agg_op.groups;
        let aggregates = agg_op.aggregates;
        let stored = self.session.rules().enabled(Rule::StoredAnswers);
        if original
            && bound.max_groups.is_none()
            && bound.having_count.is_none()
            && let Some((reader, order, covered, group_type)) =
                covering_grouped_distinct(self.plan, self.catalog, input, groups, aggregates)?
        {
            let schema = BoundSchema::numbered(
                vec![
                    Field::new("group".to_string(), group_type),
                    Field::new("count".to_string(), LogicalType::BigInt),
                ],
                index,
            );
            let source = ProjectionDistinct::new(reader, order, covered, schema.clone());
            let id = self.shape.operator(reference);
            let pipeline = self.shape.pipeline(reference);
            let counters =
                self.watch(reference, id, pipeline, "Aggregate", Some("covering grouped distinct"));
            return Ok(Segment::new(Arc::new(Watched::new(source, counters)), schema));
        }
        if original
            && bound.max_groups.is_none()
            && bound.having_count.is_none()
            && let Some(values) =
                stored_summary(self.plan, self.catalog, input, groups, aggregates)?
        {
            let schema = summary_schema(self.plan, index, aggregates)?;
            let source = Summary::new(&schema, &values)?;
            let id = self.shape.operator(reference);
            let pipeline = self.shape.pipeline(reference);
            let counters = self.watch(reference, id, pipeline, "Aggregate", Some("stored summary"));
            return Ok(Segment::new(Arc::new(Watched::new(source, counters)), schema));
        }
        self.marking = marks_through(self.plan, input, groups, aggregates).then_some(input);
        let below = self.lower_physical_node(physical, agg_op.input);
        self.marking = None;
        let below = below?;
        let schema = agg_op.output.clone();
        let id = self.shape.operator(reference);
        let pipeline = self.shape.pipeline(reference);
        if original
            && stored
            && bound.max_groups.is_none()
            && let Some(records) = stored_host_groups(
                self.plan,
                self.catalog,
                input,
                groups,
                aggregates,
                bound.having_count,
            )?
        {
            let source = Frequencies::records(schema.clone(), records)?;
            let counters =
                self.watch(reference, id, pipeline, "Aggregate", Some("cask host groups"));
            return Ok(Segment::new(Arc::new(Watched::new(source, counters)), schema));
        }
        if original
            && let Some(wanted) = bound.max_groups
            && bound.top_counts.is_none()
            && bound.having_count.is_none()
            && let Some(frequencies) =
                stored_any_groups(self.plan, self.catalog, input, groups, aggregates, wanted)?
        {
            let source = Frequencies::grouped(schema.clone(), frequencies.entries)?;
            let counters =
                self.watch(reference, id, pipeline, "Aggregate", Some("cask any groups"));
            return Ok(Segment::new(Arc::new(Watched::new(source, counters)), schema));
        }
        if original && bound.max_groups.is_none() && bound.having_count.is_none() {
            let top = bound.top_counts.map(|(bound, _)| bound);
            if let Some(top) = top
                && let Some(frequencies) = stored_value_frequencies(
                    self.plan,
                    self.catalog,
                    input,
                    groups,
                    aggregates,
                    top,
                )?
            {
                let source = Frequencies::grouped(schema.clone(), frequencies.entries)?;
                let counters = self.watch(
                    reference,
                    id,
                    pipeline,
                    "Aggregate",
                    Some("cask value frequencies"),
                );
                return Ok(Segment::new(Arc::new(Watched::new(source, counters)), schema));
            }
            if stored
                && let Some(top) = top
                && let Some(frequencies) = stored_pair_frequencies(
                    self.plan,
                    self.catalog,
                    input,
                    groups,
                    aggregates,
                    top,
                )?
            {
                let source = Frequencies::grouped(schema.clone(), frequencies.entries)?;
                let counters =
                    self.watch(reference, id, pipeline, "Aggregate", Some("cask pair frequencies"));
                return Ok(Segment::new(Arc::new(Watched::new(source, counters)), schema));
            }
            if let Some(top) = top
                && let Some(frequencies) =
                    stored_coded_counts(self.plan, self.catalog, input, groups, aggregates, top)?
            {
                let source = Frequencies::grouped(schema.clone(), frequencies.entries)?;
                let counters =
                    self.watch(reference, id, pipeline, "Aggregate", Some("cask coded counts"));
                return Ok(Segment::new(Arc::new(Watched::new(source, counters)), schema));
            }
        }
        let counters = self.watch(reference, id, pipeline, "Aggregate", None);
        let context = PrepareContext {
            plan: self.plan,
            logical: reference,
            inputs: &[&below.schema],
            seams: self.seams,
            session: self.session,
            marking: false,
        };
        let state = agg_op.prepare_bounded(
            &context,
            self.memory,
            bound,
            count_scan_bound(self.plan, self.catalog, input)?,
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
        let recursive = physical.operators()[rec_op.inputs[1]].logical_output();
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
            inputs: &[&below.schema, physical.operators()[rec_op.inputs[1]].output()],
            seams: self.seams,
            session: self.session,
            marking: false,
        };
        let state = rec_op.prepare_iterations(
            &context,
            &self.resources(Some(&counters)),
            recursive,
            Box::new(round),
        )?;
        self.connect_breaker(below, pipeline, state, rec_op.output.clone(), counters)
    }

    fn lower_physical_consistent(
        &mut self,
        reference: NodeRef,
        cons_op: &brew_physical_planner::Consistent,
    ) -> Result<Segment<'a>> {
        let plan = self.plan;
        let memory = self.memory;
        let id = self.shape.operator(reference);
        let pipeline = self.shape.pipeline(reference);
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
        for stage in stages.inputs {
            let own = self.shape.pipeline(stage.logical);
            for (column, feed) in stage.filters {
                if let Some(binding) = relation_column(plan, stage.logical, column) {
                    if reducing
                        && let Some(exact) = listing(plan, self.catalog, stage.logical, binding)
                    {
                        feed.exactly(exact);
                    }
                    feed.about(binding);
                    self.above.push(feed);
                }
            }
            let below = self.prepare_physical(stage.logical, false);
            self.above.clear();
            let mut below = below?.into_segment()?;
            below.after.extend(stage.after.iter().map(|&at| filled[at]));
            self.close(below, own, stage.sink);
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
        run_plan_twice(plan, catalog, physical, concurrent, |physical| {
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
        check: impl Fn(&PhysicalPlan) + Sync,
    ) -> Result<Vec<Vec<Value>>> {
        let execute = || -> Result<Vec<Value>> {
            let cancel = Cancel::new();
            let memory = Memory::unlimited();
            let seams = Settings::new();
            let session = Session::new();
            let report = Report::new();
            let mut building = Building {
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
                done: vec![],
                reads: false,
                drivers: vec![],
                pruning: vec![],
                needles: vec![],
                sideways: None,
                above: vec![],
                armed: vec![],
                cutoff: None,
                top_counts: vec![],
                marking: None,
                held: vec![],
            };
            let segment = match building.prepare_plan(physical, true)? {
                PreparedRoot::Terminal(schema) => {
                    let query = Query::new(building.done, building.drivers, None, schema)?;
                    assert_eq!(query.pipelines(), 1);
                    query.run(&cancel, &brew_pipeline::Pool::default())?;
                    return Ok(Vec::new());
                }
                PreparedRoot::Open(segment) => segment,
            };
            check(physical);
            if physical.root().node.execution_capabilities()? == ExecutionCapabilities::BREAKER {
                assert_eq!(segment.after, [1]);
                assert_eq!(building.shape.waits_for(ROOT), [1]);
            }
            let schema = segment.schema.clone();
            let (sink, reader) = root_in_order(BufferId(0), None);
            building.close(segment, ROOT, Arc::new(sink));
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
                let rows = run_plan_twice(&plan, &resolver, candidate, true, |candidate| {
                    if let Some(top) =
                        candidate.root().node.downcast_ref::<brew_physical_planner::TopN>()
                    {
                        assert_eq!(top.logical_keys(&plan).is_some(), unchanged);
                    }
                })?;
                assert_eq!(rows, vec![expected; 2]);
            }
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
