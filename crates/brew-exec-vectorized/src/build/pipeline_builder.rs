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
    Terminal(Schema),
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
    ) -> Result<PreparedRoot<'a>> {
        // Compiled pruning-only handoffs intentionally skip applying the root predicate, only
        // forwarding its zone-map bounds and needles to the scan underneath.
        if self.pruning_only == Some(reference) {
            let Some(logical::Filter { input, predicate }) =
                self.plan.node(reference).downcast_ref::<logical::Filter>().copied()
            else {
                return Err(Error::internal("a pruned scan whose root is not a filter"));
            };
            self.pruning = brew_logical_planner::optimizer::bounds::of(self.plan, input, predicate);
            self.needles =
                brew_logical_planner::optimizer::bounds::needles(self.plan, input, predicate);
            let below = self.prepare_physical(input, false);
            self.pruning.clear();
            self.needles.clear();
            return below;
        }
        self.prepare_physical(reference, allow_terminal)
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
        let mut terminal = false;
        let mut extra_breakers = Vec::new();
        let mut consumers = vec![0_usize; physical.operators().len()];
        for (at, operator) in physical.operators().iter().enumerate() {
            let node = operator.node.as_ref();
            if node.downcast_ref::<brew_physical_planner::DependentJoin>().is_some() {
                return Err(Error::internal(
                    "a dependent join reached execution before subquery unnesting",
                ));
            }
            if let Some(order) = node.input_order() {
                order.ordered(node.inputs())?;
            } else if let Some(arity) = builtin_physical_arity(node) {
                if node.inputs().len() != arity {
                    return Err(Error::internal(
                        "physical execution role has incompatible input arity",
                    ));
                }
            } else {
                let kind = node.execution_capabilities()?;
                kind.validate_inputs(node.inputs().len(), at == root_idx && allow_terminal)?;
                terminal |= kind == ExecutionCapabilities::SINK;
                if kind == ExecutionCapabilities::BREAKER
                    && node.role() != brew_physical_planner::PhysicalRole::Breaker
                {
                    extra_breakers.push(operator.logical);
                }
            }
            for &input in operator.node.inputs() {
                consumers[input] += 1;
                if consumers[input] > 1 {
                    return Err(Error::not_implemented(
                        "shared physical inputs require a materialization operator",
                    ));
                }
            }
        }
        if !extra_breakers.is_empty() {
            self.shape =
                Shape::under_with_breakers(self.plan, physical.root().logical, &extra_breakers);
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
        self.pushing = None;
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
                let dummy = Dummy::new();
                let schema = dummy.schema().clone();
                let counters =
                    self.builder.watch(self.reference, self.id, self.pipeline, "Dummy", None);
                self.out = Some(Ok(Segment::new(Arc::new(Watched::new(dummy, counters)), schema)));
            }

            fn visit_explain(&mut self, explain_op: &brew_physical_planner::Explain) {
                self.out = Some((|| {
                    if explain_op.codegen {
                        return Err(Error::not_implemented(
                            "EXPLAIN (CODEGEN) requires the compiled engine",
                        ));
                    }
                    let analyze =
                        explain_op.postgres.map_or(explain_op.analyze, |opts| opts.analyze);
                    if !analyze {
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
                            pushing: None,
                            sideways: None,
                            above: Vec::new(),
                            armed: Vec::new(),
                            cutoff: None,
                            top_counts: Vec::new(),
                            marking: None,
                            pruning_only: None,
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

            fn visit_values(&mut self, values_op: &brew_physical_planner::Values) {
                self.out = Some((|| {
                    let values = Values::new(
                        self.builder.plan,
                        values_op.index,
                        values_op.columns,
                        values_op.rows,
                        self.builder.session,
                    )?;
                    let schema = values.schema().clone();
                    let counters =
                        self.builder.watch(self.reference, self.id, self.pipeline, "Values", None);
                    Ok(Segment::new(Arc::new(Watched::new(values, counters)), schema))
                })());
            }

            fn visit_lateral_function(&mut self, lat_op: &brew_physical_planner::LateralFunction) {
                self.out = Some(self.builder.lower_physical_lateral_function(
                    self.physical,
                    self.at,
                    lat_op,
                ));
            }

            fn visit_fetch(&mut self, fetch_op: &brew_physical_planner::Fetch) {
                self.out = Some((|| {
                    let below = self.builder.lower_physical_node(self.physical, fetch_op.input)?;
                    let counters =
                        self.builder.watch(self.reference, self.id, self.pipeline, "Fetch", None);
                    let fetch = Fetch::new(
                        self.builder.plan,
                        &below.schema,
                        fetch_op.index,
                        fetch_op.args,
                        fetch_op.columns,
                        fetch_op.row,
                    )?
                    .in_session(self.builder.session)
                    .watched(counters.clone());
                    let schema = fetch.schema().clone();
                    Ok(below.then(Arc::new(Watched::new(fetch, counters)), schema))
                })());
            }

            fn visit_table_fetch(&mut self, tf_op: &brew_physical_planner::TableFetch) {
                self.out = Some((|| {
                    let below = self.builder.lower_physical_node(self.physical, tf_op.input)?;
                    let plan = self.builder.plan;
                    let counters = self.builder.watch(
                        self.reference,
                        self.id,
                        self.pipeline,
                        "TableFetch",
                        None,
                    );
                    let fetch = TableFetch::new(
                        plan,
                        &below.schema,
                        tf_op.index,
                        self.builder.catalog.resolve_table(
                            plan.string(tf_op.catalog),
                            plan.string(tf_op.schema),
                            plan.string(tf_op.table),
                        )?,
                        tf_op.columns,
                        tf_op.row,
                        tf_op.keep_input,
                    )?
                    .in_session(self.builder.session);
                    let schema = fetch.schema().clone();
                    Ok(below.then(Arc::new(Watched::new(fetch, counters)), schema))
                })());
            }

            fn visit_filter(&mut self, filter_op: &brew_physical_planner::Filter) {
                if filter_op.mode != brew_physical_planner::FilterMode::Stream {
                    self.out = Some(self.builder.lower_executable_operator(self.physical, self.at));
                    return;
                }
                self.out = Some((|| {
                    let operator = &self.physical.operators()[self.at];
                    let plan = self.builder.plan;
                    let input_idx = filter_op.input;
                    let input_logical = self.physical.operators()[input_idx].logical;
                    let logical_predicate = plan
                        .node(self.reference)
                        .downcast_ref::<logical::Filter>()
                        .map(|f| f.predicate);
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
                        operator.node.name(),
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

            fn visit_grouping_sets(&mut self, operator: &brew_physical_planner::GroupingSets) {
                self.out = Some(self.builder.lower_physical_grouping_sets(
                    self.physical,
                    self.at,
                    operator,
                ));
            }

            fn visit_limit(&mut self, limit_op: &brew_physical_planner::Limit) {
                self.out = Some((|| {
                    let plan = self.builder.plan;
                    let max_groups = limit_op
                        .count
                        .rows()
                        .zip(limit_op.offset.rows())
                        .and_then(|(count, offset)| count.checked_add(offset))
                        .and_then(|count| usize::try_from(count).ok());
                    let below = if let Some(max_groups) = max_groups
                        && self.physical.operators()[limit_op.input]
                            .node
                            .downcast_ref::<brew_physical_planner::Aggregate>()
                            .is_some()
                    {
                        self.builder.lower_physical_aggregate(
                            self.physical,
                            limit_op.input,
                            AggregateBound {
                                max_groups: Some(max_groups),
                                top_counts: None,
                                having_count: None,
                                having_total: None,
                            },
                        )?
                    } else {
                        self.builder.lower_physical_node(self.physical, limit_op.input)?
                    };
                    let schema = below.schema.clone();
                    let limit = Limit::new(
                        edge(plan, limit_op.count, &schema)?,
                        edge(plan, limit_op.offset, &schema)?,
                    )
                    .in_session(self.builder.session);
                    let counters =
                        self.builder.watch(self.reference, self.id, self.pipeline, "Limit", None);
                    Ok(below.then(Arc::new(Watched::new(limit, counters)), schema))
                })());
            }

            fn visit_limit_ties(&mut self, ties_op: &brew_physical_planner::LimitTies) {
                self.out = Some((|| {
                    let plan = self.builder.plan;
                    let below = self.builder.lower_physical_node(self.physical, ties_op.input)?;
                    let schema = below.schema.clone();
                    let exprs: Vec<ExprRef> =
                        plan.sort_key_list(ties_op.keys).iter().map(|key| key.expr).collect();
                    let limit = Limit::new(
                        edge(plan, ties_op.count, &schema)?,
                        edge(plan, ties_op.offset, &schema)?,
                    )
                    .with_ties(Prepared::new(plan, &exprs, &schema)?)
                    .in_session(self.builder.session);
                    let counters =
                        self.builder.watch(self.reference, self.id, self.pipeline, "Limit", None);
                    Ok(below.then(Arc::new(Watched::new(limit, counters)), schema))
                })());
            }

            fn visit_limit_percent(&mut self, pct_op: &brew_physical_planner::LimitPercent) {
                self.out = Some((|| {
                    let plan = self.builder.plan;
                    let below = self.builder.lower_physical_node(self.physical, pct_op.input)?;
                    let schema = below.schema.clone();
                    let (limit, out) = LimitPercent::new(
                        portion(plan, pct_op.percent, &schema)?,
                        edge(plan, pct_op.offset, &schema)?,
                        self.builder.memory,
                        self.builder.session,
                    );
                    let counters = self.builder.watch(
                        self.reference,
                        self.id,
                        self.pipeline,
                        "LimitPercent",
                        None,
                    );
                    let reading = Arc::clone(&counters);
                    self.builder.close(
                        below,
                        self.pipeline,
                        Arc::new(Watched::new(limit, counters)),
                    );
                    Ok(Segment::reading(
                        Arc::new(Watched::new(out, reading)),
                        schema,
                        self.pipeline,
                    ))
                })());
            }

            fn visit_sort(&mut self, sort_op: &brew_physical_planner::Sort) {
                self.out = Some((|| {
                    let below = self.builder.lower_physical_node(self.physical, sort_op.input)?;
                    let schema = below.schema.clone();
                    let (sort, out) =
                        Sort::new(self.builder.plan, &schema, sort_op.keys, self.builder.memory)?;
                    let sort = sort.in_session(self.builder.session);
                    let counters =
                        self.builder.watch(self.reference, self.id, self.pipeline, "Sort", None);
                    let reading = Arc::clone(&counters);
                    self.builder.close(
                        below,
                        self.pipeline,
                        Arc::new(Watched::new(sort, counters)),
                    );
                    Ok(Segment::reading(
                        Arc::new(Watched::new(out, reading)),
                        schema,
                        self.pipeline,
                    ))
                })());
            }

            fn visit_top_n(&mut self, top_op: &brew_physical_planner::TopN) {
                self.out = Some((|| {
                    let plan = self.builder.plan;
                    let input_logical = self.physical.operators()[top_op.input].logical;
                    if let Some((aggregate, call)) =
                        count_top_aggregate(plan, input_logical, top_op.keys)
                    {
                        let bound = top_op.count.saturating_add(top_op.offset);
                        if let Ok(bound) = usize::try_from(bound) {
                            self.builder.top_counts.push((aggregate, bound, call));
                        }
                    }
                    let cutoff = Cutoff::new();
                    self.builder.cutoff = Some(Arc::clone(&cutoff));
                    let below = self.builder.lower_physical_node(self.physical, top_op.input)?;
                    self.builder.cutoff = None;
                    let _ = cutoff::arm(&cutoff, plan, input_logical, top_op.keys);
                    let schema = below.schema.clone();
                    let (top, out) = TopN::new(
                        plan,
                        &schema,
                        top_op.keys,
                        top_op.count,
                        top_op.offset,
                        self.builder.memory,
                    )?;
                    let top = top.telling(cutoff).in_session(self.builder.session);
                    let counters =
                        self.builder.watch(self.reference, self.id, self.pipeline, "TopN", None);
                    let reading = Arc::clone(&counters);
                    self.builder.close(below, self.pipeline, Arc::new(Watched::new(top, counters)));
                    Ok(Segment::reading(
                        Arc::new(Watched::new(out, reading)),
                        schema,
                        self.pipeline,
                    ))
                })());
            }

            fn visit_distinct(&mut self, distinct_op: &brew_physical_planner::Distinct) {
                self.out = Some((|| {
                    let below =
                        self.builder.lower_physical_node(self.physical, distinct_op.input)?;
                    let schema = below.schema.clone();
                    let (distinct, out) = Distinct::new(
                        self.builder.plan,
                        &schema,
                        distinct_op.on,
                        self.builder.memory,
                    )?;
                    let distinct = distinct.in_session(self.builder.session);
                    let counters = self.builder.watch(
                        self.reference,
                        self.id,
                        self.pipeline,
                        "Distinct",
                        None,
                    );
                    let reading = Arc::clone(&counters);
                    self.builder.close(
                        below,
                        self.pipeline,
                        Arc::new(Watched::new(distinct, counters)),
                    );
                    Ok(Segment::reading(
                        Arc::new(Watched::new(out, reading)),
                        schema,
                        self.pipeline,
                    ))
                })());
            }

            fn visit_link_join(&mut self, link_op: &brew_physical_planner::LinkJoin) {
                self.out =
                    Some(self.builder.lower_physical_link_join(self.physical, self.at, link_op));
            }

            fn visit_join(&mut self, _: &brew_physical_planner::Join) {
                self.out = Some(self.builder.lower_physical_join(self.physical, self.at));
            }

            fn visit_cross_product(&mut self, cross_op: &brew_physical_planner::CrossProduct) {
                self.out = Some((|| {
                    let keep_id = self.builder.gathered(self.reference);
                    let right_logical = self.physical.operators()[cross_op.inputs[1]].logical;
                    let aside = self.builder.shape.pipeline(right_logical);
                    let right =
                        self.builder.lower_physical_node(self.physical, cross_op.inputs[1])?;
                    let right_schema = right.schema.clone();
                    let (keep, kept) = Keep::new(self.builder.memory);
                    let held = self.builder.watch(self.reference, keep_id, aside, "Keep", None);
                    self.builder.close(right, aside, Arc::new(Watched::new(keep, held)));
                    let mut left =
                        self.builder.lower_physical_node(self.physical, cross_op.inputs[0])?;
                    let cross = CrossProduct::new(&left.schema, &right_schema, kept);
                    let schema = cross.schema().clone();
                    let counters = self.builder.watch(
                        self.reference,
                        self.id,
                        self.pipeline,
                        "CrossProduct",
                        None,
                    );
                    left.after.push(aside);
                    Ok(left.then(Arc::new(Watched::new(cross, counters)), schema))
                })());
            }

            fn visit_set_op(&mut self, setop_op: &brew_physical_planner::SetOp) {
                self.out = Some((|| {
                    let gather_id = self.builder.gathered(self.reference);
                    let right_logical = self.physical.operators()[setop_op.inputs[1]].logical;
                    let counting = self.builder.shape.pipeline(right_logical);
                    let right =
                        self.builder.lower_physical_node(self.physical, setop_op.inputs[1])?;
                    let (gather, gathered) = Gather::new(self.builder.memory);
                    let kept =
                        self.builder.watch(self.reference, gather_id, counting, "Gather", None);
                    self.builder.close(right, counting, Arc::new(Watched::new(gather, kept)));
                    let mut left =
                        self.builder.lower_physical_node(self.physical, setop_op.inputs[0])?;
                    let (setop, out) = SetOp::new(
                        &left.schema,
                        gathered,
                        setop_op.kind,
                        setop_op.all,
                        setop_op.index,
                        self.builder.memory,
                    );
                    let schema = setop.schema().clone();
                    let counters =
                        self.builder.watch(self.reference, self.id, self.pipeline, "SetOp", None);
                    let reading = Arc::clone(&counters);
                    left.after.push(counting);
                    self.builder.close(
                        left,
                        self.pipeline,
                        Arc::new(Watched::new(setop, counters)),
                    );
                    Ok(Segment::reading(
                        Arc::new(Watched::new(out, reading)),
                        schema,
                        self.pipeline,
                    ))
                })());
            }

            fn visit_dependent_join(&mut self, _: &brew_physical_planner::DependentJoin) {
                self.out = Some(Err(Error::internal(
                    "a dependent join reached execution before subquery unnesting",
                )));
            }

            fn visit_window(&mut self, win_op: &brew_physical_planner::Window) {
                self.out = Some((|| {
                    let below = self.builder.lower_physical_node(self.physical, win_op.input)?;
                    let written = Written {
                        index: win_op.index,
                        partition: win_op.partition,
                        order: win_op.order,
                        frame: win_op.frame,
                        expressions: win_op.windows,
                    };
                    let (window, out) = Window::new(
                        self.builder.plan,
                        &below.schema,
                        &written,
                        self.builder.memory,
                        self.builder.session.semantics().frame_offsets(),
                    )?;
                    let window = window.in_session(self.builder.session);
                    let schema = window.schema().clone();
                    let counters =
                        self.builder.watch(self.reference, self.id, self.pipeline, "Window", None);
                    let reading = Arc::clone(&counters);
                    self.builder.close(
                        below,
                        self.pipeline,
                        Arc::new(Watched::new(window, counters)),
                    );
                    Ok(Segment::reading(
                        Arc::new(Watched::new(out, reading)),
                        schema,
                        self.pipeline,
                    ))
                })());
            }

            fn visit_materialized_cte(&mut self, mat_op: &brew_physical_planner::MaterializedCte) {
                self.out = Some((|| {
                    let held = self.builder.lower_physical_node(self.physical, mat_op.inputs[0])?;
                    let (keep, chunks) = Keep::new(self.builder.memory);
                    let counters = self.builder.watch(
                        self.reference,
                        self.id,
                        self.pipeline,
                        "MaterializedCTE",
                        None,
                    );
                    self.builder.close(held, self.pipeline, Arc::new(Watched::new(keep, counters)));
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
                    let Some(source) =
                        self.builder.held.iter().rev().find(|held| held.cte == cte_op.cte)
                    else {
                        return Err(Error::internal(
                            "a read of a materialisation that is not being filled",
                        ));
                    };
                    let filling = source.filling;
                    let source = source.chunks.reader();
                    let schema = Schema::numbered(
                        self.builder.plan.field_list(cte_op.columns).to_vec(),
                        cte_op.index,
                    );
                    let counters =
                        self.builder.watch(self.reference, self.id, self.pipeline, "CteScan", None);
                    let mut segment = Segment::reading(
                        Arc::new(Watched::new(source, counters)),
                        schema,
                        self.pipeline,
                    );
                    segment.after = filling.into_iter().collect();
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
            (
                ExecutionCapabilities::BREAKER,
                OperatorStates { source: Some(source), sink: Some(sink), .. },
                Some(below),
            ) => {
                let counters =
                    counters.ok_or_else(|| Error::internal("missing operator counters"))?;
                self.close(below, pipeline, brew_pipeline::watch_sink(sink, Arc::clone(&counters)));
                Ok(Segment::reading(
                    brew_pipeline::watch_source(source, counters),
                    operator.output().clone(),
                    pipeline,
                ))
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
        let below = match operator.node.inputs() {
            [] => None,
            [child] => Some(self.lower_physical_node(physical, *child)?),
            _ => {
                return Err(Error::internal(
                    "physical execution role has incompatible input arity",
                ));
            }
        };
        let fused = operator.node.fused_predicate().or_else(|| {
            (kind == ExecutionCapabilities::SOURCE)
                .then(|| self.pushing.as_ref().map(|p| p.node))
                .flatten()
        });
        let counters = (kind != ExecutionCapabilities::PASS_THROUGH).then(|| {
            self.watch_doing(
                reference,
                fused,
                id,
                pipeline,
                operator.node.name(),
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
                    tables: self.catalog,
                    memory: self.memory,
                    cancel: self.cancel,
                    counters: counters.as_ref(),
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

    fn lower_physical_lateral_function(
        &mut self,
        physical: &PhysicalPlan,
        at: usize,
        lat_op: &brew_physical_planner::LateralFunction,
    ) -> Result<Segment<'a>> {
        let reference = physical.operators()[at].logical;
        let id = self.shape.operator(reference);
        let pipeline = self.shape.pipeline(reference);
        let plan = self.plan;
        let below = self.lower_physical_node(physical, lat_op.input)?;
        let name = plan.string(lat_op.function);
        let execution = lat_op.execution;
        if execution == TableExecution::ExpandList {
            let unnest = LateralUnnest::new(
                plan,
                &below.schema,
                lat_op.index,
                lat_op.args,
                lat_op.columns,
                lat_op.ordinality,
                self.cancel,
            )?
            .in_session(self.session);
            let schema = unnest.schema().clone();
            let counters = self.watch(reference, id, pipeline, "Unnest", None);
            return Ok(below.then(Arc::new(Watched::new(unnest, counters)), schema));
        }
        if let TableExecution::JsonWalk { recursive } = execution {
            let walk = LateralJson::new(
                plan,
                &below.schema,
                lat_op.index,
                (name, recursive),
                lat_op.args,
                lat_op.columns,
                lat_op.ordinality,
                self.cancel,
            )?
            .in_session(self.session);
            let schema = walk.schema().clone();
            let counters = self.watch(reference, id, pipeline, "JsonWalk", Some(name));
            return Ok(below.then(Arc::new(Watched::new(walk, counters)), schema));
        }
        let TableExecution::Series(spec) = execution else {
            return Err(Error::internal("unexpected execution for lateral function"));
        };
        let lateral = LateralSeries::new(
            plan,
            &below.schema,
            lat_op.index,
            spec,
            lat_op.args,
            lat_op.columns,
            lat_op.ordinality,
            self.cancel,
        )?
        .in_session(self.session);
        let schema = lateral.schema().clone();
        let counters = self.watch(reference, id, pipeline, "Series", Some(name));
        Ok(below.then(Arc::new(Watched::new(lateral, counters)), schema))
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
        let child_logical = physical.operators()[link_op.inputs[0]].logical;
        let parent_logical = physical.operators()[link_op.inputs[1]].logical;
        let found = self.linked(
            reference,
            child_logical,
            parent_logical,
            link_op.conditions,
            link_op.keyed,
        )?;
        let below = self.lower_physical_node(physical, link_op.inputs[0])?;
        let child_types = below.schema.types();
        let parent_types = found.parent_schema.types();
        let keys: Vec<(usize, usize)> = found
            .keys
            .iter()
            .filter_map(|&(child_key, parent_key)| {
                let at = below.schema.position_of(child_key)?;
                let taken = found.parent_schema.position_of(parent_key)?;
                (child_types.get(at)? == parent_types.get(taken)?).then_some((taken, at))
            })
            .collect();
        let operator = LinkJoin::new(
            plan,
            link_op.kind,
            found.by,
            found.parent,
            found.projected,
            link_op.rid,
            &below.schema,
            &found.parent_schema,
            self.seams,
            self.memory,
            self.cancel.clone(),
        )?
        .taking_keys(&keys)
        .testing(found.tested)
        .in_session(self.session);
        let schema = operator.schema().clone();
        let counters = self.watch(reference, id, pipeline, "LinkJoin", None);
        Ok(below.then(Arc::new(Watched::new(operator, counters)), schema))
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
        let left_logical = physical.operators()[left_idx].logical;
        let right_logical = physical.operators()[right_idx].logical;
        let kind = join_op.kind;
        let conditions = join_op.conditions;
        let build = join_op.build;

        if self.session.rules().enabled(Rule::GraphReduction)
            && let Some(found) = walk(plan, self.catalog, kind, right_logical, conditions)
        {
            if let Some(inner_join) =
                physical.operators()[left_idx].node.downcast_ref::<brew_physical_planner::Join>()
            {
                let inner_right = physical.operators()[inner_join.inputs[1]].logical;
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

        let marker = mark_binding(plan, right_logical, kind);
        let swapped = build == BuildSide::Left;
        let (held_idx, driving_idx) =
            if swapped { (left_idx, right_idx) } else { (right_idx, left_idx) };
        let (held_logical, driving_logical) =
            if swapped { (left_logical, right_logical) } else { (right_logical, left_logical) };
        let marking = swapped && matches!(kind, JoinKind::Semi | JoinKind::Anti);
        let kind = if swapped && !marking {
            kind.mirrored().ok_or_else(|| {
                Error::internal(format!(
                    "a {} join was given a build side it has no mirror for",
                    kind.keyword()
                ))
            })?
        } else {
            kind
        };
        let gather_id = self.gathered(reference);
        let gathering = self.shape.pipeline(held_logical);
        let parent = held_logical;
        let above = std::mem::take(&mut self.above);
        let held = self.lower_physical_node(physical, held_idx)?;
        self.above = above;
        let held_schema = held.schema.clone();
        let sideways = Sideways::new();
        let ordered = kind == JoinKind::Positional;
        let (gather, gathered) = Keep::watching(memory, Some(Arc::clone(&sideways)), ordered);
        let watched = self.watch(reference, gather_id, gathering, "Gather", None);
        self.close(held, gathering, Arc::new(Watched::new(gather, watched)));
        self.sideways = Some(Arc::clone(&sideways));
        let from = self.armed.len();
        let mut left = self.lower_physical_node(physical, driving_idx)?;
        self.sideways = None;
        self.above.clear();
        let below: Vec<Arc<Sideways<'a>>> = self.armed[from..].to_vec();
        self.armed.push(Arc::clone(&sideways));
        let side = Gathered { schema: &held_schema, chunks: gathered, marker, swapped };
        let zone = self.session.session_time_zone();
        let (catalog, reducing) =
            (self.catalog, self.session.rules().enabled(Rule::GraphReduction));
        let arm = |keyed: Vec<(ExprRef, ColumnBinding)>| {
            let Some((key, binding)) = keyed.into_iter().find_map(|(key, binding)| {
                sideways::beneath(plan, driving_logical, binding).map(|binding| (key, binding))
            }) else {
                return;
            };
            if reducing
                && let Some(exact) =
                    exact(plan, catalog, Some((parent, key)), driving_logical, binding)
            {
                sideways.exactly(exact);
            }
            sideways.keying(Keyed::new(plan, key, held_schema.clone(), zone));
            sideways.about(binding);
        };
        if marking {
            let made =
                Marking::new(plan, &left.schema, &side, kind, conditions, self.cancel, memory);
            let Some((mark, out)) = made else {
                return Err(Error::internal(format!(
                    "a {} join was given a build side no lookup can answer it from",
                    kind.keyword()
                )));
            };
            let mark = mark.in_session(self.session).with_sideways(Arc::clone(&sideways));
            let mark = match brew_logical_planner::optimizer::eliminate::read_above(
                plan, reference, parent,
            ) {
                Some(read) => {
                    let flags = held_schema.bindings().iter().map(|at| read.contains(at)).collect();
                    mark.read_above(flags)
                }
                None => mark,
            };
            arm(mark.sideways());
            let schema = mark.schema().clone();
            let counters = self.watch(reference, id, pipeline, "Mark", None);
            let reading = Arc::clone(&counters);
            let mark = mark.watched(Arc::clone(&counters));
            left.after.push(gathering);
            self.close(left, pipeline, Arc::new(Watched::new(mark, counters)));
            let reader = Arc::new(Watched::new(out, reading));
            return Ok(Segment::reading(reader, schema, pipeline));
        }
        if let Some(pad) =
            Padding::new(plan, &left.schema, &side, kind, conditions, self.cancel, memory)
        {
            let pad = pad.in_session(self.session);
            arm(pad.sideways());
            let schema = pad.schema().clone();
            let counters = self.watch(reference, id, pipeline, "Pad", None);
            let pad = pad.watched(Arc::clone(&counters));
            left.after.push(gathering);
            return Ok(left.then(Arc::new(Watched::new(pad, counters)), schema));
        }
        if kind == JoinKind::Single && conditions.is_empty() && !swapped {
            let broadcast = Broadcast::new(&left.schema, side.schema, side.chunks.clone());
            let schema = broadcast.schema().clone();
            let counters = self.watch(reference, id, pipeline, "Broadcast", None);
            left.after.push(gathering);
            return Ok(left.then(Arc::new(Watched::new(broadcast, counters)), schema));
        }
        if let Some(probe) =
            Probe::new(plan, &left.schema, &side, kind, conditions, self.cancel, memory)
        {
            let probe = probe.in_session(self.session).with_sideways(Arc::clone(&sideways));
            arm(probe.sideways());
            let narrowing = probe
                .driving_columns()
                .into_iter()
                .filter_map(|(at, binding)| {
                    let binding = sideways::beneath(plan, driving_logical, binding)?;
                    let found = below.iter().find(|below| below.binding() == Some(binding))?;
                    found.wanted();
                    Some((at, Arc::clone(found)))
                })
                .collect();
            let probe = probe.narrowed_by(narrowing);
            let read =
                brew_logical_planner::optimizer::eliminate::read_above(plan, reference, parent);
            let probe = match read {
                Some(read) => {
                    let flags = held_schema.bindings().iter().map(|at| read.contains(at)).collect();
                    let probe = probe.read_above(flags);
                    if read.is_empty() { probe.settled_by(Arc::clone(&sideways)) } else { probe }
                }
                None => probe,
            };
            let schema = probe.schema().clone();
            let counters = self.watch(reference, id, pipeline, "Probe", None);
            let probe = probe.watched(Arc::clone(&counters));
            left.after.push(gathering);
            return Ok(left.then(Arc::new(Watched::new(probe, counters)), schema));
        }
        let (join, out) =
            Join::new(plan, &left.schema, side, kind, conditions, self.cancel, memory);
        let join = join.in_session(self.session);
        let schema = join.schema().clone();
        let counters = self.watch(reference, id, pipeline, "Join", None);
        let reading = Arc::clone(&counters);
        let join = join.watched(Arc::clone(&counters));
        left.after.push(gathering);
        self.close(left, pipeline, Arc::new(Watched::new(join, counters)));
        Ok(Segment::reading(Arc::new(Watched::new(out, reading)), schema, pipeline))
    }

    fn lower_physical_grouping_sets(
        &mut self,
        physical: &PhysicalPlan,
        at: usize,
        operator: &brew_physical_planner::GroupingSets,
    ) -> Result<Segment<'a>> {
        self.sideways = None;
        self.above.clear();
        self.cutoff = None;
        let below = self.lower_physical_node(physical, operator.input)?;
        let (aggregate, out) = crate::aggregate::grouping_sets::GroupingSets::new(
            self.plan,
            &below.schema,
            operator,
            self.memory,
            self.session,
            self.cancel,
        )?;
        let reference = physical.operators()[at].logical;
        let id = self.shape.operator(reference);
        let pipeline = self.shape.pipeline(reference);
        let counters = self.watch(reference, id, pipeline, "GroupingSets", None);
        let reading = Arc::clone(&counters);
        self.close(below, pipeline, Arc::new(Watched::new(aggregate, counters)));
        Ok(Segment::reading(
            brew_pipeline::watch_source(out, reading),
            operator.output.clone(),
            pipeline,
        ))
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
        let input = physical.operators()[agg_op.input].logical;
        let index = agg_op.index;
        let groups = agg_op.groups;
        let aggregates = agg_op.aggregates;
        let stored = self.session.rules().enabled(Rule::StoredAnswers);
        if bound.max_groups.is_none()
            && bound.having_count.is_none()
            && let Some((reader, order, covered, group_type)) =
                covering_grouped_distinct(self.plan, self.catalog, input, groups, aggregates)?
        {
            let schema = Schema::numbered(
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
        if bound.max_groups.is_none()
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
        let (aggregate, out) =
            Aggregate::new(self.plan, &below.schema, index, groups, aggregates, self.memory)?;
        let aggregate = aggregate.in_session(self.session);
        let aggregate = match bound.max_groups {
            Some(limit) => aggregate.limit_groups(limit),
            None => aggregate,
        };
        let aggregate = match self.plan.presized(index).filter(|_| !self.plan.clustered(index)) {
            Some(groups) => aggregate.presize(match bound.max_groups {
                Some(limit) => groups.min(u64::try_from(limit).unwrap_or(u64::MAX)),
                None => groups,
            }),
            None => aggregate,
        };
        let aggregate = match count_scan_bound(self.plan, self.catalog, input)? {
            Some(rows) => aggregate.counted_input(rows),
            None => aggregate,
        };
        let aggregate = if self.session.rules().enabled(Rule::MemoryReservation) {
            aggregate.reserved()
        } else {
            aggregate
        };
        let aggregate = match self.plan.dense(index) {
            Some((low, values)) => aggregate.over_range(low, values),
            None => aggregate,
        };
        let aggregate = match self.plan.key_ends(index) {
            Some((low, values)) => aggregate.within(low, values),
            None => aggregate,
        };
        let aggregate = if self.plan.grouped(index) {
            aggregate.grouped()
        } else if self.plan.clustered(index) {
            aggregate.clustered()
        } else {
            aggregate
        };
        let aggregate = match bound.top_counts {
            Some((bound, call)) => aggregate.top_counts(bound, call),
            None => aggregate,
        };
        let aggregate = match bound.having_count {
            Some((call, minimum)) => aggregate.having_count(call, minimum),
            None => aggregate,
        };
        let aggregate = match bound.having_total {
            Some((call, minimum)) => aggregate.having_total(call, minimum),
            None => aggregate,
        };
        let schema = aggregate.schema().clone();
        let id = self.shape.operator(reference);
        let pipeline = self.shape.pipeline(reference);
        if stored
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
        if let Some(wanted) = bound.max_groups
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
        if bound.max_groups.is_none() && bound.having_count.is_none() {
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
        let reading = Arc::clone(&counters);
        self.close(below, pipeline, Arc::new(Watched::new(aggregate, counters)));
        Ok(Segment::reading(Arc::new(Watched::new(out, reading)), schema, pipeline))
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
        let recursive = physical.operators()[rec_op.inputs[1]].logical;
        let mut below = self.lower_physical_node(physical, rec_op.inputs[0])?;
        below.after.extend(self.held.iter().filter_map(|held| held.filling));
        let schema = Schema::numbered(plan.field_list(rec_op.columns).to_vec(), rec_op.index);
        let recurring = reads_cte(plan, recursive, rec_op.recurring).then_some(rec_op.recurring);
        let round = Round {
            plan,
            catalog: self.catalog.share(),
            recursive,
            cte: rec_op.cte,
            recurring,
            once: recurring.is_none() && !reads_cte(plan, recursive, rec_op.cte),
            cancel: self.cancel.clone(),
            memory: self.memory.clone(),
            seams: self.seams.clone(),
            session: self.session.clone(),
            outer: self.held.iter().map(|held| (held.cte, held.chunks.clone())).collect(),
        };
        let key = plan.position_list(rec_op.key).iter().map(|&at| at as usize).collect();
        let folds: Vec<Fold> = plan
            .field_list(rec_op.aggregates)
            .iter()
            .zip(plan.position_list(rec_op.folds).chunks(2))
            .map(|(call, into)| Fold {
                into: into[0] as usize,
                name: call.name.clone(),
                returns: call.ty.clone(),
                args: into[1] as usize,
            })
            .collect();
        let mut working = schema.types();
        if rec_op.all {
            let width = working.len();
            working.clone_from_slice(&below.schema.types()[..width]);
        }
        let wanted = rec_op.wanted.map(|wanted| usize::try_from(wanted).unwrap_or(usize::MAX));
        let (fixpoint, out) =
            Fixpoint::new(round, schema.clone(), rec_op.all, key, folds, working, wanted);
        let counters = self.watch(reference, id, pipeline, "RecursiveCTE", None);
        let reading = Arc::clone(&counters);
        self.close(below, pipeline, Arc::new(Watched::new(fixpoint, counters)));
        Ok(Segment::reading(Arc::new(Watched::new(out, reading)), schema, pipeline))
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
        let fields = plan.field_list(cons_op.columns).to_vec();
        let types = fields.iter().map(|field| field.ty.clone()).collect();
        let shared = Arc::new(Reduction::new(tree, types, memory)?);
        let feeds: Vec<Vec<(usize, u32, Arc<Sideways<'a>>)>> = (0..tree.leaves.len())
            .map(|at| {
                shared
                    .readers(at)
                    .map(|(reader, column)| (reader, column, Sideways::new()))
                    .collect()
            })
            .collect();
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
        let mut filled: Vec<PipelineRef> = Vec::with_capacity(tree.leaves.len());
        for (at, leaf) in tree.leaves.iter().enumerate() {
            let own = self.shape.pipeline(leaf.input);
            let position = u32::try_from(at)
                .map_err(|_| Error::internal("a join tree of more than u32::MAX relations"))?;
            for &(_, column, ref feed) in
                feeds.iter().flatten().filter(|(reader, ..)| *reader == at)
            {
                if let Some(binding) = relation_column(plan, leaf.input, column) {
                    if reducing
                        && let Some(exact) = listing(plan, self.catalog, leaf.input, binding)
                    {
                        feed.exactly(exact);
                    }
                    feed.about(binding);
                    self.above.push(Arc::clone(feed));
                }
            }
            let below = self.prepare_physical(leaf.input, false);
            self.above.clear();
            let mut below = below?.into_segment()?;
            below.after.extend(
                tree.children(position)
                    .filter(|&(child, _)| child < position)
                    .map(|(child, _)| filled[child as usize]),
            );
            if let Some(edge) = leaf.parent.filter(|_| tree.trailing(position)) {
                below.after.push(filled[edge.leaf as usize]);
            }
            for (source, edges) in feeds.iter().enumerate().take(at) {
                if edges.iter().any(|(reader, ..)| *reader == at)
                    && !below.after.contains(&filled[source])
                {
                    below.after.push(filled[source]);
                }
            }
            let edges = feeds[at].iter().map(|(_, _, feed)| Arc::clone(feed)).collect();
            let collect = Collect::new(Arc::clone(&shared), at, edges, fetches.clone());
            self.close(below, own, Arc::new(collect));
            filled.push(own);
        }
        let counters = self.watch(reference, id, pipeline, "Consistent", None);
        let answer = Answer::new(shared, Schema::numbered(fields, cons_op.index), fetches)
            .watched(Arc::clone(&counters));
        let schema = answer.schema().clone();
        Ok(Segment {
            source: Arc::new(Watched::new(answer, counters)),
            streams: Vec::new(),
            schema,
            after: filled,
            reads: false,
        })
    }
}

fn builtin_physical_arity(node: &dyn PhysicalOperator) -> Option<usize> {
    struct ArityVisitor(Option<usize>);
    impl PhysicalOperatorVisitor for ArityVisitor {
        fn visit_dummy(&mut self, _: &brew_physical_planner::Dummy) {
            self.0 = Some(0);
        }
        fn visit_explain(&mut self, _: &brew_physical_planner::Explain) {
            self.0 = Some(1);
        }
        fn visit_values(&mut self, _: &brew_physical_planner::Values) {
            self.0 = Some(0);
        }
        fn visit_cte_scan(&mut self, _: &brew_physical_planner::CteScan) {
            self.0 = Some(0);
        }
        fn visit_consistent(&mut self, _: &brew_physical_planner::Consistent) {
            self.0 = Some(0);
        }
        fn visit_limit(&mut self, _: &brew_physical_planner::Limit) {
            self.0 = Some(1);
        }
        fn visit_limit_percent(&mut self, _: &brew_physical_planner::LimitPercent) {
            self.0 = Some(1);
        }
        fn visit_limit_ties(&mut self, _: &brew_physical_planner::LimitTies) {
            self.0 = Some(1);
        }
        fn visit_sort(&mut self, _: &brew_physical_planner::Sort) {
            self.0 = Some(1);
        }
        fn visit_top_n(&mut self, _: &brew_physical_planner::TopN) {
            self.0 = Some(1);
        }
        fn visit_distinct(&mut self, _: &brew_physical_planner::Distinct) {
            self.0 = Some(1);
        }
        fn visit_aggregate(&mut self, _: &brew_physical_planner::Aggregate) {
            self.0 = Some(1);
        }
        fn visit_grouping_sets(&mut self, _: &brew_physical_planner::GroupingSets) {
            self.0 = Some(1);
        }
        fn visit_window(&mut self, _: &brew_physical_planner::Window) {
            self.0 = Some(1);
        }
        fn visit_lateral_function(&mut self, _: &brew_physical_planner::LateralFunction) {
            self.0 = Some(1);
        }
        fn visit_fetch(&mut self, _: &brew_physical_planner::Fetch) {
            self.0 = Some(1);
        }
        fn visit_table_fetch(&mut self, _: &brew_physical_planner::TableFetch) {
            self.0 = Some(1);
        }
        fn visit_join(&mut self, _: &brew_physical_planner::Join) {
            self.0 = Some(2);
        }
        fn visit_cross_product(&mut self, _: &brew_physical_planner::CrossProduct) {
            self.0 = Some(2);
        }
        fn visit_link_join(&mut self, _: &brew_physical_planner::LinkJoin) {
            self.0 = Some(2);
        }
        fn visit_dependent_join(&mut self, _: &brew_physical_planner::DependentJoin) {
            self.0 = Some(2);
        }
        fn visit_set_op(&mut self, _: &brew_physical_planner::SetOp) {
            self.0 = Some(2);
        }
        fn visit_materialized_cte(&mut self, _: &brew_physical_planner::MaterializedCte) {
            self.0 = Some(2);
        }
        fn visit_recursive_cte(&mut self, _: &brew_physical_planner::RecursiveCte) {
            self.0 = Some(2);
        }
        fn visit_table_scan(&mut self, _: &brew_physical_planner::TableScan) {}
        fn visit_filter(&mut self, _: &brew_physical_planner::Filter) {}
        fn visit_project(&mut self, _: &brew_physical_planner::Project) {}
        fn visit_extension(&mut self, _: &dyn PhysicalOperator) {}
    }
    let mut visitor = ArityVisitor(None);
    node.accept(&mut visitor);
    visitor.0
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
        output: Schema,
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
            _context: &PrepareContext<'_>,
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
        fn schema(&self) -> &Schema {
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
        let execute = || -> Result<Vec<Value>> {
            let cancel = Cancel::new();
            let memory = Memory::unlimited();
            let seams = Settings::new();
            let session = Session::new();
            let report = Report::new();
            let mut building = Building {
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
                pushing: None,
                sideways: None,
                above: vec![],
                armed: vec![],
                cutoff: None,
                top_counts: vec![],
                marking: None,
                pruning_only: None,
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
            // Each binding holds the exact same Arc as the reusable plan. A config-to-operator
            // conversion (even one returning identical rows) would leave these counts at one.
            for operator in physical.operators() {
                assert!(
                    Arc::strong_count(&operator.node) >= 2,
                    "pipeline must retain the same physical operator"
                );
            }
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
