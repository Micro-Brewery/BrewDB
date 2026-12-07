//! Builds pipelines from executable physical operators; legacy families remain in build.rs.

use super::*;
use brew_catalog::Table;
use brew_common::Field;
use brew_physical_planner::{ExecutionCapabilities, OperatorStates, PrepareContext};
use brew_physical_planner::{PhysicalPlan, SourceBinding, SourceId, TableReference};
use brew_physical_planner::{PlanAttempt, SourceResolver};

struct CatalogSources<'a> {
    catalog: &'a Catalog,
    tables: Vec<&'a Table>,
}
impl SourceResolver for CatalogSources<'_> {
    fn resolve(&mut self, name: &TableReference, fields: &[Field]) -> Result<SourceBinding> {
        let table =
            self.catalog.table(&QualifiedName::new(&name.catalog, &name.schema, &name.table))?;
        let columns = crate::scan::source::scan_columns(table, fields)?;
        let source = SourceId(self.tables.len());
        self.tables.push(table);
        Ok(SourceBinding { source, columns })
    }
}

impl<'a> Building<'a, '_> {
    pub(super) fn try_prepare_physical(
        &mut self,
        reference: NodeRef,
    ) -> Result<Option<Segment<'a>>> {
        // Compiled pruning-only handoffs are an explicit R26A adapter: they intentionally do not
        // apply the predicate. All ordinary stored Scan/Filter/Project plans use this planner.
        if self.pruning_only.is_some() {
            return Ok(None);
        }
        let mut sources = CatalogSources { catalog: self.catalog, tables: Vec::new() };
        match brew_physical_planner::plan_physical(self.plan, reference, &mut sources)? {
            PlanAttempt::Planned(physical) => {
                let segment = self.prepare_plan(&physical, &sources)?;
                #[cfg(test)]
                tests::record_prepared_plan(reference);
                Ok(Some(segment))
            }
            PlanAttempt::Legacy { root, reason: _ } => {
                debug_assert_eq!(root, reference);
                Ok(None)
            }
        }
    }

    fn prepare_plan(
        &mut self,
        physical: &PhysicalPlan,
        sources: &CatalogSources<'a>,
    ) -> Result<Segment<'a>> {
        // Admit the complete graph before a cursor opens or any execution program is prepared.
        let mut consumers = vec![0_usize; physical.operators().len()];
        for operator in physical.operators() {
            let expected_arity = if let Some(arity) = builtin_physical_arity(operator.node.as_ref())
            {
                arity
            } else {
                let kind = operator.node.execution_capabilities()?;
                match kind {
                    ExecutionCapabilities::SOURCE => 0,
                    ExecutionCapabilities::STREAM | ExecutionCapabilities::PASS_THROUGH => 1,
                    _ => {
                        return Err(Error::not_implemented(
                            "physical execution capabilities require a pipeline breaker",
                        ));
                    }
                }
            };
            if operator.node.inputs().len() != expected_arity {
                return Err(Error::internal(
                    "physical execution role has incompatible input arity",
                ));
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
        let root_idx = physical
            .operators()
            .len()
            .checked_sub(1)
            .ok_or_else(|| Error::internal("physical plan produced no root"))?;
        let segment = self.lower_physical_node(physical, root_idx, sources)?;
        self.pruning.clear();
        self.needles.clear();
        self.pushing = None;
        Ok(segment)
    }

    fn lower_physical_node(
        &mut self,
        physical: &PhysicalPlan,
        at: usize,
        sources: &CatalogSources<'a>,
    ) -> Result<Segment<'a>> {
        let operator = &physical.operators()[at];
        let reference = operator.logical;
        let id = self.shape.operator(reference);
        let pipeline = self.shape.pipeline(reference);
        let plan = self.plan;
        let memory = self.memory;

        if operator.node.downcast_ref::<brew_physical_planner::Dummy>().is_some() {
            let dummy = Dummy::new();
            let schema = dummy.schema().clone();
            let counters = self.watch(reference, id, pipeline, "Dummy", None);
            return Ok(Segment::new(Arc::new(Watched::new(dummy, counters)), schema));
        }

        if let Some(values_op) = operator.node.downcast_ref::<brew_physical_planner::Values>() {
            let values =
                Values::new(plan, values_op.index, values_op.columns, values_op.rows, self.session)?;
            let schema = values.schema().clone();
            let counters = self.watch(reference, id, pipeline, "Values", None);
            return Ok(Segment::new(Arc::new(Watched::new(values, counters)), schema));
        }

        if let Some(limit_op) = operator.node.downcast_ref::<brew_physical_planner::Limit>() {
            let below = self.lower_physical_node(physical, limit_op.input, sources)?;
            let schema = below.schema.clone();
            let limit = Limit::new(
                edge(plan, limit_op.count, &schema)?,
                edge(plan, limit_op.offset, &schema)?,
            )
            .in_session(self.session);
            let counters = self.watch(reference, id, pipeline, "Limit", None);
            return Ok(below.then(Arc::new(Watched::new(limit, counters)), schema));
        }

        if let Some(ties_op) = operator.node.downcast_ref::<brew_physical_planner::LimitTies>() {
            let below = self.lower_physical_node(physical, ties_op.input, sources)?;
            let schema = below.schema.clone();
            let exprs: Vec<ExprRef> =
                plan.sort_key_list(ties_op.keys).iter().map(|key| key.expr).collect();
            let limit = Limit::new(
                edge(plan, ties_op.count, &schema)?,
                edge(plan, ties_op.offset, &schema)?,
            )
            .with_ties(Prepared::new(plan, &exprs, &schema)?)
            .in_session(self.session);
            let counters = self.watch(reference, id, pipeline, "Limit", None);
            return Ok(below.then(Arc::new(Watched::new(limit, counters)), schema));
        }

        if let Some(pct_op) = operator.node.downcast_ref::<brew_physical_planner::LimitPercent>() {
            let below = self.lower_physical_node(physical, pct_op.input, sources)?;
            let schema = below.schema.clone();
            let (limit, out) = LimitPercent::new(
                portion(plan, pct_op.percent, &schema)?,
                edge(plan, pct_op.offset, &schema)?,
                memory,
                self.session,
            );
            let counters = self.watch(reference, id, pipeline, "LimitPercent", None);
            let reading = Arc::clone(&counters);
            self.close(below, pipeline, Arc::new(Watched::new(limit, counters)));
            return Ok(Segment::reading(Arc::new(Watched::new(out, reading)), schema, pipeline));
        }

        if let Some(sort_op) = operator.node.downcast_ref::<brew_physical_planner::Sort>() {
            let below = self.lower_physical_node(physical, sort_op.input, sources)?;
            let schema = below.schema.clone();
            let (sort, out) = Sort::new(plan, &schema, sort_op.keys, memory)?;
            let sort = sort.in_session(self.session);
            let counters = self.watch(reference, id, pipeline, "Sort", None);
            let reading = Arc::clone(&counters);
            self.close(below, pipeline, Arc::new(Watched::new(sort, counters)));
            return Ok(Segment::reading(Arc::new(Watched::new(out, reading)), schema, pipeline));
        }

        if let Some(top_op) = operator.node.downcast_ref::<brew_physical_planner::TopN>() {
            let input_logical = physical.operators()[top_op.input].logical;
            let cutoff = Cutoff::new();
            let prev_cutoff = self.cutoff.replace(Arc::clone(&cutoff));
            let below = self.lower_physical_node(physical, top_op.input, sources)?;
            self.cutoff = prev_cutoff;
            let _ = cutoff::arm(&cutoff, plan, input_logical, top_op.keys);
            let schema = below.schema.clone();
            let (top, out) =
                TopN::new(plan, &schema, top_op.keys, top_op.count, top_op.offset, memory)?;
            let top = top.telling(cutoff).in_session(self.session);
            let counters = self.watch(reference, id, pipeline, "TopN", None);
            let reading = Arc::clone(&counters);
            self.close(below, pipeline, Arc::new(Watched::new(top, counters)));
            return Ok(Segment::reading(Arc::new(Watched::new(out, reading)), schema, pipeline));
        }

        if let Some(distinct_op) = operator.node.downcast_ref::<brew_physical_planner::Distinct>() {
            let below = self.lower_physical_node(physical, distinct_op.input, sources)?;
            let schema = below.schema.clone();
            let (distinct, out) = Distinct::new(plan, &schema, distinct_op.on, memory)?;
            let distinct = distinct.in_session(self.session);
            let counters = self.watch(reference, id, pipeline, "Distinct", None);
            let reading = Arc::clone(&counters);
            self.close(below, pipeline, Arc::new(Watched::new(distinct, counters)));
            return Ok(Segment::reading(Arc::new(Watched::new(out, reading)), schema, pipeline));
        }

        // Scan, Filter, Project, and any custom executable PhysicalOperator.
        let kind = operator.node.execution_capabilities()?;
        let below = match operator.node.inputs() {
            [] => None,
            [child] => Some(self.lower_physical_node(physical, *child, sources)?),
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
        let context = PrepareContext {
            plan: self.plan,
            logical: reference,
            input: below.as_ref().map(|s| &s.schema),
            seams: self.seams,
            session: self.session,
            marking: self.marking == Some(reference),
        };
        let role = match native_scan::try_prepare(self, operator, &sources.tables, counters.clone())?
        {
            Some(state) => state,
            None => operator.node.clone().create_state(&context)?,
        };
        if role.capabilities() != kind {
            return Err(Error::internal(
                "physical operator prepared different execution capabilities",
            ));
        }
        match (kind, role, below) {
            (ExecutionCapabilities::SOURCE, OperatorStates { source: Some(source), .. }, None) => {
                Ok(Segment::new(
                    brew_pipeline::watch_source(source, counters.expect("source counters")),
                    operator.output().clone(),
                )
                .reads())
            }
            (
                ExecutionCapabilities::STREAM,
                OperatorStates { stream: Some(stream), .. },
                Some(below),
            ) => Ok(below.then(
                brew_pipeline::watch_stream(stream, counters.expect("stream counters")),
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
}

fn builtin_physical_arity(node: &dyn brew_physical_planner::PhysicalOperator) -> Option<usize> {
    if node.downcast_ref::<brew_physical_planner::Dummy>().is_some()
        || node.downcast_ref::<brew_physical_planner::Values>().is_some()
    {
        return Some(0);
    }
    if node.downcast_ref::<brew_physical_planner::Limit>().is_some()
        || node.downcast_ref::<brew_physical_planner::LimitPercent>().is_some()
        || node.downcast_ref::<brew_physical_planner::LimitTies>().is_some()
        || node.downcast_ref::<brew_physical_planner::Sort>().is_some()
        || node.downcast_ref::<brew_physical_planner::TopN>().is_some()
        || node.downcast_ref::<brew_physical_planner::Distinct>().is_some()
    {
        return Some(1);
    }
    None
}

#[cfg(test)]
pub(super) fn record_cursor_open() {
    tests::SCAN_PREPARATIONS.with(|count| count.set(count.get() + 1));
}
/// Explain the vectorized physical plans using exactly the planner called by lowering.
///
/// # Errors
/// If a source or executable input layout is invalid; no execution or backend preparation occurs.
pub fn explain(plan: &Plan, catalog: &Catalog) -> Result<String> {
    plan.validate_logical_expressions()?;
    fn append(
        plan: &Plan,
        at: NodeRef,
        sources: &mut CatalogSources<'_>,
        out: &mut String,
    ) -> Result<()> {
        use std::fmt::Write as _;
        match brew_physical_planner::plan_physical(plan, at, sources)? {
            PlanAttempt::Planned(physical) => out.push_str(&physical.explain()),
            PlanAttempt::Legacy { root, reason } => {
                let _ = writeln!(
                    out,
                    "Legacy {} [logical={root}, reason={reason:?}]",
                    plan.node(root).keyword()
                );
                for child in plan.node(root).inputs() {
                    append(plan, child, sources, out)?;
                }
            }
        }
        Ok(())
    }
    let mut out = String::from("Vectorized physical plans\n");
    append(plan, plan.root(), &mut CatalogSources { catalog, tables: Vec::new() }, &mut out)?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use brew_physical_planner::{Operator, PhysicalOperator};
    use brew_logical_planner as logical;

    use std::cell::RefCell;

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
    fn execution_prepares_physical_plans_for_each_supported_root_and_join_inputs() {
        let mut catalog = Catalog::new();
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
        let scan = "Get memory.main.t AS t #0 [x::INTEGER]";
        let cases = [
            (scan.to_owned(), 2),
            (format!("Filter (#0.0::INTEGER > 1::INTEGER)::BOOLEAN\n  {scan}"), 1),
            (format!("Project #1 [#0.0::INTEGER AS x]\n  {scan}"), 2),
            (format!("Join INNER on=[]\n  {scan}\n  Get memory.main.t AS t #1 [x::INTEGER]"), 4),
        ];
        for (text, expected_rows) in cases {
            let plan = Plan::parse(&text).expect("logical plan");
            let expected_roots = if (plan.node(plan.root())).is::<logical::Join>() {
                plan.node(plan.root()).inputs().collect::<Vec<_>>()
            } else {
                vec![plan.root()]
            };
            PREPARED_PLANS.with_borrow_mut(Vec::clear);
            let query = build(&plan, &catalog).expect("execution preparation");
            let mut actual = PREPARED_PLANS.with_borrow_mut(std::mem::take);
            let mut expected = expected_roots;
            actual.sort_unstable();
            expected.sort_unstable();
            assert_eq!(actual, expected, "execution must consume physical planning: {text}");
            let chunks = query
                .collect(&Cancel::new(), &brew_pipeline::Pool::default())
                .expect("execution");
            assert_eq!(chunks.iter().map(|chunk| chunk.len()).sum::<usize>(), expected_rows);
        }
    }
    #[derive(Debug, Clone)]
    struct TakeFirst {
        input: usize,
        output: Schema,
        provided: brew_physical_planner::Properties,
        capabilities: Option<ExecutionCapabilities>,
    }

    impl PhysicalOperator for TakeFirst {
        fn execution_capabilities(&self) -> Result<ExecutionCapabilities> {
            self.capabilities.ok_or_else(|| Error::not_implemented("TakeFirst is not executable"))
        }
        fn create_state<'a>(
            self: Arc<Self>,
            _context: &PrepareContext<'_>,
        ) -> Result<OperatorStates<'a>> {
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
        let plan = Plan::parse("Limit 1 offset 0\n  Get memory.main.t AS t #0 [x::INTEGER]")?;
        let mut catalog = Catalog::new();
        let name = QualifiedName::new("memory", "main", "t");
        catalog.create_table(name.clone(), vec![Field::new("x", LogicalType::Integer)])?;
        catalog
            .table_mut(&name)?
            .rows_mut()
            .append_rows(&[vec![Value::Integer(7)], vec![Value::Integer(9)]])?;
        let mut sources = CatalogSources { catalog: &catalog, tables: vec![] };
        let input = plan.node(plan.root()).inputs().next().expect("limit input");
        let PlanAttempt::Planned(scan) =
            brew_physical_planner::plan_physical(&plan, input, &mut sources)?
        else {
            panic!("stored scan");
        };
        let mut operators = scan.operators().to_vec();
        let output = operators[0].output().clone();
        let provided = operators[0].node.properties();
        operators.push(Operator {
            logical: plan.root(),
            node: Arc::new(TakeFirst { input: 0, output, provided, capabilities }),
        });
        let physical = PhysicalPlan::new(operators, &plan)?;
        assert!(physical.explain().contains("TakeFirst"));
        let physical = physical.rewrite(&plan, &mut |node, context| {
            node.with_new_expressions(node.expressions(), context)
        })?;
        run_reused_plan(&plan, &catalog, &sources, &physical, concurrent)
    }

    fn run_reused_plan(
        plan: &Plan,
        catalog: &Catalog,
        sources: &CatalogSources<'_>,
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
            let segment = building.prepare_plan(physical, sources)?;
            // Each binding holds the exact same Arc as the reusable plan. A config-to-operator
            // conversion (even one returning identical rows) would leave these counts at one.
            for operator in physical.operators() {
                assert!(
                    Arc::strong_count(&operator.node) >= 2,
                    "pipeline must retain the same physical operator"
                );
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
        let plan = Plan::parse("Filter (#1.0::INTEGER > 8::INTEGER)::BOOLEAN\n  Project #1 [\"+\"(#0.0::INTEGER, 1::INTEGER)::INTEGER AS x]\n    Get memory.main.t AS t #0 [x::INTEGER]").expect("logical plan");
        let mut catalog = Catalog::new();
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
        let mut sources = CatalogSources { catalog: &catalog, tables: vec![] };
        let PlanAttempt::Planned(physical) =
            brew_physical_planner::plan_physical(&plan, plan.root(), &mut sources)
                .expect("physical plan")
        else {
            panic!("supported operators");
        };
        assert_eq!(physical.operators().len(), 3);
        assert_eq!(
            physical.operators()[2].node.execution_capabilities().expect("filter role"),
            ExecutionCapabilities::STREAM
        );
        for concurrent in [false, true] {
            assert_eq!(
                run_reused_plan(&plan, &catalog, &sources, &physical, concurrent)
                    .expect("execution"),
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
    fn combined_capabilities_are_rejected_before_opening_resources_until_breakers_are_supported() {
        SCAN_PREPARATIONS.with(|count| count.set(0));
        let capabilities = ExecutionCapabilities::SOURCE | ExecutionCapabilities::SINK;
        assert!(capabilities.contains(ExecutionCapabilities::SOURCE));
        assert!(capabilities.contains(ExecutionCapabilities::SINK));
        let error = run_custom_node(Some(capabilities), false).expect_err("unsupported breaker");
        assert!(error.message().contains("pipeline breaker"), "{error}");
        assert_eq!(SCAN_PREPARATIONS.with(std::cell::Cell::get), 0);
    }
}
