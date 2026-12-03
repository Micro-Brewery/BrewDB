//! Builds pipelines from executable physical operators; legacy families remain in build.rs.

use super::*;
use brew_catalog::Table;
use brew_common::Field;
use brew_physical_plan::{
    ExecutionContext, ExecutionKind, ExecutionRole, PhysicalPlan, ScanCursor, ScanProvider,
    SourceBinding, SourceId, TableReference,
};
use brew_physical_planner::{PlanAttempt, SourceResolver};

struct CatalogSources<'a> {
    catalog: &'a Catalog,
    tables: Vec<&'a Table>,
}
impl SourceResolver for CatalogSources<'_> {
    fn resolve(&mut self, name: &TableReference, fields: &[Field]) -> Result<SourceBinding> {
        let table =
            self.catalog.table(&QualifiedName::new(&name.catalog, &name.schema, &name.table))?;
        let columns = crate::source::scan_columns(table, fields)?;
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
        match brew_physical_planner::plan(self.plan, reference, &mut sources)? {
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
            let kind = operator.node.execution_kind()?;
            let arity = match kind {
                ExecutionKind::Source => 0,
                ExecutionKind::Stream | ExecutionKind::PassThrough => 1,
            };
            if operator.node.inputs().len() != arity {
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
        let mut prepared: Vec<Option<Segment<'a>>> =
            (0..physical.operators().len()).map(|_| None).collect();
        for (at, operator) in physical.operators().iter().enumerate() {
            let below = operator
                .node
                .inputs()
                .first()
                .map(|&input| {
                    prepared[input]
                        .take()
                        .ok_or_else(|| Error::internal("physical input has already been consumed"))
                })
                .transpose()?;
            let kind = operator.node.execution_kind()?;
            let reference = operator.logical;
            let fused = operator.node.fused_predicate().or_else(|| {
                (kind == ExecutionKind::Source)
                    .then(|| self.pushing.as_ref().map(|p| p.node))
                    .flatten()
            });
            let counters = (kind != ExecutionKind::PassThrough).then(|| {
                self.watch_doing(
                    reference,
                    fused,
                    self.shape.operator(reference),
                    self.shape.pipeline(reference),
                    operator.node.name(),
                    operator.node.source_name(),
                )
            });
            let context = ExecutionContext {
                plan: self.plan,
                logical: reference,
                input: below.as_ref().map(|s| &s.schema),
                seams: self.seams,
                session: self.session,
                marking: self.marking == Some(reference),
            };
            let mut provider = NativeProvider {
                building: self,
                tables: &sources.tables,
                counters: counters.clone(),
            };
            let role = operator.node.clone().create_execution(&context, &mut provider)?;
            prepared[at] = Some(match (kind, role, below) {
                (ExecutionKind::Source, ExecutionRole::Source(source), None) => Segment::new(
                    brew_pipeline::watch_source(source, counters.expect("source counters")),
                    operator.output().clone(),
                )
                .reads(),
                (ExecutionKind::Stream, ExecutionRole::Stream(stream), Some(below)) => below.then(
                    brew_pipeline::watch_stream(stream, counters.expect("stream counters")),
                    operator.output().clone(),
                ),
                (ExecutionKind::PassThrough, ExecutionRole::PassThrough, Some(below)) => below,
                _ => {
                    return Err(Error::internal(
                        "physical operator prepared a different execution role",
                    ));
                }
            });
        }
        self.pruning.clear();
        self.needles.clear();
        self.pushing = None;
        prepared
            .last_mut()
            .and_then(Option::take)
            .ok_or_else(|| Error::internal("physical plan produced no source"))
    }
}

/// Temporary native/catalog bridge. It owns no relation tree or pipeline role.
/// R12/R26A replace resource lookup with provider snapshots and shared compiled preparation.
struct NativeProvider<'p, 'a, 'b> {
    building: &'p mut Building<'a, 'b>,
    tables: &'p [&'a Table],
    counters: Option<Arc<Counters>>,
}
impl<'a> ScanProvider<'a> for NativeProvider<'_, 'a, '_> {
    fn open(&mut self, scan: &brew_physical_plan::Scan) -> Result<Box<dyn ScanCursor + 'a>> {
        #[cfg(test)]
        tests::SCAN_PREPARATIONS.with(|count| count.set(count.get() + 1));
        for aside in &self.building.above {
            aside.set_aside();
        }
        if let Some(own) = &self.building.sideways {
            own.own();
        }
        let pushed = scan.predicate.as_ref().map(|p| Pushdown {
            node: p.logical,
            predicate: p.predicate,
            inputs: Some(p.inputs.clone()),
            tests: p.tests.clone(),
            whole: p.whole,
            conjuncts: p.conjuncts.clone(),
            marks: self.building.marking == Some(p.logical),
        });
        // A legacy lambda scope may already have offered a predicate to this scan.
        let pushed = pushed.or_else(|| self.building.pushing.take());
        let filters = Filters {
            pruning: if scan.predicate.is_some() {
                scan.pruning.clone()
            } else {
                std::mem::take(&mut self.building.pruning)
            },
            needles: if scan.predicate.is_some() {
                scan.needles.clone()
            } else {
                std::mem::take(&mut self.building.needles)
            },
            pushed,
            sideways: self.building.sideways.take(),
            also: std::mem::take(&mut self.building.above),
            cutoff: self.building.cutoff.take(),
        };
        let table = self.tables.get(scan.binding.source.0).copied().ok_or_else(|| {
            Error::internal("physical scan source is absent from its preparation context")
        })?;
        let cursor = NativeScanCursor::physical(
            self.building.plan,
            table,
            scan,
            &scan.output,
            filters,
            self.building.seams,
            self.building.session,
        )?
        .watched(self.counters.clone().expect("scan counters"));
        Ok(Box::new(cursor))
    }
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
        match brew_physical_planner::plan(plan, at, sources)? {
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
    use brew_physical_plan::{Operator, PhysicalOperator};
    use brew_plan as logical;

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
            let chunks =
                query.collect(&Cancel::new(), &brew_pipeline::Pool::default()).expect("execution");
            assert_eq!(chunks.iter().map(|chunk| chunk.len()).sum::<usize>(), expected_rows);
        }
    }
    #[derive(Debug, Clone)]
    struct TakeFirst {
        input: usize,
        output: Schema,
        provided: brew_physical_plan::Properties,
        executable: bool,
    }

    impl PhysicalOperator for TakeFirst {
        fn execution_kind(&self) -> Result<ExecutionKind> {
            if self.executable {
                Ok(ExecutionKind::Stream)
            } else {
                Err(Error::not_implemented("TakeFirst is not executable"))
            }
        }
        fn create_execution<'a>(
            self: Arc<Self>,
            _context: &ExecutionContext<'_>,
            _sources: &mut dyn ScanProvider<'a>,
        ) -> Result<ExecutionRole<'a>> {
            Ok(ExecutionRole::Stream(Arc::new(brew_pipeline::StreamBinding::new(self, ()))))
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
        fn properties(&self) -> brew_physical_plan::Properties {
            self.provided
        }
        fn expressions(&self) -> &[ExprRef] {
            &[]
        }
        fn validate(&self, context: &brew_physical_plan::OperatorContext<'_>) -> Result<()> {
            let input = context.input(self.input)?;
            if input.output() != &self.output || input.node.properties() != self.provided {
                return Err(Error::internal("TakeFirst input layout or properties changed"));
            }
            Ok(())
        }
        fn with_new_inputs(
            &self,
            inputs: &[usize],
            context: &brew_physical_plan::OperatorContext<'_>,
        ) -> Result<Arc<dyn PhysicalOperator>> {
            let [input] = inputs else {
                return Err(Error::internal("TakeFirst requires one input"));
            };
            let child = context.input(*input)?;
            Ok(Arc::new(Self {
                input: *input,
                output: child.output().clone(),
                provided: child.node.properties(),
                executable: self.executable,
            }))
        }
        fn with_new_expressions(
            &self,
            roots: &[ExprRef],
            context: &brew_physical_plan::OperatorContext<'_>,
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

    impl brew_pipeline::StreamOperator for TakeFirst {
        type State = ();
        type Local = ();
        fn local(&self, _state: &()) {}
        fn parallel(&self, _state: &()) -> bool {
            false
        }
        fn stops_early(&self, _state: &()) -> bool {
            true
        }
        fn weight(&self, _state: &()) -> usize {
            0
        }
        fn push(
            &self,
            _state: &(),
            chunk: &mut Chunk,
            _local: &mut (),
        ) -> Result<brew_pipeline::Progress> {
            *chunk = chunk.clone().select(&brew_vector::Selection::identity(chunk.len().min(1)))?;
            Ok(brew_pipeline::Progress::Done)
        }
    }

    fn run_custom_node(executable: bool, concurrent: bool) -> Result<Vec<Vec<Value>>> {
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
        let PlanAttempt::Planned(scan) = brew_physical_planner::plan(&plan, input, &mut sources)?
        else {
            panic!("stored scan");
        };
        let mut operators = scan.operators().to_vec();
        let output = operators[0].output().clone();
        let provided = operators[0].node.properties();
        operators.push(Operator {
            logical: plan.root(),
            node: Arc::new(TakeFirst { input: 0, output, provided, executable }),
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
            run_custom_node(true, false).expect("operator execution"),
            vec![vec![Value::Integer(7)], vec![Value::Integer(7)]]
        );
        assert_eq!(SCAN_PREPARATIONS.with(std::cell::Cell::get), 2);
    }

    #[test]
    fn one_physical_plan_can_execute_concurrently_with_independent_cursors() {
        assert_eq!(
            run_custom_node(true, true).expect("concurrent execution"),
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
            brew_physical_planner::plan(&plan, plan.root(), &mut sources).expect("physical plan")
        else {
            panic!("supported operators");
        };
        assert_eq!(physical.operators().len(), 3);
        assert_eq!(
            physical.operators()[2].node.execution_kind().expect("filter role"),
            ExecutionKind::Stream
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
        let error = run_custom_node(false, false).expect_err("unsupported execution");
        assert!(error.message().contains("TakeFirst"), "{error}");
        assert_eq!(SCAN_PREPARATIONS.with(std::cell::Cell::get), 0);
    }
}
