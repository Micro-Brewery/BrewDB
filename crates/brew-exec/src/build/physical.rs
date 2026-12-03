//! R20A lowering of selected scan/filter/project fragments.
//!
//! Catalog resources stay in this temporary resolver, never in the common physical descriptors.
//! R12 replaces it with provider snapshots; R20B-R20E replace the remaining logical family builder.

use super::*;
use brew_catalog::Table;
use brew_common::Field;
use brew_physical_plan::{
    Filter as PhysicalFilter, FilterMode, Operator, OperatorRegistry, PhysicalOperator,
    PhysicalPlan, Project as PhysicalProject, Scan as PhysicalScan, SourceBinding, SourceId,
    TableReference,
};
use brew_physical_planner::{PlanAttempt, SourceResolver};
use std::sync::OnceLock;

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

type PrepareOperator = for<'a, 'b> fn(
    &mut Building<'a, 'b>,
    &Operator,
    &CatalogSources<'a>,
    &mut [Option<Segment<'a>>],
) -> Result<Segment<'a>>;

fn preparation_handlers() -> &'static OperatorRegistry<PrepareOperator> {
    static HANDLERS: OnceLock<OperatorRegistry<PrepareOperator>> = OnceLock::new();
    HANDLERS.get_or_init(|| {
        let mut handlers: OperatorRegistry<PrepareOperator> = OperatorRegistry::default();
        handlers
            .register::<PhysicalScan>(|building, operator, sources, prepared| {
                building.prepare_scan(operator, sources, prepared)
            })
            .expect("one scan handler");
        handlers
            .register::<PhysicalFilter>(|building, operator, sources, prepared| {
                building.prepare_filter(operator, sources, prepared)
            })
            .expect("one filter handler");
        handlers
            .register::<PhysicalProject>(|building, operator, sources, prepared| {
                building.prepare_project(operator, sources, prepared)
            })
            .expect("one project handler");
        handlers
    })
}

fn description<T: PhysicalOperator>(operator: &Operator) -> Result<&T> {
    operator
        .node
        .downcast_ref::<T>()
        .ok_or_else(|| Error::internal("registered physical handler received another node type"))
}

fn take_input<'a>(prepared: &mut [Option<Segment<'a>>], input: usize) -> Result<Segment<'a>> {
    prepared.get_mut(input).and_then(Option::take).ok_or_else(|| {
        Error::internal("physical input has not been prepared or was already consumed")
    })
}

impl<'a> Building<'a, '_> {
    pub(super) fn physical_fragment(&mut self, reference: NodeRef) -> Result<Option<Segment<'a>>> {
        // Compiled pruning-only handoffs are an explicit R26A adapter: they intentionally do not
        // apply the predicate. All ordinary stored Scan/Filter/Project fragments use this planner.
        if self.pruning_only.is_some() {
            return Ok(None);
        }
        let mut sources = CatalogSources { catalog: self.catalog, tables: Vec::new() };
        match brew_physical_planner::plan_fragment(self.plan, reference, &mut sources)? {
            PlanAttempt::Planned(physical) => {
                let segment = self.lower_fragment(&physical, &sources)?;
                #[cfg(test)]
                tests::record_prepared_fragment(reference);
                Ok(Some(segment))
            }
            PlanAttempt::Legacy { root, reason: _ } => {
                debug_assert_eq!(root, reference);
                Ok(None)
            }
        }
    }

    fn lower_fragment(
        &mut self,
        physical: &PhysicalPlan,
        sources: &CatalogSources<'a>,
    ) -> Result<Segment<'a>> {
        self.lower_registered(physical, sources, preparation_handlers())
    }

    fn lower_registered(
        &mut self,
        physical: &PhysicalPlan,
        sources: &CatalogSources<'a>,
        registry: &OperatorRegistry<PrepareOperator>,
    ) -> Result<Segment<'a>> {
        // Admission covers the whole fragment before opening cursors or allocating runtime state.
        let mut consumers = vec![0_usize; physical.operators().len()];
        for operator in physical.operators() {
            registry.handler(operator.node.as_ref())?;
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
            let handler = registry.handler(operator.node.as_ref())?;
            prepared[at] = Some(handler(self, operator, sources, &mut prepared)?);
        }
        self.pruning.clear();
        self.needles.clear();
        self.pushing = None;
        prepared
            .last_mut()
            .and_then(Option::take)
            .ok_or_else(|| Error::internal("physical fragment produced no source"))
    }

    fn prepare_scan(
        &mut self,
        operator: &Operator,
        sources: &CatalogSources<'a>,
        _: &mut [Option<Segment<'a>>],
    ) -> Result<Segment<'a>> {
        let scan = description::<PhysicalScan>(operator)?;
        let reference = operator.logical;
        let id = self.shape.operator(reference);
        let pipeline = self.shape.pipeline(reference);
        for aside in &self.above {
            aside.set_aside();
        }
        if let Some(own) = &self.sideways {
            own.own();
        }
        let pushed = scan.predicate.as_ref().map(|p| Pushdown {
            node: p.logical,
            predicate: p.predicate,
            inputs: Some(p.inputs.clone()),
            tests: p.tests.clone(),
            whole: p.whole,
            conjuncts: p.conjuncts.clone(),
            marks: self.marking == Some(p.logical),
        });
        // A legacy lambda scope may already have offered a predicate to this scan.
        let pushed = pushed.or_else(|| self.pushing.take());
        let moved = pushed.as_ref().map(|p| p.node);
        let filters = Filters {
            pruning: if scan.predicate.is_some() {
                scan.pruning.clone()
            } else {
                std::mem::take(&mut self.pruning)
            },
            needles: if scan.predicate.is_some() {
                scan.needles.clone()
            } else {
                std::mem::take(&mut self.needles)
            },
            pushed,
            sideways: self.sideways.take(),
            also: std::mem::take(&mut self.above),
            cutoff: self.cutoff.take(),
        };
        let counters =
            self.watch_doing(reference, moved, id, pipeline, "Scan", Some(&scan.table.table));
        let table = sources.tables.get(scan.binding.source.0).copied().ok_or_else(|| {
            Error::internal("physical scan source is absent from its preparation context")
        })?;
        let scan = Scan::physical(
            self.plan,
            table,
            scan,
            operator.output(),
            filters,
            self.seams,
            self.session,
        )?
        .watched(counters.clone());
        Ok(Segment::new(Arc::new(Watched::new(scan, counters)), operator.output().clone()).reads())
    }

    fn prepare_filter(
        &mut self,
        operator: &Operator,
        _: &CatalogSources<'a>,
        prepared: &mut [Option<Segment<'a>>],
    ) -> Result<Segment<'a>> {
        let filter = description::<PhysicalFilter>(operator)?;
        let below = take_input(prepared, filter.input)?;
        if filter.mode == FilterMode::Scan {
            return Ok(below);
        }
        let reference = operator.logical;
        let expressions = filter.bindings.expressions(self.plan);
        let predicate = Prepared::one(&expressions, filter.predicate, &below.schema)?;
        let filter = Filter::prepared(self.plan, reference, predicate, &below.schema, self.seams)?
            .in_session(self.session)
            .marking(self.marking == Some(reference));
        let counters = self.watch(
            reference,
            self.shape.operator(reference),
            self.shape.pipeline(reference),
            "Filter",
            None,
        );
        Ok(below.then(Arc::new(Watched::new(filter, counters)), operator.output().clone()))
    }

    fn prepare_project(
        &mut self,
        operator: &Operator,
        _: &CatalogSources<'a>,
        prepared: &mut [Option<Segment<'a>>],
    ) -> Result<Segment<'a>> {
        let project = description::<PhysicalProject>(operator)?;
        let below = take_input(prepared, project.input)?;
        let expressions = project.bindings.expressions(self.plan);
        let prepared = Prepared::new(&expressions, &project.exprs, &below.schema)?;
        let project =
            Project::prepared(prepared, operator.output().clone()).in_session(self.session);
        let reference = operator.logical;
        let counters = self.watch(
            reference,
            self.shape.operator(reference),
            self.shape.pipeline(reference),
            "Project",
            None,
        );
        Ok(below.then(Arc::new(Watched::new(project, counters)), operator.output().clone()))
    }
}

/// Explain the vectorized physical fragments using exactly the planner called by lowering.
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
        match brew_physical_planner::plan_fragment(plan, at, sources)? {
            PlanAttempt::Planned(physical) => out.push_str(&physical.explain()),
            PlanAttempt::Legacy { root, reason } => {
                let _ = writeln!(
                    out,
                    "Legacy {} [logical={root}, reason={reason:?}]",
                    plan.node(root).keyword()
                );
                for child in plan.node(root).children().into_iter().flatten() {
                    append(plan, child, sources, out)?;
                }
            }
        }
        Ok(())
    }
    let mut out = String::from("Vectorized physical fragments\n");
    append(plan, plan.root(), &mut CatalogSources { catalog, tables: Vec::new() }, &mut out)?;
    Ok(out)
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;

    // Observe successful lowering, rather than EXPLAIN, so a legacy builder returning the same
    // rows cannot make the dispatch regression pass. Nothing is added to production builds.
    thread_local! {
        static PREPARED_FRAGMENTS: RefCell<Vec<NodeRef>> = const { RefCell::new(Vec::new()) };
    }

    pub(super) fn record_prepared_fragment(root: NodeRef) {
        PREPARED_FRAGMENTS.with_borrow_mut(|roots| roots.push(root));
    }

    #[test]
    fn execution_prepares_physical_fragments_for_each_supported_root_and_join_inputs() {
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
            let expected_roots = if matches!(plan.node(plan.root()), Node::Join { .. }) {
                plan.node(plan.root()).children().into_iter().flatten().collect::<Vec<_>>()
            } else {
                vec![plan.root()]
            };
            PREPARED_FRAGMENTS.with_borrow_mut(Vec::clear);
            let query = build(&plan, &catalog).expect("execution preparation");
            let mut actual = PREPARED_FRAGMENTS.with_borrow_mut(std::mem::take);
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
    }

    impl PhysicalOperator for TakeFirst {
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
        ) -> Result<brew_physical_plan::PhysicalNode> {
            let [input] = inputs else {
                return Err(Error::internal("TakeFirst requires one input"));
            };
            let child = context.input(*input)?;
            Ok(Arc::new(Self {
                input: *input,
                output: child.output().clone(),
                provided: child.node.properties(),
            }))
        }
        fn with_new_expressions(
            &self,
            roots: &[ExprRef],
            context: &brew_physical_plan::OperatorContext<'_>,
        ) -> Result<brew_physical_plan::PhysicalNode> {
            if !roots.is_empty() {
                return Err(Error::internal("TakeFirst owns no expressions"));
            }
            self.with_new_inputs(self.inputs(), context)
        }
    }

    thread_local! {
        static SCAN_PREPARATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    }

    fn prepare_observed_scan<'a>(
        building: &mut Building<'a, '_>,
        operator: &Operator,
        sources: &CatalogSources<'a>,
        prepared: &mut [Option<Segment<'a>>],
    ) -> Result<Segment<'a>> {
        SCAN_PREPARATIONS.with(|count| count.set(count.get() + 1));
        building.prepare_scan(operator, sources, prepared)
    }

    fn prepare_take_first<'a>(
        building: &mut Building<'a, '_>,
        operator: &Operator,
        _: &CatalogSources<'a>,
        prepared: &mut [Option<Segment<'a>>],
    ) -> Result<Segment<'a>> {
        let node = description::<TakeFirst>(operator)?;
        let below = take_input(prepared, node.input)?;
        let counters = building.watch(
            operator.logical,
            building.shape.operator(operator.logical),
            building.shape.pipeline(operator.logical),
            "TakeFirst",
            None,
        );
        Ok(below.then(
            Arc::new(Watched::new(Limit::new(Edge::Rows(1), Edge::Rows(0)), counters)),
            node.output.clone(),
        ))
    }

    fn run_custom_node(registry: &OperatorRegistry<PrepareOperator>) -> Result<Vec<Vec<Value>>> {
        let plan = Plan::parse("Limit 1 offset 0\n  Get memory.main.t AS t #0 [x::INTEGER]")?;
        let mut catalog = Catalog::new();
        let name = QualifiedName::new("memory", "main", "t");
        catalog.create_table(name.clone(), vec![Field::new("x", LogicalType::Integer)])?;
        catalog
            .table_mut(&name)?
            .rows_mut()
            .append_rows(&[vec![Value::Integer(7)], vec![Value::Integer(9)]])?;
        let mut sources = CatalogSources { catalog: &catalog, tables: vec![] };
        let input =
            plan.node(plan.root()).children().into_iter().flatten().next().expect("limit input");
        let PlanAttempt::Planned(scan) =
            brew_physical_planner::plan_fragment(&plan, input, &mut sources)?
        else {
            panic!("stored scan");
        };
        let mut operators = scan.operators().to_vec();
        let output = operators[0].output().clone();
        let provided = operators[0].node.properties();
        operators.push(Operator {
            logical: plan.root(),
            node: Arc::new(TakeFirst { input: 0, output, provided }),
        });
        let physical = PhysicalPlan::new(operators, &plan)?;
        assert!(physical.explain().contains("TakeFirst"));
        let physical = physical.rewrite(&plan, &mut |node, context| {
            node.with_new_expressions(node.expressions(), context)
        })?;
        let mut executions = Vec::new();
        for _ in 0..2 {
            let cancel = Cancel::new();
            let memory = Memory::unlimited();
            let seams = Settings::new();
            let session = Session::new();
            let report = Report::new();
            let mut building = Building {
                plan: &plan,
                catalog: &catalog,
                cancel: &cancel,
                memory: &memory,
                seams: &seams,
                session: &session,
                report: &report,
                shape: Shape::under(&plan, plan.root()),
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
            let segment = building.lower_registered(&physical, &sources, registry)?;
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
            executions.push(values);
        }
        Ok(executions)
    }

    #[test]
    fn a_new_physical_node_runs_through_registration_and_gets_fresh_state_each_time() {
        let mut registry = OperatorRegistry::default();
        registry
            .register::<PhysicalScan>(prepare_observed_scan as PrepareOperator)
            .expect("scan registration");
        registry
            .register::<TakeFirst>(prepare_take_first as PrepareOperator)
            .expect("extension registration");
        assert!(registry.register::<TakeFirst>(prepare_take_first as PrepareOperator).is_err());
        SCAN_PREPARATIONS.with(|count| count.set(0));
        assert_eq!(
            run_custom_node(&registry).expect("registered execution"),
            vec![vec![Value::Integer(7)], vec![Value::Integer(7)]]
        );
        assert_eq!(SCAN_PREPARATIONS.with(std::cell::Cell::get), 2);
    }

    #[test]
    fn an_unregistered_node_is_rejected_before_any_scan_preparation() {
        let mut registry = OperatorRegistry::default();
        registry
            .register::<PhysicalScan>(prepare_observed_scan as PrepareOperator)
            .expect("scan registration");
        SCAN_PREPARATIONS.with(|count| count.set(0));
        let error = run_custom_node(&registry).expect_err("missing extension handler");
        assert!(error.message().contains("TakeFirst"), "{error}");
        assert_eq!(SCAN_PREPARATIONS.with(std::cell::Cell::get), 0);
    }
}
