//! R20A lowering of selected scan/filter/project fragments.
//!
//! Catalog resources stay in this temporary resolver, never in the common physical descriptors.
//! R12 replaces it with provider snapshots; R20B-R20E replace the remaining logical family builder.

use super::*;
use brew_catalog::Table;
use brew_common::Field;
use brew_physical_plan::{
    FilterMode, PhysicalNode, PhysicalPlan, SourceBinding, SourceId, TableReference,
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
        let mut segment: Option<Segment<'a>> = None;
        for operator in physical.operators() {
            let reference = operator.logical;
            let id = self.shape.operator(reference);
            let pipeline = self.shape.pipeline(reference);
            match &operator.node {
                PhysicalNode::Scan(scan) => {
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
                    // An unmigrated expression scope may already have offered a predicate before
                    // entering this scan fragment. Taking it must mean the scan really applies it.
                    let pushed = pushed.or_else(|| self.pushing.take());
                    let moved = pushed.as_ref().map(|predicate| predicate.node);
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
                    let counters = self.watch_doing(
                        reference,
                        moved,
                        id,
                        pipeline,
                        "Scan",
                        Some(&scan.table.table),
                    );
                    let table =
                        sources.tables.get(scan.binding.source.0).copied().ok_or_else(|| {
                            Error::internal(
                                "physical scan source is absent from its preparation context",
                            )
                        })?;
                    let scan = Scan::physical(
                        self.plan,
                        table,
                        scan,
                        &operator.output,
                        filters,
                        self.seams,
                        self.session,
                    )?
                    .watched(counters.clone());
                    segment = Some(
                        Segment::new(
                            Arc::new(Watched::new(scan, counters)),
                            operator.output.clone(),
                        )
                        .reads(),
                    );
                }
                PhysicalNode::Filter { mode: FilterMode::Scan, .. } => {}
                PhysicalNode::Filter { predicate, inputs, .. } => {
                    let below = segment
                        .take()
                        .ok_or_else(|| Error::internal("physical filter has no prepared input"))?;
                    let expressions = inputs.expressions(self.plan);
                    let prepared = Prepared::one(&expressions, *predicate, &below.schema)?;
                    let filter = Filter::prepared(
                        self.plan,
                        reference,
                        prepared,
                        &below.schema,
                        self.seams,
                    )?
                    .in_session(self.session)
                    .marking(self.marking == Some(reference));
                    let counters = self.watch(reference, id, pipeline, "Filter", None);
                    segment =
                        Some(below.then(
                            Arc::new(Watched::new(filter, counters)),
                            operator.output.clone(),
                        ));
                }
                PhysicalNode::Project { exprs, inputs, .. } => {
                    let below = segment.take().ok_or_else(|| {
                        Error::internal("physical projection has no prepared input")
                    })?;
                    let expressions = inputs.expressions(self.plan);
                    let prepared = Prepared::new(&expressions, exprs, &below.schema)?;
                    let project = Project::prepared(prepared, operator.output.clone())
                        .in_session(self.session);
                    let counters = self.watch(reference, id, pipeline, "Project", None);
                    segment =
                        Some(below.then(
                            Arc::new(Watched::new(project, counters)),
                            operator.output.clone(),
                        ));
                }
            }
        }
        self.pruning.clear();
        self.needles.clear();
        self.pushing = None;
        segment.ok_or_else(|| Error::internal("physical fragment produced no source"))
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
}
