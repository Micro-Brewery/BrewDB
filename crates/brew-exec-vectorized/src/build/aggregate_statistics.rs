//! Exact aggregate answers bound to one execution. A miss is also a decision: a
//! refused compilation must not ask storage the same question again.

use super::*;
use brew_physical_planner::{Aggregate, Operator, PhysicalPlan, TableScan, TableScanSource};

// A physical rewrite can change the predicate or aggregate expressions without
// changing the logical arena from which stored proofs are derived.
fn eligible_input(plan: &Plan, child: &Operator) -> bool {
    let Some(scan) = child.node.downcast_ref::<TableScan>() else { return true };
    if scan.predicate.as_ref().is_some_and(|p| !p.is_original(plan)) {
        return false;
    }
    !matches!(&scan.source, TableScanSource::Catalog { request: Some(request), .. }
        if request.limit.is_some() || (scan.predicate.is_none() && !request.filters.is_empty()))
}

fn original_expressions(plan: &Plan, aggregate: &Aggregate) -> bool {
    aggregate.exprs.iter().copied().eq(plan
        .expr_list(aggregate.groups)
        .iter()
        .chain(plan.expr_list(aggregate.aggregates))
        .copied())
}

fn consumer(nodes: &[Operator], input: usize) -> Option<(usize, &Operator)> {
    nodes.iter().enumerate().skip(input + 1).find(|(_, op)| op.node.inputs().contains(&input))
}

/// A stored result for a particular physical aggregate, before any source is opened.
#[derive(Debug)]
pub(super) enum StoredAggregate<'a> {
    Summary(Vec<Value>),
    Projection(GroupedDistinctIndex<'a>),
    Records(Vec<Vec<Value>>),
    Groups(CaskPairFrequencies, &'static str),
}

impl<'a> StoredAggregate<'a> {
    pub(super) fn lookup(
        plan: &Plan,
        catalog: &dyn TableResolver<'a>,
        session: &Session,
        nodes: &[Operator],
        aggregate: &Aggregate,
        bound: AggregateBound,
    ) -> Result<Option<Self>> {
        let child = &nodes[aggregate.input];
        if !eligible_input(plan, child) || !original_expressions(plan, aggregate) {
            return Ok(None);
        }
        if let Some(grouping) = child.node.downcast_ref::<Aggregate>()
            && (!original_expressions(plan, grouping)
                || !eligible_input(plan, &nodes[grouping.input]))
        {
            return Ok(None);
        }
        if let Some(filter) = child.node.downcast_ref::<brew_physical_planner::Filter>()
            && plan
                .node(child.logical)
                .downcast_ref::<logical::Filter>()
                .is_none_or(|original| original.predicate != filter.predicate)
        {
            return Ok(None);
        }
        let input = child.logical_output();
        let groups = aggregate.groups;
        let aggregates = aggregate.aggregates;
        if bound.max_groups.is_none() && bound.having_count.is_none() {
            if let Some(projection) =
                covering_grouped_distinct(plan, catalog, input, groups, aggregates)?
            {
                return Ok(Some(Self::Projection(projection)));
            }
            if let Some(values) = stored_summary(plan, catalog, input, groups, aggregates)? {
                return Ok(Some(Self::Summary(values)));
            }
        }
        let stored = session.rules().enabled(Rule::StoredAnswers);
        if stored
            && bound.max_groups.is_none()
            && let Some(records) =
                stored_host_groups(plan, catalog, input, groups, aggregates, bound.having_count)?
        {
            return Ok(Some(Self::Records(records)));
        }
        if let Some(wanted) = bound.max_groups
            && bound.top_counts.is_none()
            && bound.having_count.is_none()
            && let Some(groups) =
                stored_any_groups(plan, catalog, input, groups, aggregates, wanted)?
        {
            return Ok(Some(Self::Groups(groups, "cask any groups")));
        }
        if bound.max_groups.is_none()
            && bound.having_count.is_none()
            && let Some((top, _)) = bound.top_counts
        {
            if let Some(groups) =
                stored_value_frequencies(plan, catalog, input, groups, aggregates, top)?
            {
                return Ok(Some(Self::Groups(groups, "cask value frequencies")));
            }
            if stored
                && let Some(groups) =
                    stored_pair_frequencies(plan, catalog, input, groups, aggregates, top)?
            {
                return Ok(Some(Self::Groups(groups, "cask pair frequencies")));
            }
            if let Some(groups) =
                stored_coded_counts(plan, catalog, input, groups, aggregates, top)?
            {
                return Ok(Some(Self::Groups(groups, "cask coded counts")));
            }
        }
        Ok(None)
    }

    pub(super) fn into_segment(
        self,
        builder: &Building<'a, '_>,
        reference: NodeRef,
        aggregate: &Aggregate,
    ) -> Result<Segment<'a>> {
        let id = builder.shape.operator(reference);
        let pipeline = builder.shape.pipeline(reference);
        let watch = |detail| builder.watch(reference, id, pipeline, "Aggregate", Some(detail));
        match self {
            Self::Summary(values) => {
                let schema = summary_schema(builder.plan, aggregate.index, aggregate.aggregates)?;
                let source = Summary::new(&schema, &values)?;
                Ok(Segment::new(Arc::new(Watched::new(source, watch("stored summary"))), schema))
            }
            Self::Projection((reader, order, covered, group_type)) => {
                let schema = BoundSchema::numbered(
                    vec![
                        Field::new("group".to_string(), group_type),
                        Field::new("count".to_string(), LogicalType::BigInt),
                    ],
                    aggregate.index,
                );
                let source = ProjectionDistinct::new(reader, order, covered, schema.clone());
                Ok(Segment::new(
                    Arc::new(Watched::new(source, watch("covering grouped distinct"))),
                    schema,
                ))
            }
            Self::Records(records) => {
                let schema = aggregate.output.clone();
                let source = Frequencies::records(schema.clone(), records)?;
                Ok(Segment::new(Arc::new(Watched::new(source, watch("cask host groups"))), schema))
            }
            Self::Groups(groups, detail) => {
                let schema = aggregate.output.clone();
                let source = Frequencies::grouped(schema.clone(), groups.entries)?;
                Ok(Segment::new(Arc::new(Watched::new(source, watch(detail))), schema))
            }
        }
    }
}

/// The exact aggregate shortcuts available to one planned read. The plan and
/// resolver are borrowed together so results cannot be applied to another plan.
pub struct AggregateStatistics<'a, 'b> {
    context: BuildContext<'a, 'b>,
    plan: &'a Plan,
    physical: &'b PhysicalPlan,
    resolver: crate::scan_driver::ScopedResolver<'b, 'a>,
    answers: Vec<AggregateAnswer<'a>>,
}

impl std::fmt::Debug for AggregateStatistics<'_, '_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AggregateStatistics")
            .field("aggregates", &self.answers.len())
            .field("exact", &self.is_exact())
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
pub(crate) struct AggregateAnswer<'a> {
    pub(super) at: usize,
    pub(crate) input: Operator,
    pub(super) bound: AggregateBound,
    pub(super) answer: Option<StoredAggregate<'a>>,
}

impl AggregateAnswer<'_> {
    pub(crate) fn values(&self) -> Option<Vec<Value>> {
        match &self.answer {
            Some(StoredAggregate::Summary(values)) => Some(values.clone()),
            _ => None,
        }
    }
}

impl<'a, 'b> AggregateStatistics<'a, 'b> {
    /// Whether every storage input can be replaced with an exact stored answer.
    #[must_use]
    pub fn is_exact(&self) -> bool {
        !self.answers.is_empty() && self.answers.iter().all(|entry| entry.answer.is_some())
    }

    /// Bind the compiled scan driver to this statement's resolver and answers.
    #[must_use]
    pub fn scan_driver(&self) -> crate::VectorizedScanDriver<'_> {
        let mut driver = crate::scan_driver(self.plan, &self.resolver);
        driver.answers = &self.answers;
        driver
    }

    /// Consume the answers when selected directly or after an explicit refusal.
    ///
    /// # Errors
    /// The remaining physical operators could not be prepared.
    pub fn prepare(self, metrics: &mut brew_common::metrics::Document) -> Result<Query<'a>> {
        self.context.prepare_root(
            self.plan,
            RootMode::Planned(self.physical, self.answers),
            metrics,
        )
    }
}

impl<'a, 'b> BuildContext<'a, 'b> {
    /// Check exact aggregate metadata before choosing a backend. Only probe when
    /// every storage input is a catalog scan under an aggregate. Other plans leave
    /// metadata decisions to the selected backend.
    ///
    /// # Errors
    /// Propagates errors from the current resolver and storage metadata.
    pub fn aggregate_statistics(
        self,
        plan: &'a Plan,
        physical: &'b PhysicalPlan,
    ) -> Result<AggregateStatistics<'a, 'b>> {
        if physical.root().logical_output() != plan.root() {
            return Err(Error::internal("physical plan does not produce the query root"));
        }
        let resolver = crate::scan_driver::ScopedResolver(self.resolver);
        let mut stats =
            AggregateStatistics { context: self, plan, physical, resolver, answers: Vec::new() };
        let nodes = physical.operators();
        let mut candidates = Vec::new();
        let mut scans = 0;
        for (at, op) in nodes.iter().enumerate() {
            if op.node.inputs().is_empty() && op.node.reads_storage() {
                let Some(scan) = op.node.downcast_ref::<TableScan>() else { return Ok(stats) };
                if scan.predicate.is_some() || scan.catalog_source().is_none() {
                    return Ok(stats);
                }
                scans += 1;
            }
            if let Some(aggregate) = op.node.downcast_ref::<Aggregate>()
                && nodes[aggregate.input].node.downcast_ref::<TableScan>().is_some()
            {
                candidates.push((at, aggregate));
            }
        }
        if scans != candidates.len() {
            return Ok(stats);
        }
        for (at, aggregate) in candidates {
            // COUNT(DISTINCT column) can be rewritten into a grouping followed
            // by a scalar count. Its answer belongs to the outer aggregate,
            // never to the scan feeding the grouping.
            let (at, aggregate) = if plan.expr_list(aggregate.aggregates).is_empty()
                && plan.expr_list(aggregate.groups).len() == 1
                && let Some((parent, op)) = consumer(nodes, at)
                && let Some(count) = op.node.downcast_ref::<Aggregate>()
                && plan.expr_list(count.groups).is_empty()
            {
                (parent, count)
            } else {
                (at, aggregate)
            };
            let child = &nodes[aggregate.input];
            let bound = aggregate_bound(plan, nodes, at);
            let answer = StoredAggregate::lookup(
                plan,
                stats.context.resolver,
                stats.context.execution.session,
                nodes,
                aggregate,
                bound,
            )?;
            stats.answers.push(AggregateAnswer { at, input: child.clone(), bound, answer });
        }
        Ok(stats)
    }
}

/// Derive bounds from the physical consumer, both for a metadata lookup and
/// when the regular aggregate is prepared. Only projections can intervene
/// between an aggregate and a TopN ranking its counts.
pub(super) fn aggregate_bound(plan: &Plan, nodes: &[Operator], at: usize) -> AggregateBound {
    use brew_physical_planner::{Filter, Limit, Project, TopN};
    let mut bound = AggregateBound::default();
    let reference = nodes[at].logical;
    let mut input = at;
    while let Some((index, parent)) = consumer(nodes, input) {
        if parent.node.inputs() != [input] {
            break;
        }
        if parent.node.downcast_ref::<Project>().is_some() {
            input = index;
            continue;
        }
        if let Some(top) = parent.node.downcast_ref::<TopN>()
            && let Some(keys) = top.logical_keys(plan)
            && let Some((aggregate, call)) =
                count_top_aggregate(plan, nodes[input].logical_output(), keys)
            && aggregate == reference
            && let Ok(rows) = usize::try_from(top.count.saturating_add(top.offset))
        {
            bound.top_counts = Some((rows, call));
        } else if input == at {
            if let Some(limit) = parent.node.downcast_ref::<Limit>() {
                bound.max_groups = limit.group_bound();
            }
            if let Some(filter) = parent.node.downcast_ref::<Filter>()
                && plan.node(parent.logical).is::<logical::Filter>()
            {
                if let Some((_, call, minimum)) =
                    count_having_aggregate(plan, reference, filter.predicate)
                {
                    bound.having_count = Some((call, minimum));
                } else if let Some((_, call, minimum)) =
                    total_having_aggregate(plan, reference, filter.predicate)
                {
                    bound.having_total = Some((call, minimum));
                }
            }
        }
        break;
    }
    bound
}
