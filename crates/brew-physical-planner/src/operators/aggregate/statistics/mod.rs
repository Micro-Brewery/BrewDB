//! Exact aggregate statistics and storage access decisions for one execution.
//! A missing statistic is remembered so refusal cannot trigger a second probe.
mod bounds;
mod frequencies;
mod summary;

use crate::operators::{AggregateBound, stored_column, whole_table};
use crate::{Aggregate, Operator, PhysicalNodeId, PhysicalPlan, TableScan, TableScanSource};
use bounds::aggregate_bound;
use brew_common::{Error, LogicalType, Result, Rule, Session, Value};
use brew_logical_planner::{self as logical, AggregateExpr, ColumnExpr, NodeRef, Plan, Slice};
use brew_storage::{RowAccess, TableResolver};
use frequencies::{
    stored_any_groups, stored_coded_counts, stored_host_groups, stored_pair_frequencies,
    stored_value_frequencies,
};
use std::sync::Arc;
use summary::stored_summary;
pub use summary::{count_scan_bound, summarized};

type GroupCounts = Vec<(Vec<Value>, u64)>;
type GroupedDistinctIndex<'a> =
    (&'a dyn brew_storage::persisted::ColumnarSnapshot, usize, usize, LogicalType);

/// A native row-preserving projection usable for a bound grouped distinct aggregate.
///
/// The lookup uses column bindings and the current table generation. SQL spelling, aliases,
/// ordering, and limits do not enter the decision. Unsupported plans keep the regular aggregate.
fn covering_grouped_distinct<'a>(
    plan: &Plan,
    catalog: &dyn TableResolver<'a>,
    input: NodeRef,
    groups: Slice,
    aggregates: Slice,
) -> Result<Option<GroupedDistinctIndex<'a>>> {
    let Some((table, index, columns)) = whole_table(plan, catalog, input)? else {
        return Ok(None);
    };
    let [group] = plan.expr_list(groups) else { return Ok(None) };
    let Some(&ColumnExpr { binding: group_binding }) = plan.expr_as::<ColumnExpr>(*group) else {
        return Ok(None);
    };
    let [aggregate] = plan.expr_list(aggregates) else { return Ok(None) };
    let Some(&AggregateExpr { name, args, distinct: true, filter: None }) =
        plan.expr_as::<AggregateExpr>(*aggregate)
    else {
        return Ok(None);
    };
    if plan.string(name) != "count" {
        return Ok(None);
    }
    let [argument] = plan.expr_list(args) else { return Ok(None) };
    let Some(&ColumnExpr { binding: order_binding }) = plan.expr_as::<ColumnExpr>(*argument) else {
        return Ok(None);
    };
    let (Some(group_column), Some(order_column)) = (
        stored_column(plan, table, index, columns, group_binding),
        stored_column(plan, table, index, columns, order_binding),
    ) else {
        return Ok(None);
    };
    let group_type = plan.expr_type(*group).clone();
    if !matches!(group_type, LogicalType::TinyInt | LogicalType::SmallInt | LogicalType::Integer) {
        return Ok(None);
    }
    let Some(reader) = catalog.row_access(table).and_then(RowAccess::stored) else {
        return Ok(None);
    };
    if !reader.has_run_projection(order_column, group_column)? {
        return Ok(None);
    }
    Ok(Some((reader, order_column, group_column, group_type)))
}

// A physical rewrite can change the predicate or aggregate expressions without
// changing the logical arena from which stored proofs are derived.
fn eligible_input(plan: &Plan, child: &Operator) -> bool {
    if !child.has_origin(plan) {
        return false;
    }
    let Some(scan) = child.node.downcast_ref::<TableScan>() else { return true };
    if scan.predicate.as_ref().is_some_and(|p| !p.is_original(plan)) {
        return false;
    }
    !matches!(&scan.source, TableScanSource::Catalog { request: Some(request), .. }
        if request.limit.is_some() || (scan.predicate.is_none() && !request.filters.is_empty()))
}

fn eligible_aggregate_input(plan: &Plan, nodes: &[Operator], aggregate: &Aggregate) -> bool {
    let child = &nodes[aggregate.input];
    if !eligible_input(plan, child) {
        return false;
    }
    if let Some(grouping) = child.node.downcast_ref::<Aggregate>() {
        return grouping.can_use_logical_statistics(plan)
            && eligible_input(plan, &nodes[grouping.input]);
    }
    if let Some(filter) = child.node.downcast_ref::<crate::Filter>() {
        return eligible_input(plan, &nodes[filter.input])
            && plan
                .node(child.logical)
                .downcast_ref::<logical::Filter>()
                .is_some_and(|original| original.predicate == filter.predicate);
    }
    true
}

fn consumer(nodes: &[Operator], input: usize) -> Option<(usize, &Operator)> {
    nodes.iter().enumerate().skip(input + 1).find(|(_, op)| op.node.inputs().contains(&input))
}

impl Aggregate {
    /// Only admit a grouped breaker when lookup cannot replace its input.
    /// Scalar summaries and covering distinct projections need no consumer
    /// bound. Every grouped synopsis below needs a limit, TopN or HAVING.
    pub(crate) fn requires_grouped_input(
        &self,
        plan: &Plan,
        nodes: &[Operator],
        at: usize,
    ) -> bool {
        if self.groups.len == 0 {
            return false;
        }
        if !nodes[at].has_origin(plan) || !self.can_use_logical_statistics(plan) {
            return true;
        }
        if let [call] = plan.expr_list(self.aggregates)
            && plan.expr_as::<AggregateExpr>(*call).is_some_and(|call| call.distinct)
        {
            return false;
        }
        let bound = aggregate_bound(plan, nodes, at);
        bound.max_groups.is_none() && bound.top_counts.is_none() && bound.having_count.is_none()
    }
}

/// A stored result for a particular physical aggregate, before any source is opened.
#[derive(Debug)]
pub enum StoredAggregate<'a> {
    /// One scalar row in aggregate call order.
    Summary(Vec<Value>),
    /// A covering projection that can stream grouped distinct counts.
    Projection(GroupedDistinctIndex<'a>),
    /// Complete grouped records from a host synopsis.
    Records(Vec<Vec<Value>>),
    /// Complete group counts and their source for profiling.
    Groups(GroupCounts, &'static str),
}

impl<'a> StoredAggregate<'a> {
    fn lookup(
        plan: &Plan,
        catalog: &dyn TableResolver<'a>,
        session: &Session,
        nodes: &[Operator],
        aggregate: &Aggregate,
        bound: AggregateBound,
    ) -> Result<Option<Self>> {
        if !eligible_aggregate_input(plan, nodes, aggregate) {
            return Ok(None);
        }
        let child = &nodes[aggregate.input];
        let input = child.logical_output();
        let groups = aggregate.groups;
        // Counting sparse rows may evaluate the grouping expressions. Volatile
        // keys must run only in the selected execution pipeline.
        if plan.expr_list(groups).iter().any(|&key| logical::optimizer::volatile(plan, key)) {
            return Ok(None);
        }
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
}

/// Results of probing eligible aggregates in one statement view. Never cache
/// these with a prepared plan. Even a miss is specific to this execution.
#[derive(Debug, Default)]
pub struct AggregateStatistics<'a> {
    entries: Vec<AggregateStatisticsEntry<'a>>,
    exact: bool,
}

#[derive(Debug)]
struct AggregateStatisticsEntry<'a> {
    aggregate: PhysicalNodeId,
    input: PhysicalNodeId,
    bound: AggregateBound,
    stored: Option<StoredAggregate<'a>>,
}

fn same_operator(left: &Operator, right: &Operator) -> bool {
    left.logical == right.logical && Arc::ptr_eq(&left.node, &right.node)
}

impl<'a> AggregateStatistics<'a> {
    /// Whether every storage input has a proven replacement.
    #[must_use]
    pub fn is_exact(&self) -> bool {
        self.exact
    }

    /// Get scalar values for this scan occurrence. Only consult the fallback
    /// for unprobed scans. A known miss or grouped input needs regular rows.
    ///
    /// # Errors
    /// Propagates errors from the fallback metadata lookup.
    pub fn summary_for_scan(
        &self,
        scan: PhysicalNodeId,
        fallback: impl FnOnce() -> Result<Option<Vec<Value>>>,
    ) -> Result<Option<Vec<Value>>> {
        let Some(entry) = self.entries.iter().find(|entry| entry.input == scan) else {
            return fallback();
        };
        Ok(match &entry.stored {
            Some(StoredAggregate::Summary(values)) => Some(values.clone()),
            _ => None,
        })
    }

    /// Consume a probe, including a remembered miss, for this physical operator.
    pub fn take(
        &mut self,
        operator: PhysicalNodeId,
    ) -> Option<(AggregateBound, Option<StoredAggregate<'a>>)> {
        let index = self.entries.iter().position(|entry| entry.aggregate == operator)?;
        let entry = self.entries.swap_remove(index);
        Some((entry.bound, entry.stored))
    }
}

impl PhysicalPlan {
    /// Look up a scalar summary lazily for a compiled scan that was not probed
    /// before compilation. Only the physical consumer can authorize the shortcut.
    ///
    /// # Errors
    /// Returns the original storage metadata error.
    pub fn scalar_summary_for_scan(
        &self,
        plan: &Plan,
        catalog: &dyn TableResolver<'_>,
        scan: &Operator,
    ) -> Result<Option<Vec<Value>>> {
        let nodes = self.operators();
        // The legacy driver hands us an Arc rather than an occurrence ID.
        // A shared description alone cannot choose between two consumers.
        let mut matches = nodes.iter().enumerate().filter(|(_, op)| same_operator(op, scan));
        let Some((index, _)) = matches.next() else { return Ok(None) };
        if matches.next().is_some() {
            return Ok(None);
        }
        let Some((parent, op)) = consumer(nodes, index) else { return Ok(None) };
        let op = if op.node.downcast_ref::<crate::Filter>().is_some() {
            let Some((_, aggregate)) = consumer(nodes, parent) else { return Ok(None) };
            aggregate
        } else {
            op
        };
        if !op.has_origin(plan) {
            return Ok(None);
        }
        let Some(aggregate) = op.node.downcast_ref::<Aggregate>() else { return Ok(None) };
        if !aggregate.can_use_logical_statistics(plan)
            || !eligible_aggregate_input(plan, nodes, aggregate)
        {
            return Ok(None);
        }
        stored_summary(
            plan,
            catalog,
            nodes[aggregate.input].logical_output(),
            aggregate.groups,
            aggregate.aggregates,
        )
    }

    /// Resolve one aggregate while preparing the selected backend. This also
    /// handles plans that have no reason to probe before backend selection.
    ///
    /// # Errors
    /// Reports invalid operator indices and storage errors.
    pub fn resolve_aggregate<'a>(
        &self,
        plan: &Plan,
        catalog: &dyn TableResolver<'a>,
        session: &Session,
        id: PhysicalNodeId,
    ) -> Result<(AggregateBound, Option<StoredAggregate<'a>>)> {
        let nodes = self.operators();
        let op = self.operator(id)?;
        let aggregate = op
            .node
            .downcast_ref::<Aggregate>()
            .ok_or_else(|| Error::internal("expected a physical aggregate"))?;
        if !op.has_origin(plan) || !aggregate.can_use_logical_statistics(plan) {
            return Ok((AggregateBound::default(), None));
        }
        let bound = aggregate_bound(plan, nodes, id.index);
        let stored = StoredAggregate::lookup(plan, catalog, session, nodes, aggregate, bound)?;
        Ok((bound, stored))
    }

    /// Before compilation, probe only plans with an aggregate over every
    /// storage input. Other plans use the selected backend's normal preparation.
    ///
    /// # Errors
    /// Returns a root mismatch or the original error from a storage probe.
    pub fn aggregate_statistics<'a>(
        &self,
        plan: &Plan,
        catalog: &dyn TableResolver<'a>,
        session: &Session,
    ) -> Result<AggregateStatistics<'a>> {
        if self.root().logical_output() != plan.root() {
            return Err(Error::internal("physical plan does not produce the query root"));
        }
        let mut stats = AggregateStatistics::default();
        let nodes = self.operators();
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
            let id = self.node_id(at);
            let (bound, stored) = self.resolve_aggregate(plan, catalog, session, id)?;
            stats.entries.push(AggregateStatisticsEntry {
                aggregate: id,
                input: self.node_id(aggregate.input),
                bound,
                stored,
            });
        }
        stats.exact =
            !stats.entries.is_empty() && stats.entries.iter().all(|entry| entry.stored.is_some());
        Ok(stats)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use brew_storage::engine::TableStorage;

    #[derive(Debug)]
    struct NoTables;

    impl<'a> TableResolver<'a> for NoTables {
        fn resolve_table(&self, _: &str, _: &str, _: &str) -> Result<&'a dyn TableStorage> {
            panic!("an ineligible aggregate must not probe storage");
        }

        fn share(&self) -> Arc<dyn TableResolver<'a> + 'a> {
            Arc::new(Self)
        }
    }

    #[test]
    fn rewritten_groups_do_not_inherit_the_count_bound_or_probe_storage() {
        let mut plan = Plan::parse(
            "TopN 1 offset 0 [#1.1::BIGINT DESC NULLS LAST]\n  Aggregate #1 groups=[#0.0::INTEGER] aggregates=[count_star()::BIGINT]\n    TableScan memory.main.t AS t #0 [x::INTEGER, y::INTEGER]",
        ).unwrap();
        let key = plan.add_expression(
            ColumnExpr::new(logical::ColumnBinding::new(0, 1)),
            LogicalType::Integer,
        );
        let original = crate::plan_physical(&plan, plan.root()).unwrap();
        let changed = original
            .rewrite(&plan, &mut |node, ctx| {
                if node.downcast_ref::<Aggregate>().is_some() {
                    node.with_new_expressions(&[key, node.expressions()[1]], ctx)
                } else {
                    node.with_new_expressions(node.expressions(), ctx)
                }
            })
            .unwrap();
        assert!(!original.preserve_columns());
        assert!(changed.has_rewritten_aggregates() && changed.preserve_columns());
        assert!(!changed.has_rewritten_joins());
        assert!(original.execution_topology_with_joins(&plan, false).unwrap().0.is_none());
        let graph = changed.execution_topology_with_joins(&plan, false).unwrap().0.unwrap();
        assert_eq!(graph.dependencies(), &[vec![1], vec![2], vec![]]);
        assert!(graph.stage(original.root_id()).is_err());
        let mut statistics =
            changed.aggregate_statistics(&plan, &NoTables, &Session::new()).unwrap();
        assert!(!statistics.is_exact());
        let (bound, stored) =
            statistics.take(changed.input_id(changed.root_id(), 0).unwrap()).unwrap();
        assert!(stored.is_none());
        assert_eq!(bound.top_counts, None);
        assert_eq!(aggregate_bound(&plan, original.operators(), 1).top_counts, Some((1, 0)));
    }

    #[test]
    fn volatile_group_keys_do_not_use_a_frequency_synopsis() {
        let plan = Plan::parse(
            "Limit 1 offset 0\n  Aggregate #1 groups=[#0.0::INTEGER, random()::DOUBLE] aggregates=[count_star()::BIGINT]\n    TableScan memory.main.t AS t #0 [x::INTEGER]",
        ).unwrap();
        let physical = crate::plan_physical(&plan, plan.root()).unwrap();
        let mut statistics =
            physical.aggregate_statistics(&plan, &NoTables, &Session::new()).unwrap();
        assert!(!statistics.is_exact());
        let aggregate = physical.input_id(physical.root_id(), 0).unwrap();
        let (bound, stored) = statistics.take(aggregate).unwrap();
        assert_eq!(bound.max_groups, Some(1));
        assert!(stored.is_none());
    }
}
