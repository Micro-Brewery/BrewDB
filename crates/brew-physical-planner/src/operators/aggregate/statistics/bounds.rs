//! Consumer bounds for grouped aggregation.
use super::consumer;
use crate::Operator;
use crate::operators::AggregateBound;
use brew_common::{LogicalType, Value};
use brew_logical_planner::{
    self as logical, AggregateExpr, ColumnExpr, CompareExpr, CompareOp, ConstantExpr, ExprRef,
    NodeRef, Plan, Slice,
};

/// The aggregate under a TopN whose only key is a COUNT result descending, and which call that is.
///
/// Keeping the local prefix from every radix partition is sufficient for the global prefix: a
/// group excluded behind `k` groups in its own partition cannot enter the first `k` overall. The
/// regular TopN remains in the plan and settles the small union, so this only reduces aggregate
/// output and does not replace ordering semantics.
///
/// The call index comes back because an aggregate that is not one of the counting shapes holds one
/// accumulator per call, and the one to rank the groups by is whichever of them the TopN sorts on.
fn count_top_aggregate(plan: &Plan, input: NodeRef, keys: Slice) -> Option<(NodeRef, usize)> {
    let [key] = plan.sort_key_list(keys) else { return None };
    if !key.descending {
        return None;
    }
    let &ColumnExpr { binding: ordered } = plan.expr_as::<ColumnExpr>(key.expr)?;
    let mut aggregate = input;
    let mut output = ordered;
    'count_top_aggregate_loop: loop {
        {
            let matched_relation = plan.node(aggregate);

            if let Some(logical::Project { input, index, exprs, .. }) =
                matched_relation.downcast_ref::<logical::Project>().copied()
                && (output.table == index)
            {
                {
                    let projected = *plan.expr_list(exprs).get(output.column as usize)?;
                    let &ColumnExpr { binding: next } = plan.expr_as::<ColumnExpr>(projected)?;
                    output = next;
                    aggregate = input;
                }
            } else if let Some(logical::Aggregate { index, .. }) =
                matched_relation.downcast_ref::<logical::Aggregate>().copied()
                && (output.table == index)
            {
                break 'count_top_aggregate_loop;
            } else {
                return None;
            }
        }
    }
    let logical::Aggregate { index, groups, aggregates, .. } =
        (plan.node(aggregate)).downcast_ref::<logical::Aggregate>().copied()?;
    if output.table != index {
        return None;
    }
    let call = (output.column as usize).checked_sub(plan.expr_list(groups).len())?;
    let aggregate_call = *plan.expr_list(aggregates).get(call)?;
    let &AggregateExpr { name, args, distinct, filter } =
        plan.expr_as::<AggregateExpr>(aggregate_call)?;
    let count_star = plan.string(name) == "count_star"
        && plan.expr_list(args).is_empty()
        && !distinct
        && filter.is_none();
    let distinct_count = plan.string(name) == "count"
        && plan.expr_list(args).len() == 1
        && distinct
        && filter.is_none();
    (count_star || distinct_count).then_some((aggregate, call))
}

/// A direct aggregate under `input` and the COUNT(*) call constrained by a simple lower bound.
///
/// The Filter remains in the pipeline and checks the predicate again. Recognizing only this narrow
/// shape therefore changes how many aggregate rows are materialized and not which rows are valid.
fn count_having_aggregate(
    plan: &Plan,
    input: NodeRef,
    predicate: ExprRef,
) -> Option<(NodeRef, usize, i64)> {
    let logical::Aggregate { index, groups, aggregates, .. } =
        (plan.node(input)).downcast_ref::<logical::Aggregate>().copied()?;
    let &CompareExpr { op, left, right } = plan.expr_as::<CompareExpr>(predicate)?;
    let &ColumnExpr { binding: column } = plan.expr_as::<ColumnExpr>(left)?;
    let &ConstantExpr { value } = plan.expr_as::<ConstantExpr>(right)?;
    let Value::BigInt(value) = *plan.value(value) else { return None };
    if column.table != index {
        return None;
    }
    let call = (column.column as usize).checked_sub(plan.expr_list(groups).len())?;
    let aggregate = *plan.expr_list(aggregates).get(call)?;
    let &AggregateExpr { name, args, distinct, filter } =
        plan.expr_as::<AggregateExpr>(aggregate)?;
    if plan.string(name) != "count_star"
        || !plan.expr_list(args).is_empty()
        || distinct
        || filter.is_some()
    {
        return None;
    }
    let minimum = match op {
        CompareOp::Greater => value.checked_add(1)?,
        CompareOp::GreaterOrEqual => value,
        _ => return None,
    };
    Some((input, call, minimum))
}

/// A direct aggregate under `input`, and the call and least raw answer a group needs to pass
/// `predicate`, when that is a call compared with a constant from above.
///
/// The raw answer is the integer the call's answer is made of, so the constant has to be in the
/// same terms: an integer for an integer answer and a decimal at the answer's scale for a decimal
/// one. A strict bound is one more than the constant. Anything else is not recognized, and the
/// Filter stays in the pipeline either way, so this only decides how many groups are made.
fn total_having_aggregate(
    plan: &Plan,
    input: NodeRef,
    predicate: ExprRef,
) -> Option<(NodeRef, usize, i128)> {
    let logical::Aggregate { index, groups, aggregates, .. } =
        (plan.node(input)).downcast_ref::<logical::Aggregate>().copied()?;
    let &CompareExpr { op, left, right } = plan.expr_as::<CompareExpr>(predicate)?;
    let &ColumnExpr { binding: column } = plan.expr_as::<ColumnExpr>(left)?;
    let &ConstantExpr { value } = plan.expr_as::<ConstantExpr>(right)?;
    if column.table != index {
        return None;
    }
    let call = (column.column as usize).checked_sub(plan.expr_list(groups).len())?;
    let aggregate = *plan.expr_list(aggregates).get(call)?;
    let raw = match (plan.expr_type(aggregate), plan.value(value)) {
        (LogicalType::Decimal { scale, .. }, Value::Decimal { unscaled, scale: at, .. })
            if scale == at =>
        {
            *unscaled
        }
        (LogicalType::BigInt | LogicalType::HugeInt, Value::BigInt(value)) => i128::from(*value),
        (LogicalType::BigInt | LogicalType::HugeInt, Value::HugeInt(value)) => *value,
        _ => return None,
    };
    let minimum = match op {
        CompareOp::Greater => raw.checked_add(1)?,
        CompareOp::GreaterOrEqual => raw,
        _ => return None,
    };
    Some((input, call, minimum))
}

/// Derive bounds from the physical consumer, both for a metadata lookup and
/// when the regular aggregate is prepared. Only projections can intervene
/// between an aggregate and a TopN ranking its counts.
pub(super) fn aggregate_bound(plan: &Plan, nodes: &[Operator], at: usize) -> AggregateBound {
    use crate::{Filter, Limit, Project, TopN};
    let mut bound = AggregateBound::default();
    let reference = nodes[at].logical;
    let mut input = at;
    while let Some((index, parent)) = consumer(nodes, input) {
        if !parent.has_origin(plan) || parent.node.inputs() != [input] {
            break;
        }
        if let Some(project) = parent.node.downcast_ref::<Project>() {
            // count_top_aggregate follows logical projections. A rewrite may
            // have moved the count to a different column.
            if !plan
                .node(parent.logical)
                .downcast_ref::<logical::Project>()
                .is_some_and(|original| plan.expr_list(original.exprs) == project.exprs)
            {
                break;
            }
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

#[cfg(test)]
mod tests {
    use super::*;
    fn plan(direction: &str) -> Plan {
        Plan::parse(&format!(
            "TopN 10 offset 0 [#2.2::BIGINT {direction} NULLS LAST]\n  \
             Project #2 [#1.0::BIGINT AS WatchID, #1.1::INTEGER AS ClientIP, #1.2::BIGINT AS c]\n    \
             Aggregate #1 groups=[#0.0::BIGINT, #0.1::INTEGER] \
             aggregates=[count_star()::BIGINT]\n      \
             Values #0 [WatchID::BIGINT, ClientIP::INTEGER] rows=[]"
        ))
        .expect("a grouped count plan")
    }

    #[test]
    fn a_rewritten_projection_cannot_rank_groups_by_the_previous_count_column() {
        let plan = plan("DESC");
        let physical = crate::plan_physical(&plan, plan.root()).unwrap();
        let rewritten = physical
            .rewrite(&plan, &mut |node, ctx| {
                let mut roots = node.expressions().to_vec();
                if node.downcast_ref::<crate::Project>().is_some() {
                    roots.swap(0, 2);
                }
                node.with_new_expressions(&roots, ctx)
            })
            .unwrap();
        let at = physical
            .operators()
            .iter()
            .position(|op| op.node.downcast_ref::<crate::Aggregate>().is_some())
            .unwrap();
        assert_eq!(aggregate_bound(&plan, physical.operators(), at).top_counts, Some((10, 0)));
        assert_eq!(aggregate_bound(&plan, rewritten.operators(), at).top_counts, None);
    }

    #[test]
    fn count_descending_topn_marks_its_aggregate() {
        let plan = plan("DESC");
        let Some(logical::TopN { input, keys, .. }) =
            (plan.node(plan.root())).downcast_ref::<logical::TopN>().copied()
        else {
            panic!("the root is a TopN")
        };
        let (aggregate, call) = count_top_aggregate(&plan, input, keys).expect("the grouped count");
        assert!({ (plan.node(aggregate)).is::<logical::Aggregate>() });
        assert_eq!(call, 0, "the count is the only call");
    }

    #[test]
    fn count_descending_topn_crosses_several_passthrough_projects() {
        let plan = Plan::parse(
            "TopN 10 offset 0 [#3.1::BIGINT DESC NULLS LAST]\n  \
             Project #3 [#2.0::INTEGER AS ClientIP, #2.1::BIGINT AS c]\n    \
             Project #2 [#1.0::INTEGER AS column0, #1.1::BIGINT AS column1]\n      \
             Aggregate #1 groups=[#0.0::INTEGER] aggregates=[count_star()::BIGINT]\n        \
             Values #0 [ClientIP::INTEGER] rows=[]",
        )
        .expect("a grouped count under two projects");
        let Some(logical::TopN { input, keys, .. }) =
            (plan.node(plan.root())).downcast_ref::<logical::TopN>().copied()
        else {
            panic!("the root is a TopN")
        };
        let (aggregate, call) = count_top_aggregate(&plan, input, keys).expect("the grouped count");
        assert!({ (plan.node(aggregate)).is::<logical::Aggregate>() });
        assert_eq!(call, 0, "the count is the only call");
    }

    #[test]
    fn count_ascending_cannot_discard_large_counts() {
        let plan = plan("ASC");
        let Some(logical::TopN { input, keys, .. }) =
            (plan.node(plan.root())).downcast_ref::<logical::TopN>().copied()
        else {
            panic!("the root is a TopN")
        };
        assert!(count_top_aggregate(&plan, input, keys).is_none());
    }

    #[test]
    fn distinct_count_descending_topn_marks_its_aggregate() {
        let plan = Plan::parse(
            "TopN 10 offset 0 [#1.1::BIGINT DESC NULLS LAST]\n  \
             Aggregate #1 groups=[#0.0::VARCHAR] \
             aggregates=[count(DISTINCT #0.1::BIGINT)::BIGINT]\n    \
             Values #0 [SearchPhrase::VARCHAR, UserID::BIGINT] rows=[]",
        )
        .expect("a grouped distinct count plan");
        let Some(logical::TopN { input, keys, .. }) =
            (plan.node(plan.root())).downcast_ref::<logical::TopN>().copied()
        else {
            panic!("the root is a TopN")
        };
        let (aggregate, call) =
            count_top_aggregate(&plan, input, keys).expect("the distinct count");
        assert!({ (plan.node(aggregate)).is::<logical::Aggregate>() });
        assert_eq!(call, 0, "the distinct count is the only call");
    }

    #[test]
    fn count_descending_topn_finds_a_later_aggregate_call() {
        let plan = Plan::parse(
            "TopN 10 offset 0 [#1.2::BIGINT DESC NULLS LAST]\n  \
             Aggregate #1 groups=[#0.0::INTEGER] \
             aggregates=[sum(#0.1::SMALLINT)::HUGEINT, count_star()::BIGINT, avg(#0.2::SMALLINT)::DOUBLE, count(DISTINCT #0.3::BIGINT)::BIGINT]\n    \
             Values #0 [RegionID::INTEGER, AdvEngineID::SMALLINT, ResolutionWidth::SMALLINT, UserID::BIGINT] rows=[]",
        )
        .expect("a mixed aggregate plan");
        let Some(logical::TopN { input, keys, .. }) =
            (plan.node(plan.root())).downcast_ref::<logical::TopN>().copied()
        else {
            panic!("the root is a TopN")
        };
        let (aggregate, call) = count_top_aggregate(&plan, input, keys).expect("the grouped count");
        assert!({ (plan.node(aggregate)).is::<logical::Aggregate>() });
        assert_eq!(call, 1, "the count is the second of the four calls");
    }

    #[test]
    fn a_count_having_lower_bound_marks_the_count_call() {
        let plan = Plan::parse(
            "Filter (#1.2::BIGINT > 100::BIGINT)::BOOLEAN\n  \
             Aggregate #1 groups=[#0.0::BIGINT] \
             aggregates=[avg(#0.1::BIGINT)::DOUBLE, count_star()::BIGINT]\n    \
             Values #0 [key::BIGINT, value::BIGINT] rows=[]",
        )
        .expect("an aggregate with a HAVING filter");
        let Some(logical::Filter { input, predicate }) =
            (plan.node(plan.root())).downcast_ref::<logical::Filter>().copied()
        else {
            panic!("the root is a Filter")
        };
        let (aggregate, call, minimum) =
            count_having_aggregate(&plan, input, predicate).expect("the count bound");
        assert_eq!(aggregate, input);
        assert_eq!((call, minimum), (1, 101));
    }

    #[test]
    fn an_upper_count_having_bound_cannot_drop_aggregate_output() {
        let mut plan = Plan::parse(
            "Filter (#1.1::BIGINT > 100::BIGINT)::BOOLEAN\n  \
             Aggregate #1 groups=[#0.0::BIGINT] aggregates=[count_star()::BIGINT]\n    \
             Values #0 [key::BIGINT] rows=[]",
        )
        .expect("an aggregate with a HAVING filter");
        let Some(logical::Filter { input, predicate }) =
            (plan.node(plan.root())).downcast_ref::<logical::Filter>().copied()
        else {
            panic!("the root is a Filter")
        };
        let Some(&CompareExpr { left, right, .. }) = plan.expr_as::<CompareExpr>(predicate) else {
            panic!("the predicate is a comparison")
        };
        let less = plan
            .add_expression(CompareExpr { op: CompareOp::Less, left, right }, LogicalType::Boolean);
        assert!(count_having_aggregate(&plan, input, less).is_none());
    }
}
