//! Giving a scan the keys of a join it sits below but that no runtime filter can reach.
//!
//! A hash join hands its build side's keys to the scan under its driving side once that side is in,
//! which is `brew_exec`'s `sideways`. The walk down to the scan goes through filters, projections
//! and the driving side of each inner join on the way, because those are where a row the join above
//! would drop can be dropped earlier. A scan on the gathered side of a join further down is out of
//! its reach, and that is where a join on more than one key often puts one of its tables.
//!
//! TPC-H q05 is the case. The last join matches the lineitem rows that came through customer and
//! orders against the suppliers of Asia on two columns, `l_suppkey = s_suppkey` and `c_nationkey =
//! s_nationkey`. The first reaches the lineitem scan, which is the driving side all the way down.
//! The second is about customer, and customer is the gathered side of its join with orders, so all
//! 150,000 customers went into that join where the 30,000 in Asia would have done, and the orders
//! and then the lineitem rows of the other four regions were matched, carried and gathered before
//! the last join threw them away.
//!
//! What this pass writes is the fact the join was going to apply, applied at the scan. Over the
//! customer scan goes a semi join against a copy of the supplier side, on the same columns, so the
//! scan keeps the customers whose nation has a supplier in Asia. The semi join is a hash join like
//! any other and hands its own keys to the scan it drives, so what the scan reads is a test of five
//! nation keys per row.
//!
//! The same join leaves a second gap the other way round. A runtime filter only ever goes down the
//! driving side, so the scan under the gathered side is never reached by one, and in q05 that scan
//! is supplier. Once the join order takes the equivalence class of the nation keys into account,
//! the second equality reads `s_nationkey = n_nationkey`, with nation joined to region under the
//! filter on Asia on the driving side. All 10,000 suppliers went into the hash table where the
//! 2,003 of Asia would have done, and the key bitmap that table hands the lineitem scan held five
//! times the keys it needed. So the pass tries each equality both ways, and over the supplier scan
//! goes a semi join against a copy of the nation and region join, on the same columns. The scan
//! under the driving side is tried first, and the gathered side only when the driving side does not
//! take one.
//!
//! # Why it is the same query
//!
//! The join is an inner join, so a row with no match on the other side is not in the answer. The
//! path from the join down to the scan is inner joins, the left side of semi joins, filters, and
//! projections that pass the column through, and none of them changes the column's value or adds a
//! row that was not built from a scan row. So a scan row whose key the other side does not hold
//! only ever reaches the join in rows carrying that key, and every one of them is dropped there.
//! Dropping it at the scan is the same answer. The other way round swaps the two sides and nothing
//! else: the scan is under the gathered side, the copy is of a part of the driving side, and the
//! join drops a gathered row whose key no driving row holds just the same. A null key matches
//! nothing under `=` at either place. The copy is the same relation as the original only if reading
//! it twice reads the same rows, so a side with anything volatile in it is refused.
//!
//! # What it refuses
//!
//! A key the runtime filter already reaches, because that filter is the same fact for the price of
//! a pass over the build side's keys, where this pays for a second copy of the side. That is the
//! first equality of q05, and every join whose two sides are one key each.
//!
//! A side that restricts nothing, since its keys are every key the scan has. That is the same test
//! [`crate::optimizer::keys`] makes, and it is structural rather than a number.
//!
//! A copy that costs more than it can save. The copy scans its tables again, so the rows those
//! tables hold together have to be a tenth of the rows the scan reads or less. That is a bound on
//! the work rather than on what it removes, because the rows a join between two filtered dimension
//! tables keeps are a number the estimates do not know well. The side the scan is under has to
//! produce ten times the copy's rows as well, because a scan another join's runtime filter already
//! cuts down reads about what that side produces rather than the whole table. That is q02, where
//! partsupp is the gathered side's scan and part's keys leave 3,000 of its 800,000 rows, so a copy
//! of the 10,000 suppliers would cost more than everything it could drop.
//!
//! A scan that already has a semi join over it. That is the shape this pass writes, so it is taken
//! as its own work from an earlier run, and without it the fixed sequence would write a second one.
//!
//! It runs after the build sides are chosen, because which scans the runtime filters reach depends
//! on them.

use crate::plan as logical;
use crate::plan::{
    BuildSide, ColumnBinding, ColumnExpr, CompareExpr, CompareOp, ExprRef, JoinKind, NodeRef, Plan,
};
use brew_common::Result;

use crate::optimizer::estimate::{self, Facts};
use crate::optimizer::keys::{copied, copyable, descent, renamed, scans};
use crate::optimizer::pass::{Context, Pass, top_down};
use crate::optimizer::tables::{TableSet, produced};
use crate::optimizer::walk;

/// How many times the rows the scan reads have to outnumber the rows the copy scans.
const WORTH_IT: u64 = 10;

/// Gives a scan the keys of a join above it that its runtime filters cannot bring down.
#[derive(Debug, Clone, Copy)]
pub struct JoinKeyReach;

impl Pass for JoinKeyReach {
    /// Local, since DuckDB has no runtime filter that stops where this one starts.
    fn name(&self) -> &'static str {
        "join_key_reach"
    }

    fn run(&self, plan: &mut Plan, context: &Context) -> Result<()> {
        reach(plan, context.facts());
        Ok(())
    }
}

/// Restricts a semi join's right-side scans to keys its filtered subject can ask about.
///
/// Runs before group-key pushdown, so a correlated aggregate receives the restriction too. For
/// example, a country restriction outside an IN subquery must reach its candidate relation before
/// that relation is copied into the aggregate. Only equality keys, repeatable small sources and
/// paths preserving the key are accepted; the outer semi join still checks the full condition.
#[derive(Debug, Clone, Copy)]
pub struct SemiKeyReduction;

impl Pass for SemiKeyReduction {
    fn name(&self) -> &'static str {
        "semi_key_reduction"
    }

    fn run(&self, plan: &mut Plan, context: &Context) -> Result<()> {
        reduce_semis(plan, context.facts());
        Ok(())
    }
}

fn reduce_semis(plan: &mut Plan, stats: &Facts) {
    propagate(plan, stats, semi_matched);
}

/// Writes every semi join worth writing, one at a time with the plan walked again after each, for
/// the reason [`crate::optimizer::keys::push`] gives.
pub fn reach(plan: &mut Plan, stats: &Facts) {
    propagate(plan, stats, matched);
}

fn propagate(
    plan: &mut Plan,
    stats: &Facts,
    match_node: fn(&Plan, NodeRef, &Facts) -> Option<Reach>,
) {
    for _ in 0..plan.node_count() {
        let found = top_down(plan).into_iter().find_map(|node| match_node(plan, node, stats));
        let Some(found) = found else { return };
        let Some(rebuilt) = written(plan, &found) else { return };
        let mut changed = false;
        let root = walk::restack(plan, plan.root(), &mut changed, &mut |_, here| {
            (here == found.scan).then_some(rebuilt)
        });
        if !changed {
            return;
        }
        plan.set_root(root);
    }
}

/// One semi join, worked out before anything is written.
struct Reach {
    /// The scan, or the filters right over it, that the semi join goes over.
    scan: NodeRef,
    /// The scan's key column.
    key: ColumnBinding,
    /// The relation on the other side of the join holding the keys, which is what gets copied.
    source: NodeRef,
    /// The other side's key column, read out of `source`.
    held: ExprRef,
    /// The condition the join was written with, whose types the semi join's takes.
    condition: ExprRef,
}

/// A matching row on the right of a semi join must hold a key of the left. Restricting an
/// underlying scan to those keys removes only rows that could not contribute a match. The copied
/// source scans at most a tenth of the target's rows; a whole source table is not a restriction.
fn semi_matched(plan: &Plan, node: NodeRef, stats: &Facts) -> Option<Reach> {
    let logical::Join { left, right, kind: JoinKind::Semi, conditions, .. } =
        (plan.node(node)).downcast_ref::<logical::Join>().copied()?
    else {
        return None;
    };
    let near = produced(plan, left);
    let far = produced(plan, right);
    for &condition in plan.expr_list(conditions) {
        let Some(&CompareExpr { op: CompareOp::Equal, left: one, right: other }) =
            plan.expr_as::<CompareExpr>(condition)
        else {
            continue;
        };
        if plan.expr_type(one) != plan.expr_type(other) {
            continue;
        }
        let (Some(&ColumnExpr { binding: a }), Some(&ColumnExpr { binding: b })) =
            (plan.expr_as::<ColumnExpr>(one), plan.expr_as::<ColumnExpr>(other))
        else {
            continue;
        };
        let (key, column, held) = if far.contains(a.table) && near.contains(b.table) {
            (a, b, other)
        } else if far.contains(b.table) && near.contains(a.table) {
            (b, a, one)
        } else {
            continue;
        };
        let Some((scan, key)) = subject_scan(plan, right, key) else { continue };
        let Some(reads) = estimate::rows(plan, scan, stats) else { continue };
        let wanted = TableSet::of(column.table);
        let source = descent(plan, left, &wanted).into_iter().rev().find(|&at| {
            copyable(plan, at)
                && estimate::side(plan, at, stats).is_some_and(|side| side.rows < side.base)
                && scans(plan, at, stats).is_some_and(|rows| rows.saturating_mul(WORTH_IT) <= reads)
        });
        if let Some(source) = source {
            return Some(Reach { scan, key, source, held, condition });
        }
    }
    None
}

/// Trace a right-side key through operators that preserve it. SINGLE may only be crossed on its
/// subject: a missing scalar value on the other side can be padded with NULL. A semi join already
/// testing this key is a boundary, both to preserve existing reductions and to settle on reruns.
fn subject_scan(plan: &Plan, at: NodeRef, key: ColumnBinding) -> Option<(NodeRef, ColumnBinding)> {
    // An ancestor shared with another reader would make a global scan replacement reach that
    // reader too. Check the whole path, rather than only the scan's immediate parents.
    let readers = top_down(plan)
        .into_iter()
        .map(|node| plan.node(node).inputs().filter(|&child| child == at).count())
        .sum::<usize>();
    if readers != 1 {
        return None;
    }
    {
        let matched_relation = plan.node(at);

        if let Some(logical::TableScan { index, .. }) =
            matched_relation.downcast_ref::<logical::TableScan>().copied()
        {
            (index == key.table).then_some((at, key))
        } else if let Some(logical::Filter { input, predicate }) =
            matched_relation.downcast_ref::<logical::Filter>().copied()
            && (!walk::volatile(plan, predicate))
        {
            {
                let found = subject_scan(plan, input, key)?;
                Some(if found.0 == input { (at, found.1) } else { found })
            }
        } else if let Some(logical::Project { input, index, exprs, .. }) =
            matched_relation.downcast_ref::<logical::Project>().copied()
            && (plan.expr_list(exprs).iter().all(|&expr| !walk::volatile(plan, expr)))
        {
            {
                if key.table != index {
                    return subject_scan(plan, input, key);
                }
                let &expr = plan.expr_list(exprs).get(key.column as usize)?;
                let inner = plan.expr_as::<ColumnExpr>(expr)?.binding;
                subject_scan(plan, input, inner)
            }
        } else if let Some(logical::Join { left, right, kind: JoinKind::Inner, conditions, .. }) =
            matched_relation.downcast_ref::<logical::Join>().copied()
            && (plan.expr_list(conditions).iter().all(|&expr| !walk::volatile(plan, expr)))
        {
            {
                let side = if produced(plan, left).contains(key.table) { left } else { right };
                subject_scan(plan, side, key)
            }
        } else if let Some(logical::Join { left, kind: JoinKind::Single, .. }) =
            matched_relation.downcast_ref::<logical::Join>().copied()
            && (produced(plan, left).contains(key.table))
        {
            subject_scan(plan, left, key)
        } else if let Some(logical::Join { left, kind: JoinKind::Semi, conditions, .. }) =
            matched_relation.downcast_ref::<logical::Join>().copied()
        {
            {
                let mut tested = false;
                for &condition in plan.expr_list(conditions) {
                    walk::columns(plan, condition, &mut |binding| tested |= binding == key);
                }
                if tested {
                    return None;
                }
                subject_scan(plan, left, key)
            }
        } else {
            None
        }
    }
}

/// What the join at `node` would let this pass write, or nothing.
fn matched(plan: &Plan, node: NodeRef, stats: &Facts) -> Option<Reach> {
    let logical::Join { left, right, kind: JoinKind::Inner, conditions, build } =
        (plan.node(node)).downcast_ref::<logical::Join>().copied()?
    else {
        return None;
    };
    let (driving, gathered) = match build {
        BuildSide::Right => (left, right),
        BuildSide::Left => (right, left),
    };
    let (near, far) = (produced(plan, driving), produced(plan, gathered));
    for &condition in plan.expr_list(conditions) {
        let Some(&CompareExpr { op: CompareOp::Equal, left: one, right: other }) =
            plan.expr_as::<CompareExpr>(condition)
        else {
            continue;
        };
        let (Some(&ColumnExpr { binding: was }), Some(&ColumnExpr { binding: is })) =
            (plan.expr_as::<ColumnExpr>(one), plan.expr_as::<ColumnExpr>(other))
        else {
            continue;
        };
        let ((key, keyed), (held, holding)) = if near.contains(was.table) && far.contains(is.table)
        {
            ((was, one), (is, other))
        } else if near.contains(is.table) && far.contains(was.table) {
            ((is, other), (was, one))
        } else {
            continue;
        };
        if !reached(plan, driving, key)
            && let Some(found) =
                toward(plan, stats, condition, (driving, key), (gathered, held, holding))
        {
            return Some(found);
        }
        // The other way round: the gathered side is never reached by this join's runtime filter, so
        // its scan takes the keys the driving side holds whenever they are a short list.
        if let Some(found) = toward(plan, stats, condition, (gathered, held), (driving, key, keyed))
        {
            return Some(found);
        }
    }
    None
}

/// The semi join over the scan of `key` under `side`, against a copy of the part of `other` that
/// holds `held`, or nothing when no part of it restricts the keys for less than it costs.
fn toward(
    plan: &Plan,
    stats: &Facts,
    condition: ExprRef,
    (side, key): (NodeRef, ColumnBinding),
    (other, column, held): (NodeRef, ColumnBinding, ExprRef),
) -> Option<Reach> {
    let (scan, key) = scanned(plan, side, key)?;
    let reads = estimate::rows(plan, scan, stats)?.min(estimate::rows(plan, side, stats)?);
    let wanted = TableSet::of(column.table);
    let source = descent(plan, other, &wanted).into_iter().rev().find(|&at| {
        copyable(plan, at)
            && estimate::side(plan, at, stats).is_some_and(|side| side.rows < side.base)
            && scans(plan, at, stats).is_some_and(|rows| rows.saturating_mul(WORTH_IT) <= reads)
    })?;
    Some(Reach { scan, key, source, held, condition })
}

/// Whether a runtime filter from a join over `at` reaches the scan of `key`.
///
/// The walk `brew_exec` makes, down through filters, projections that pass the column on, and the
/// driving side of an inner join or a semi join that gathers its right side.
fn reached(plan: &Plan, at: NodeRef, key: ColumnBinding) -> bool {
    let (mut at, mut key) = (at, key);
    loop {
        {
            let matched_relation = plan.node(at);

            if let Some((index,)) = matched_relation
                .downcast_ref::<logical::TableScan>()
                .copied()
                .map(|logical::TableScan { index, .. }| (index,))
                .or_else(|| {
                    matched_relation
                        .downcast_ref::<logical::TableFunction>()
                        .copied()
                        .map(|logical::TableFunction { index, .. }| (index,))
                })
            {
                {
                    return index == key.table;
                };
            } else if let Some(logical::Filter { input, .. }) =
                matched_relation.downcast_ref::<logical::Filter>().copied()
            {
                at = input
            } else if let Some(logical::Project { input, index, exprs, .. }) =
                matched_relation.downcast_ref::<logical::Project>().copied()
            {
                {
                    if key.table == index {
                        let Some(&expr) = plan.expr_list(exprs).get(key.column as usize) else {
                            return false;
                        };
                        let Some(&ColumnExpr { binding: inner }) = plan.expr_as::<ColumnExpr>(expr)
                        else {
                            return false;
                        };
                        key = inner;
                    }
                    at = input;
                }
            } else if let Some(logical::Join { left, right, kind, build, .. }) =
                matched_relation.downcast_ref::<logical::Join>().copied()
            {
                match (kind, build) {
                    (JoinKind::Inner, BuildSide::Left) => at = right,
                    (JoinKind::Inner | JoinKind::Semi, BuildSide::Right) => at = left,
                    _ => return false,
                }
            } else if let Some(logical::LinkJoin {
                child,
                kind: JoinKind::Inner | JoinKind::Semi,
                ..
            }) = matched_relation.downcast_ref::<logical::LinkJoin>().copied()
            {
                at = child
            } else {
                return false;
            }
        }
    }
}

/// The scan `key` is read out of, with the filters right over it, and the key as that scan names
/// it, through operators that keep the column's value and add no row.
fn scanned(plan: &Plan, at: NodeRef, key: ColumnBinding) -> Option<(NodeRef, ColumnBinding)> {
    {
        let matched_relation = plan.node(at);

        if let Some(logical::TableScan { index, .. }) =
            matched_relation.downcast_ref::<logical::TableScan>().copied()
        {
            (index == key.table).then_some((at, key))
        } else if let Some(logical::Filter { input, .. }) =
            matched_relation.downcast_ref::<logical::Filter>().copied()
        {
            {
                let found = scanned(plan, input, key)?;
                // The filters over a scan are applied by the scan, so the semi join goes over them
                // rather than between them and it.
                Some(if found.0 == input { (at, found.1) } else { found })
            }
        } else if let Some(logical::Project { input, index, exprs, .. }) =
            matched_relation.downcast_ref::<logical::Project>().copied()
        {
            {
                if key.table != index {
                    return scanned(plan, input, key);
                }
                let &expr = plan.expr_list(exprs).get(usize::try_from(key.column).ok()?)?;
                let inner = plan.expr_as::<ColumnExpr>(expr)?.binding;
                scanned(plan, input, inner)
            }
        } else if let Some(logical::Join { left, right, kind: JoinKind::Inner, .. }) =
            matched_relation.downcast_ref::<logical::Join>().copied()
        {
            {
                let side = if produced(plan, left).contains(key.table) { left } else { right };
                scanned(plan, side, key)
            }
        } else if let Some(logical::Join { left, kind: JoinKind::Semi, .. }) =
            matched_relation.downcast_ref::<logical::Join>().copied()
        {
            {
                let found = scanned(plan, left, key)?;
                (found.0 != left).then_some(found)
            }
        } else {
            None
        }
    }
}

/// The semi join over the scan, as a new node for [`walk::restack`] to put where the scan was.
fn written(plan: &mut Plan, reach: &Reach) -> Option<NodeRef> {
    let mut renames = Vec::new();
    let source = copied(plan, reach.source, &mut renames)?;
    let against = renamed(plan, reach.held, &renames);
    if against == reach.held {
        return None;
    }
    let ty = plan.expr_type(against).clone();
    let key = plan.add_expression(ColumnExpr::new(reach.key), ty);
    let compare = CompareExpr { op: CompareOp::Equal, left: key, right: against };
    let condition = plan.add_expression(compare, plan.expr_type(reach.condition).clone());
    let conditions = plan.add_expr_list(&[condition]);
    Some(plan.add_node(logical::Join {
        left: reach.scan,
        right: source,
        kind: JoinKind::Semi,
        conditions,
        build: BuildSide::Right,
    }))
}

#[cfg(test)]
mod tests {
    use crate::plan as logical;

    use crate::plan::Plan;

    use super::{reach, reduce_semis};
    use crate::optimizer::estimate::Facts;

    fn counts() -> Facts {
        let mut counts = Facts::new();
        for (table, rows) in [("t", 100_000), ("u", 100), ("w", 1_000_000)] {
            counts.record("memory", "main", table, rows);
        }
        counts
    }

    fn reached(text: &str) -> String {
        let counts = counts();
        let mut plan =
            Plan::parse(text).unwrap_or_else(|error| panic!("{text} did not parse: {error}"));
        reach(&mut plan, &counts);
        plan.validate().unwrap_or_else(|error| panic!("{text} did not stay valid: {error}"));
        let once = plan.to_string();
        reach(&mut plan, &counts);
        assert_eq!(plan.to_string(), once, "{text} reached again on a second run");
        once
    }

    fn reduced(text: &str) -> String {
        let mut plan = Plan::parse(text).expect("semi-join plan");
        reduce_semis(&mut plan, &counts());
        plan.validate().expect("reduced plan stays valid");
        let once = plan.to_string();
        reduce_semis(&mut plan, &counts());
        assert_eq!(plan.to_string(), once, "a second run must not copy the keys again");
        once
    }

    fn scalar_candidates() -> &'static str {
        concat!(
            "Join SEMI on=[(#0.0::INTEGER = #4.0::INTEGER)::BOOLEAN]\n",
            "  Filter (#0.1::INTEGER = 3::INTEGER)::BOOLEAN\n",
            "    TableScan memory.main.u AS u #0 [k::INTEGER, b::INTEGER]\n",
            "  Project #4 [#1.1::INTEGER AS k]\n",
            "    Join SINGLE on=[(#1.0::INTEGER = #3.0::INTEGER)::BOOLEAN]\n",
            "      Join SEMI on=[(#1.0::INTEGER = #2.0::INTEGER)::BOOLEAN]\n",
            "        TableScan memory.main.w AS w #1 [k::INTEGER, n::INTEGER]\n",
            "        TableScan memory.main.t AS t #2 [k::INTEGER]\n",
            "      TableScan memory.main.t AS v #3 [k::INTEGER]\n",
        )
    }

    #[test]
    fn filtered_subject_keys_reach_candidates_below_a_scalar_join() {
        let after = reduced(scalar_candidates());
        assert!(
            after.contains("Join SEMI on=[(#1.1::INTEGER = #5.0::INTEGER)::BOOLEAN]"),
            "{after}"
        );
        assert!(
            after.contains("TableScan memory.main.u AS u #5"),
            "the filtered subject is copied: {after}"
        );
        assert_eq!(after.matches("Join SEMI").count(), 3, "both existing semis stay");
        assert!(after.contains("Join SINGLE"));
    }

    #[test]
    fn an_unfiltered_subject_or_expensive_copy_does_not_reduce_candidates() {
        let unfiltered = scalar_candidates().replace(
            "  Filter (#0.1::INTEGER = 3::INTEGER)::BOOLEAN\n    TableScan memory.main.u AS u #0",
            "  TableScan memory.main.u AS u #0",
        );
        assert_eq!(reduced(&unfiltered), unfiltered);
        let expensive = scalar_candidates().replace("memory.main.u AS u", "memory.main.w AS u");
        assert_eq!(reduced(&expensive), expensive);
    }

    #[test]
    fn anti_mark_and_null_safe_conditions_do_not_reduce_their_right_sides() {
        for kind in ["ANTI", "MARK"] {
            let text = scalar_candidates().replacen("Join SEMI", &format!("Join {kind}"), 1);
            assert_eq!(reduced(&text), text);
        }
        let text = scalar_candidates().replacen(
            "#0.0::INTEGER = #4.0::INTEGER",
            "#0.0::INTEGER IS NOT DISTINCT FROM #4.0::INTEGER",
            1,
        );
        assert_eq!(reduced(&text), text);
    }

    #[test]
    fn a_scalar_join_cannot_push_into_its_nullable_value_side() {
        let text = scalar_candidates().replace("#1.1::INTEGER AS k", "#3.0::INTEGER AS k");
        assert_eq!(reduced(&text), text);
    }

    #[test]
    fn a_join_restriction_on_the_subject_is_copied_with_its_keys() {
        let text = scalar_candidates().replace(
            "  Filter (#0.1::INTEGER = 3::INTEGER)::BOOLEAN\n    TableScan memory.main.u AS u #0 [k::INTEGER, b::INTEGER]\n",
            concat!(
                "  Join INNER on=[(#0.1::INTEGER = #5.0::INTEGER)::BOOLEAN]\n",
                "    TableScan memory.main.u AS u #0 [k::INTEGER, b::INTEGER]\n",
                "    Filter (#5.1::INTEGER = 3::INTEGER)::BOOLEAN\n",
                "      TableScan memory.main.u AS n #5 [k::INTEGER, b::INTEGER]\n",
            )
        );
        let after = reduced(&text);
        assert!(
            after.contains("Join SEMI on=[(#1.1::INTEGER = #6.0::INTEGER)::BOOLEAN]"),
            "{after}"
        );
        assert_eq!(
            after.matches("= 3::INTEGER").count(),
            2,
            "the restriction travels with the copy"
        );
    }

    #[test]
    fn existing_candidate_key_reductions_are_not_repeated() {
        let text = scalar_candidates()
            .replace("#1.0::INTEGER = #2.0::INTEGER", "#1.1::INTEGER = #2.0::INTEGER");
        assert_eq!(reduced(&text), text);
    }

    #[test]
    fn the_subject_restriction_is_included_in_correlated_group_key_pushdown() {
        let text = concat!(
            "Join SEMI on=[(#0.0::INTEGER = #5.0::INTEGER)::BOOLEAN]\n",
            "  Filter (#0.1::INTEGER = 3::INTEGER)::BOOLEAN\n",
            "    TableScan memory.main.u AS u #0 [k::INTEGER, b::INTEGER]\n",
            "  Project #5 [#1.1::INTEGER AS k]\n",
            "    Join SINGLE on=[(#1.0::INTEGER = #4.0::INTEGER)::BOOLEAN, (#1.1::INTEGER = #4.1::INTEGER)::BOOLEAN]\n",
            "      Join SEMI on=[(#1.0::INTEGER = #2.0::INTEGER)::BOOLEAN]\n",
            "        TableScan memory.main.w AS w #1 [k::INTEGER, n::INTEGER]\n",
            "        Filter (#2.1::INTEGER = 9::INTEGER)::BOOLEAN\n",
            "          TableScan memory.main.u AS p #2 [k::INTEGER, b::INTEGER]\n",
            "      Aggregate #4 groups=[#3.0::INTEGER, #3.1::INTEGER] aggregates=[sum(#3.2::INTEGER)::HUGEINT]\n",
            "        TableScan memory.main.w AS f #3 [k::INTEGER, n::INTEGER, v::INTEGER]\n",
        );
        let counts = counts();
        let mut plan = Plan::parse(text).expect("correlated aggregate");
        reduce_semis(&mut plan, &counts);
        crate::optimizer::keys::push(&mut plan, &counts);
        plan.validate().expect("correlation remains valid");
        let once = plan.to_string();
        assert_eq!(
            once.matches("= 3::INTEGER").count(),
            3,
            "subject, candidates and aggregate input: {once}"
        );
        assert_eq!(
            once.matches("= 9::INTEGER").count(),
            2,
            "retain the other candidate restriction: {once}"
        );
        reduce_semis(&mut plan, &counts);
        crate::optimizer::keys::push(&mut plan, &counts);
        assert_eq!(plan.to_string(), once);
        let mut full = Plan::parse(text).expect("complete optimizer input");
        let mut context = crate::optimizer::pass::Context::new();
        context.measure(std::sync::Arc::new(counts));
        crate::optimizer::optimize_with(&mut full, &context)
            .expect("the complete pass sequence settles");
    }

    #[test]
    fn a_candidate_subtree_with_an_unrelated_reader_is_left_alone() {
        use crate::plan::{ColumnBinding, ColumnExpr};
        use brew_common::LogicalType;
        for shared_projection in [false, true] {
            let mut plan = Plan::parse(scalar_candidates()).expect("candidate plan");
            let shared = (0..plan.node_count() as u32)
                .find(|&at| {
                    if shared_projection {
                        plan.node(at)
                            .downcast_ref::<logical::Project>()
                            .is_some_and(|project| project.index == 4)
                    } else {
                        plan.node(at)
                            .downcast_ref::<logical::TableScan>()
                            .is_some_and(|get| get.index == 1)
                    }
                })
                .expect("shared candidate subtree");
            let binding =
                if shared_projection { ColumnBinding::new(4, 0) } else { ColumnBinding::new(1, 1) };
            let key = plan.add_expression(ColumnExpr::new(binding), LogicalType::Integer);
            let exprs = plan.add_expr_list(&[key]);
            let name = plan.intern("k");
            let names = plan.add_name_list(&[name]);
            let other = plan.add_node(logical::Project { input: shared, index: 6, exprs, names });
            let root = plan.add_node(logical::CrossProduct { left: plan.root(), right: other });
            plan.set_root(root);
            plan.validate().expect("shared plan is valid");
            let before = plan.to_string();
            reduce_semis(&mut plan, &counts());
            assert_eq!(plan.to_string(), before);
        }
    }

    #[test]
    fn a_volatile_subject_filter_is_not_copied() {
        let text = scalar_candidates().replace(
            "(#0.1::INTEGER = 3::INTEGER)::BOOLEAN",
            "(random()::DOUBLE > 0.5::DOUBLE)::BOOLEAN",
        );
        assert_eq!(reduced(&text), text);
    }

    #[test]
    fn a_scan_on_the_gathered_side_below_gets_the_keys() {
        assert_eq!(
            reached(concat!(
                "Join INNER on=[(#0.1::INTEGER = #2.0::INTEGER)::BOOLEAN]\n",
                "  Join INNER on=[(#0.0::INTEGER = #1.0::INTEGER)::BOOLEAN] build=left\n",
                "    TableScan memory.main.t AS t #0 [k::INTEGER, n::INTEGER]\n",
                "    TableScan memory.main.w AS w #1 [k::INTEGER, v::INTEGER]\n",
                "  Filter (#2.1::INTEGER = 3::INTEGER)::BOOLEAN\n",
                "    TableScan memory.main.u AS u #2 [k::INTEGER, b::INTEGER]\n",
            )),
            concat!(
                "Join INNER on=[(#0.1::INTEGER = #2.0::INTEGER)::BOOLEAN]\n",
                "  Join INNER on=[(#0.0::INTEGER = #1.0::INTEGER)::BOOLEAN] build=left\n",
                "    Join SEMI on=[(#0.1::INTEGER = #3.0::INTEGER)::BOOLEAN]\n",
                "      TableScan memory.main.t AS t #0 [k::INTEGER, n::INTEGER]\n",
                "      Filter (#3.1::INTEGER = 3::INTEGER)::BOOLEAN\n",
                "        TableScan memory.main.u AS u #3 [k::INTEGER, b::INTEGER]\n",
                "    TableScan memory.main.w AS w #1 [k::INTEGER, v::INTEGER]\n",
                "  Filter (#2.1::INTEGER = 3::INTEGER)::BOOLEAN\n",
                "    TableScan memory.main.u AS u #2 [k::INTEGER, b::INTEGER]\n",
            )
        );
    }

    #[test]
    fn a_scan_the_runtime_filter_reaches_is_left_alone() {
        let text = concat!(
            "Join INNER on=[(#0.1::INTEGER = #2.0::INTEGER)::BOOLEAN]\n",
            "  Join INNER on=[(#0.0::INTEGER = #1.0::INTEGER)::BOOLEAN]\n",
            "    TableScan memory.main.t AS t #0 [k::INTEGER, n::INTEGER]\n",
            "    TableScan memory.main.w AS w #1 [k::INTEGER, v::INTEGER]\n",
            "  Filter (#2.1::INTEGER = 3::INTEGER)::BOOLEAN\n",
            "    TableScan memory.main.u AS u #2 [k::INTEGER, b::INTEGER]\n",
        );
        assert_eq!(reached(text), text);
    }

    #[test]
    fn a_side_that_restricts_nothing_is_not_copied() {
        let text = concat!(
            "Join INNER on=[(#0.1::INTEGER = #2.0::INTEGER)::BOOLEAN]\n",
            "  Join INNER on=[(#0.0::INTEGER = #1.0::INTEGER)::BOOLEAN] build=left\n",
            "    TableScan memory.main.t AS t #0 [k::INTEGER, n::INTEGER]\n",
            "    TableScan memory.main.w AS w #1 [k::INTEGER, v::INTEGER]\n",
            "  TableScan memory.main.u AS u #2 [k::INTEGER, b::INTEGER]\n",
        );
        assert_eq!(reached(text), text);
    }

    #[test]
    fn a_copy_as_large_as_the_scan_is_not_made() {
        let text = concat!(
            "Join INNER on=[(#0.1::INTEGER = #2.0::INTEGER)::BOOLEAN]\n",
            "  Join INNER on=[(#0.0::INTEGER = #1.0::INTEGER)::BOOLEAN] build=left\n",
            "    TableScan memory.main.u AS u #0 [k::INTEGER, n::INTEGER]\n",
            "    TableScan memory.main.w AS w #1 [k::INTEGER, v::INTEGER]\n",
            "  Filter (#2.1::INTEGER = 3::INTEGER)::BOOLEAN\n",
            "    TableScan memory.main.t AS t #2 [k::INTEGER, b::INTEGER]\n",
        );
        assert_eq!(reached(text), text);
    }

    #[test]
    fn a_scan_on_the_gathered_side_gets_the_keys_of_the_driving_side() {
        assert_eq!(
            reached(concat!(
                "Join INNER on=[(#1.0::INTEGER = #2.0::INTEGER)::BOOLEAN]\n",
                "  Join INNER on=[(#0.0::INTEGER = #1.1::INTEGER)::BOOLEAN]\n",
                "    TableScan memory.main.t AS t #0 [k::INTEGER, n::INTEGER]\n",
                "    Filter (#1.1::INTEGER = 3::INTEGER)::BOOLEAN\n",
                "      TableScan memory.main.u AS u #1 [k::INTEGER, b::INTEGER]\n",
                "  TableScan memory.main.w AS w #2 [k::INTEGER, v::INTEGER]\n",
            )),
            concat!(
                "Join INNER on=[(#1.0::INTEGER = #2.0::INTEGER)::BOOLEAN]\n",
                "  Join INNER on=[(#0.0::INTEGER = #1.1::INTEGER)::BOOLEAN]\n",
                "    TableScan memory.main.t AS t #0 [k::INTEGER, n::INTEGER]\n",
                "    Filter (#1.1::INTEGER = 3::INTEGER)::BOOLEAN\n",
                "      TableScan memory.main.u AS u #1 [k::INTEGER, b::INTEGER]\n",
                "  Join SEMI on=[(#2.0::INTEGER = #3.0::INTEGER)::BOOLEAN]\n",
                "    TableScan memory.main.w AS w #2 [k::INTEGER, v::INTEGER]\n",
                "    Filter (#3.1::INTEGER = 3::INTEGER)::BOOLEAN\n",
                "      TableScan memory.main.u AS u #3 [k::INTEGER, b::INTEGER]\n",
            )
        );
    }
}
