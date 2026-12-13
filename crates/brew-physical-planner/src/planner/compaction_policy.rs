//! Existing row-pass policy, shared during migration of the remaining physical families.
use brew_logical_planner as logical;
use brew_logical_planner::{NodeRef, Plan};

/// Whether a filter that feeds an aggregate should mark the rows it kept rather than cut them out.
///
/// Marking saves the copy of every column and costs the aggregate a pass over the dropped rows,
/// which it counts into no group. On q01 a row the aggregate reads costs about what copying it
/// costs, so marking wins while the filter keeps most rows and loses when it drops most. Three
/// quarters is the line, which leaves the dropped rows at most a third of the kept ones.
pub fn marking_pays(kept: usize, rows: usize) -> bool {
    kept.saturating_mul(4) >= rows.saturating_mul(3)
}

/// How many more times the rows a filter keeps will be read, counted from the plan above it.
///
/// This is the number the gain function is written in terms of, and the measurement in
/// [`brew_vector::Chunk::compact`] is why: compacting loses at every selectivity when there is one later pass
/// over the kept rows and wins at every selectivity when there are sixteen. A filter that cannot
/// find itself in the plan is treated as having one pass above it, which is the answer that makes
/// the gain function say no.
pub fn later_passes(plan: &Plan, filter: NodeRef) -> u32 {
    passes_between(plan, plan.root(), filter).unwrap_or(1)
}

/// The reads on the path from `node` down to `filter`, or `None` when the filter is not under it.
fn passes_between(plan: &Plan, node: NodeRef, filter: NodeRef) -> Option<u32> {
    if node == filter {
        return Some(0);
    }
    let here = reads(plan.node(node));
    for child in plan.node(node).inputs() {
        if let Some(below) = passes_between(plan, child, filter) {
            return Some(below + here);
        }
    }
    None
}

/// How many times an operator reads the rows that reach it.
///
/// Coarse on purpose. What the gain function needs is the difference between an operator that hands
/// its chunk on and one that holds it, since the second kind reads the rows again after storing
/// them and is where the paper's ten percent comes from. The numbers themselves are first estimates
/// and the sweep over this seam is what turns them into measurements, which is the same status the
/// nanosecond constants in the gain function have.
fn reads(node: &dyn brew_logical_planner::LogicalOperator) -> u32 {
    {
        let matched_relation = node;
        // A limit hands rows on without looking at them, and a source is never above a filter.
        if (matched_relation.is::<logical::Limit>())
            || (matched_relation.is::<logical::TableScan>())
            || (matched_relation.is::<logical::Dummy>())
            || (matched_relation.is::<logical::Explain>())
            || (matched_relation.is::<logical::Values>())
            || (matched_relation.is::<logical::TableFunction>())
            || (matched_relation.is::<logical::CteScan>())
            || (matched_relation.is::<logical::Consistent>())
        {
            0
        } else
        // A lateral call reads its chunk once to work out the calls and once more to copy the rows
        // out beside what they produced, which is the same order of work as a fetch and is counted
        // the same way.

        // The rows of a materialisation are written once and read once per read of it, and the
        // filter this is counting for is either in the definition, where the write is the pass, or
        // in the body, where this node is not on the path at all.
        if (matched_relation.is::<logical::MaterializedCte>())
            || (matched_relation.is::<logical::Filter>())
            || (matched_relation.is::<logical::Project>())
            || (matched_relation.is::<logical::Fetch>())
            || (matched_relation.is::<logical::TableFetch>())
            || (matched_relation.is::<logical::LateralFunction>())
        {
            1
        } else
        // A share of the input holds every chunk until the input has ended, writes them once and
        // reads them back once, which is the same shape as the breakers beside it here.
        if (matched_relation.is::<logical::Aggregate>())
            || (matched_relation.is::<logical::Window>())
            || (matched_relation.is::<logical::Distinct>())
            || (matched_relation.is::<logical::LimitPercent>())
            || (matched_relation.is::<logical::LimitTies>())
            || (matched_relation.is::<logical::SetOp>())
            || (matched_relation.is::<logical::RecursiveCte>())
            || (matched_relation.is::<logical::TopN>())
            || (matched_relation.is::<logical::CrossProduct>())
        {
            2
        } else if (matched_relation.is::<logical::Join>())
            || (matched_relation.is::<logical::DependentJoin>())
        {
            3
        } else
        // Once, which is the whole claim of section 5.2. There is no build side to write and read
        // back, no hash table to probe and no parent row copied anywhere: the child is scanned, the
        // link is read beside its columns, and the parent's columns are gathered rather than
        // materialised. A link join reads its rows the number of times a filter does.
        if matched_relation.is::<logical::LinkJoin>() {
            1
        } else if matched_relation.is::<logical::Sort>() {
            3
        } else {
            // Unknown execution roles provide no evidence that compaction saves another pass.
            1
        }
    }
}
