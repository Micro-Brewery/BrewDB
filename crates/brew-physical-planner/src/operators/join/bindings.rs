//! Bind runtime join filters and sibling walks to the current storage view.
use super::siblings::{Children, Walk};
use super::sideways::{Exact, Stored};
use crate::operators::{stored_column, whole_table};
use brew_common::{Field, Result, Rule, Session};
use brew_logical_planner::{
    self as logical, ColumnBinding, ColumnExpr, CompareExpr, CompareOp, ExprRef, JoinKind, NodeRef,
    Plan, Slice,
};
use brew_storage::{RowAccess, TableResolver, engine::TableStorage};

/// The stored table one node under `node` reads, found by the table index its columns are bound to.
///
/// A link join's child is a scan and may be a scan under a filter, because a row id survives a
/// filter as the selection is applied to the sequence that carries it. So the search is down the
/// tree rather than at the top of it, and what it matches on is the index the join's own condition
/// named, which is the only thing that says which scan is the one the link is indexed by.
///
/// # Errors
/// Returns lookup errors from the statement catalog.
pub fn scanned<'a>(
    plan: &Plan,
    catalog: &dyn TableResolver<'a>,
    node: NodeRef,
    index: u32,
) -> Result<Option<(&'a dyn TableStorage, Slice)>> {
    if let Some((table, found, columns)) = whole_table(plan, catalog, node)?
        && found == index
    {
        return Ok(Some((table, columns)));
    }
    for child in plan.node(node).inputs() {
        if let Some(found) = scanned(plan, catalog, child, index)? {
            return Ok(Some(found));
        }
    }
    Ok(None)
}

/// What turns a join's build side into exact driving rows, when the join is over a stored link, or
/// into an exact test of the driving column when the parent has a key map and there is no link.
///
/// docs/specs/graph/05-execution.md section 5.4, and the conditions that make it exact rather than
/// approximately right. The build side's key has to be the parent's stored key column, read as it
/// is, so that every key on that side is a key the parent's key map holds. It can come up through
/// joins as well as filters and projections, which is the shape of Q3 and Q5 where `orders` is
/// joined to a filtered `customer` before `lineitem` is joined to it, because a key the map does not
/// hold sends the join back to the filter and so the walk only has to find which table the values
/// were read from, not prove that every one of them is still a row of it. The driving column has
/// to be the child's stored column the link was built over, so that the link says which parent
/// every driving row's value names. And both tables have to be one committed file each, so that a
/// row's position in the scan is its `rid`. The join kind and the null rule were settled by the
/// operator before this was asked, the same as for the filter.
///
/// `None` on anything else, which is a join that gets the Bloom filter it always got. A catalog
/// error is `None` as well rather than a failed query, because the only thing lost is a faster path.
#[must_use]
pub fn exact(
    plan: &Plan,
    catalog: &dyn TableResolver<'_>,
    parent: Option<(NodeRef, ExprRef)>,
    driving: NodeRef,
    binding: ColumnBinding,
) -> Option<Exact> {
    let parent = match parent {
        Some((parent, key)) => {
            let &ColumnExpr { binding: key } = plan.expr_as::<ColumnExpr>(key)?;
            Some((parent, key))
        }
        None => None,
    };
    let (child_table, child_columns) = scanned(plan, catalog, driving, binding.table).ok()??;
    let child_column = stored_column(plan, child_table, binding.table, child_columns, binding)?;
    let keyed = parent.and_then(|(parent, key)| {
        let key = traced(plan, parent, key)?;
        let (parent_table, parent_columns) = scanned(plan, catalog, parent, key.table).ok()??;
        let parent_rows = catalog.row_access(parent_table)?.stored()?;
        let parent_column = stored_column(plan, parent_table, key.table, parent_columns, key)?;
        parent_rows.holds_key_map(parent_column).then_some((parent_table, parent_column))
    });
    let Some((parent_table, parent_column)) =
        keyed.or_else(|| linked_parent(catalog, child_table, child_column))
    else {
        // A build side that is not a stored parent, joined to the driving table's own unique key,
        // is turned into driving rows by that key's map. See `sideways::owned`.
        let child_rows = catalog.row_access(child_table)?.stored_arc()?;
        return (parent.is_some() && child_rows.holds_key_map(child_column))
            .then(|| Exact::own(child_rows, child_column));
    };
    let parent_rows = catalog.row_access(parent_table)?.stored_arc()?;
    // No link is a join that still has the key map, and the key map alone is enough for an exact
    // test of the driving column's values, see `sideways::Domain`. A link over the budget is not in
    // the file, and neither is one for a child that is not one committed file. Both are read when
    // the build side first asks, see `sideways::Exact`.
    let child = catalog.row_access(child_table).and_then(RowAccess::stored_arc).map(|child_rows| {
        let edge = brew_storage::graph_model::Edge {
            child: child_table.table_name().to_owned(),
            child_column,
            parent: parent_table.table_name().to_owned(),
            parent_column,
        };
        (child_rows, edge)
    });
    Some(Exact::stored(Stored { parent: parent_rows, column: parent_column, child }))
}

/// The parent the driving column's stored link points into, when that parent has a key map over
/// the column the link was built against.
///
/// This is how a build side whose key is not a parent's key column gets an exact set all the same.
/// On TPC-H q21 the build side is lines of `lineitem` and the driving side is `lineitem` again,
/// joined on `l_orderkey`. Neither side is `orders`, but every value either side holds is an order
/// key, and the driving column's link says which order each driving row names. So the build side's
/// keys go through the key map of `orders` to a set of orders and that set goes through the link to
/// the driving rows, the same as when the build side is `orders` itself. A build key that is not a
/// key of the parent is not in the key map, and the lookup that finds that out sends the join back
/// to the filter, see `sideways::held_parents`, so nothing here has to prove that the build side's
/// values are parent keys.
///
/// A column whose forward link did not fit the budget can still have its backward adjacency, and
/// that names the parent the same way. TPC-H q20 is the case: the semi join of `lineitem` to the
/// pairs of `partsupp` has `partsupp` on its build side, whose key map is over no single column, and
/// the link from `l_partkey` to `part` was over the budget. The adjacency was in the file, and
/// without it the 2,127 parts the build side holds tested about a million rows of `lineitem` read
/// for the year, where the adjacency lists the 63,832 rows they reach.
fn linked_parent<'a>(
    catalog: &dyn TableResolver<'a>,
    child: &'a dyn TableStorage,
    child_column: usize,
) -> Option<(&'a dyn TableStorage, usize)> {
    let rows = catalog.row_access(child)?.stored()?;
    let (name, column) =
        rows.link_parent(child_column).or_else(|| rows.adjacency_parent(child_column))?;
    let parent = catalog.resolve_table(child.catalog_name(), child.schema_name(), &name).ok()?;
    catalog.row_access(parent)?.stored()?.holds_key_map(column).then_some((parent, column))
}

/// The most children one parent may have for a join to walk to its siblings.
///
/// Every row of the chunk becomes a pair per sibling, so a parent with thousands of children turns
/// one chunk into millions of pairs, which a hash join would have matched up without making. The
/// bound is on the parent with the most, as the file measured it, because one of those in a chunk
/// is enough.
const MOST_SIBLINGS: u64 = 64;

/// Whether a semi or an anti join of `plan` is one the vectorized engine answers by walking each row
/// to its siblings through a link, with `GRAPH_REDUCTION` on. The compiled engine has no walk yet,
/// and the hash join it would run instead reads the whole child table a second time.
#[must_use]
pub fn walks_siblings(plan: &Plan, catalog: &dyn TableResolver<'_>) -> bool {
    fn walks(plan: &Plan, catalog: &dyn TableResolver<'_>, node: NodeRef) -> bool {
        if let Some(logical::Join { right, kind, conditions, .. }) =
            (plan.node(node)).downcast_ref::<logical::Join>().copied()
            && walk(plan, catalog, kind, right, conditions).is_some()
        {
            return true;
        }
        plan.node(node).inputs().any(|child| walks(plan, catalog, child))
    }
    walks(plan, catalog, plan.root())
}

/// The scans of `plan` that the vectorized engine answers by walking each row to its siblings, each as
/// its table index and the names of the columns the walk reads in its place.
///
/// The walk reads the columns its tests read and never the key it follows, which the link and the
/// key map answer. A page pool told the columns a statement reads twice holds a decoded part for
/// the second read, and counted off the plan alone the order key of TPC-H q21 is read three times
/// when it is read once. See `brew_storage_cask::PagePool::rereads`.
#[must_use]
pub fn sibling_reads(
    plan: &Plan,
    catalog: &dyn TableResolver<'_>,
    session: &Session,
) -> Vec<(u32, Vec<String>)> {
    fn reads(
        plan: &Plan,
        catalog: &dyn TableResolver<'_>,
        node: NodeRef,
        out: &mut Vec<(u32, Vec<String>)>,
    ) {
        if let Some(logical::Join { right, kind, conditions, .. }) =
            (plan.node(node)).downcast_ref::<logical::Join>().copied()
            && let Some(walk) = walk(plan, catalog, kind, right, conditions)
        {
            out.push((walk.index, walk.read.into_iter().map(|(_, _, field)| field.name).collect()));
        }
        for child in plan.node(node).inputs() {
            reads(plan, catalog, child, out);
        }
    }
    let mut out = Vec::new();
    if session.rules().enabled(Rule::GraphReduction) {
        reads(plan, catalog, plan.root(), &mut out);
    }
    out
}

/// A semi or an anti join that can be answered by walking each row to its siblings, when it is one.
///
/// The other side has to be a scan of a stored child table under nothing but filters, and one of
/// the equalities has to hold that table's linked column equal to a column of the rows the join
/// keeps or drops. That link has to reach every child, since a child with no parent is one the
/// walk cannot find, and the parent has to have a key map over the column the link was built
/// against. The rest of the conditions and the filters over the child have to be more than that one
/// equality, because a join of equalities alone is a link join already and costs less, with one
/// exception: the one equality over the child table read whole, which only asks whether the row's
/// parent has a child at all.
/// See `crate::operators::join::siblings`.
///
/// `None` on anything else, including a catalog error, because the join it falls back to is the
/// same hash join it always was.
#[must_use]
pub fn walk(
    plan: &Plan,
    catalog: &dyn TableResolver<'_>,
    kind: JoinKind,
    right: NodeRef,
    conditions: Slice,
) -> Option<Walk> {
    walk_conditions(plan, catalog, kind, right, plan.expr_list(conditions))
}

pub(super) fn walk_conditions(
    plan: &Plan,
    catalog: &dyn TableResolver<'_>,
    kind: JoinKind,
    right: NodeRef,
    conditions: &[ExprRef],
) -> Option<Walk> {
    if !matches!(kind, JoinKind::Semi | JoinKind::Anti) {
        return None;
    }
    let mut tests = Vec::new();
    let mut node = right;
    while let Some(logical::Filter { input, predicate }) =
        (plan.node(node)).downcast_ref::<logical::Filter>().copied()
    {
        tests.push(predicate);
        node = input;
    }
    // The one equality over the child read whole is a test of whether the row's parent has a child
    // at all, which the link or the adjacency answers without the child table being read. TPC-H q22
    // asks for customers with no orders this way, and the hash join read all of `orders` for it.
    let bare = conditions.len() == 1 && tests.is_empty();
    // A filter on the child is a test the link cannot answer, the same as a condition of the join's
    // own. TPC-H q04 keeps an order when one of its lines came in after it was committed, and the
    // hash join gathered the orders of a quarter, read their lines through the reduction, took each
    // line's order key back from the link and the key map, and looked it up to mark the order.
    if !bare
        && tests.is_empty()
        && conditions.iter().all(|&condition| equated(plan, condition).is_some())
    {
        return None;
    }
    let (table, index, columns) = whole_table(plan, catalog, node).ok()??;
    let rows = catalog.row_access(table)?.stored()?;
    // The equality the walk follows, which the siblings hold by construction and so is not tested.
    let (at, key, child_column) = conditions.iter().enumerate().find_map(|(at, &condition)| {
        let [first, second] = equated(plan, condition)?;
        let (child, other) = match (first.table == index, second.table == index) {
            (true, false) => (first, second),
            (false, true) => (second, first),
            _ => return None,
        };
        let stored = stored_column(plan, table, index, columns, child)?;
        let comparison = plan.expr_as::<CompareExpr>(condition)?;
        let ty = &table.schema().get(stored)?.ty;
        (plan.expr_type(comparison.left) == ty && plan.expr_type(comparison.right) == ty)
            .then_some((at, other, stored))
    })?;
    let (parent, parent_column) = linked_parent(catalog, table, child_column)?;
    let parent_rows = catalog.row_access(parent)?.stored()?;
    let edge = brew_storage::graph_model::Edge {
        child: table.table_name().to_owned(),
        child_column,
        parent: parent.table_name().to_owned(),
        parent_column,
    };
    let link = rows.shared_link(parent_rows, &edge)?;
    if link.linked() != link.children() {
        return None;
    }
    // No pair is made when there is nothing to test, so a parent with many children costs nothing.
    if !bare && rows.stored_degrees(child_column)?.highest() > MOST_SIBLINGS {
        return None;
    }
    let children = if link.form() == brew_storage::graph_model::link::Form::Monotone {
        Children::Runs(link)
    } else {
        Children::Listed(rows.shared_adjacency(parent_rows, &edge)?)
    };
    let keys = parent_rows.shared_key_map(parent_column)?;
    tests.extend(conditions.iter().enumerate().filter(|&(other, _)| other != at).map(|(_, &c)| c));
    // The columns of the table the tests read, each once, in the order they are first read.
    let fields = plan.field_list(columns);
    let mut read: Vec<(u32, usize, Field)> = Vec::new();
    let mut stored = true;
    for &test in &tests {
        plan.read_columns(test, &mut |_, binding| {
            if binding.table != index || read.iter().any(|&(column, ..)| column == binding.column) {
                return;
            }
            let found = stored_column(plan, table, index, columns, binding)
                .zip(fields.get(binding.column as usize));
            match found {
                Some((at, field)) => read.push((binding.column, at, field.clone())),
                None => stored = false,
            }
        });
    }
    let walk_rows = catalog.row_access(table)?.share();
    stored.then(|| Walk { kind, keys, children, rows: walk_rows, index, read, key, tests })
}

/// The stored column under `node` that `binding` reads, through anything that passes it along.
///
/// A projection renames, so the binding becomes the column in its position, and an expression there
/// ends the walk because the values it makes are not a column's. Every other node either passes its
/// children's bindings through unchanged or makes a table of its own, and a binding into a table a
/// node made is found under none of its children, since a table index names one node in a plan. So
/// the walk goes into whichever child the binding turns up in and stops at the scan that made it.
fn traced(plan: &Plan, node: NodeRef, binding: ColumnBinding) -> Option<ColumnBinding> {
    {
        let matched_relation = plan.node(node);

        if let Some(logical::CatalogScan { index, .. }) = matched_relation.catalog_scan().copied() {
            (binding.table == index).then_some(binding)
        } else if let Some(logical::Project { input, index, exprs, .. }) =
            matched_relation.downcast_ref::<logical::Project>().copied()
        {
            {
                let binding = if binding.table == index {
                    let at = *plan.expr_list(exprs).get(binding.column as usize)?;
                    let &ColumnExpr { binding: inner } = plan.expr_as::<ColumnExpr>(at)?;
                    inner
                } else {
                    binding
                };
                traced(plan, input, binding)
            }
        } else {
            plan.node(node).inputs().find_map(|child| traced(plan, child, binding))
        }
    }
}

/// The two columns one condition holds equal, when it is an equality between two columns.
///
/// Anything else is `None`, including one equality between a column and something computed, because
/// a link is indexed by a column and an expression over one is not that column.
#[must_use]
pub fn equated(plan: &Plan, condition: ExprRef) -> Option<[ColumnBinding; 2]> {
    let Some(&CompareExpr { op: CompareOp::Equal, left, right }) =
        plan.expr_as::<CompareExpr>(condition)
    else {
        return None;
    };
    match (plan.expr_as::<ColumnExpr>(left), plan.expr_as::<ColumnExpr>(right)) {
        (Some(left), Some(right)) => Some([left.binding, right.binding]),
        _ => None,
    }
}
