//! Late materialisation: reading the wide columns after the limit rather than before it.
//!
//! `SELECT * FROM hits ORDER BY EventTime LIMIT 10` over a hundred and five columns needs one
//! column of every row to decide which ten rows win and all hundred and five columns of the ten
//! that did. The plan the binder builds reads all hundred and five of every row and hands them
//! through the top N, which throws away everything but ten. Measured on one million ClickBench
//! rows, that query was 2.65 seconds where the pinned DuckDB binary answered it in 0.09, and the
//! whole of the difference is the hundred and four columns nobody looks at.
//!
//! This rewrite narrows the scan under the top N to the ordering columns, the filter columns and
//! the row's ordinal inside its file, and puts a [`crate::plan::Fetch`] above the top N to read the rest
//! back for the rows that survived. The scan narrowing is not done here: inserting a projection
//! that reads only what the top N needs is enough for [`crate::optimizer::columns::prune`] to do it, and this
//! pass runs it again afterwards rather than having a second copy of that rule.
//!
//! DuckDB calls this optimizer `late_materialization` and so does this, because
//! `SET disabled_optimizers = 'late_materialization'` has to turn off the pass it names.
//!
//! # What it refuses
//!
//! A top N whose input is not a projection, since the columns that are deferred have to be
//! somewhere to be deferred from.
//!
//! An ordering key that is anything but a column of the projection directly below the top N. The
//! binder gives a computed ordering such as `ORDER BY a + b` a hidden projected column, so the
//! computation can still move below the top N and be replayed for fetched rows.
//!
//! A projection whose columns are not all columns of one `read_parquet` file. The fetch reads the
//! whole row back from the file, so a column that is not in the file is a column it cannot produce.
//!
//! More than one file, because a row ordinal inside a file says which row only when there is one
//! file it could be in.
//!
//! A read with a `filename` column or Hive partition columns, which are in no file for the fetch to
//! read them back from.
//!
//! A scan that already produces `file_row_number`, since the reader takes the last column being
//! called that as meaning it counted it and two of them would make the second a column it went
//! looking for in the file.
//!
//! A limit that is not small or a projection that is not wide, which is [`WORTH_FETCHING`] and
//! [`WORTH_DEFERRING`]. The fetch opens a row group and reads a dictionary page per column per row
//! group it touches, so at some number of rows it costs what the scan would have cost.
//!
//! # Rebuilding rather than writing in place
//!
//! Three nodes go where two were, and a node has to come after its children in the arena, so there
//! is no slot to write the fetch into. The walk rebuilds the path from the root down to whatever
//! changed, which is what `filter` does for the same reason, and leaves the nodes it replaced
//! behind unreachable.

use crate::plan as logical;
use brew_common::{Field, LogicalType, Result, Value};
use brew_storage::format::FILE_ROW_NUMBER;
use std::collections::{HashMap, HashSet};

use crate::plan::{
    ColumnBinding, ColumnExpr, ConstantExpr, JoinKind, NodeRef, Plan, Slice, SortKey,
};

use crate::optimizer::pass::{Context, Pass};
use crate::optimizer::walk;

/// The most rows a fetch is worth doing for.
///
/// A fetch reads a page per column per row group it touches, and the dictionary page of a
/// ClickBench column chunk is most of the chunk, so the floor is the row groups the winners land
/// in rather than the winners themselves. Two rows out of a million cost 31 MB of the 220 MB the
/// file holds, which is a fifth of the scan and not a thousandth of it. At a few thousand rows
/// spread over a file every row group is opened and there is nothing left to save. Every
/// ClickBench query that ends in a limit ends in `LIMIT 10`.
pub const WORTH_FETCHING: u64 = 1024;

/// How many more columns than the ordering needs make the deferral worth the second read.
///
/// The fetch reads the ordering column again along with everything else, so a projection that is
/// the ordering columns and a couple more is a rewrite that saves two columns and costs one. A
/// hundred and five columns against one is the case this exists for.
pub const WORTH_DEFERRING: usize = 8;

/// Defers the columns a top N does not order by until after it has chosen its rows.
#[derive(Debug, Clone, Copy)]
pub struct LateMaterialization;

impl Pass for LateMaterialization {
    fn name(&self) -> &'static str {
        "late_materialization"
    }

    fn run(&self, plan: &mut Plan, _context: &Context) -> Result<()> {
        defer(plan);
        Ok(())
    }
}

/// Rewrites every top N in `plan` that is worth it into a narrow one with a fetch above it.
///
/// Rewrites by rebuilding, so the root moves when anything changed. A plan this has already run
/// over is left alone the second time, because the top N it produces sits over a projection whose
/// columns are the ordering ones and there is nothing left to defer.
pub fn defer(plan: &mut Plan) {
    let mut deferred = false;
    let root = walk::restack(plan, plan.root(), &mut deferred, &mut |plan, at| {
        fetch(plan, at).or_else(|| fetch_through_joins(plan, at))
    });
    if !deferred {
        return;
    }
    plan.set_root(root);
    // The narrowing this opens up is column pruning's, and running it again here is what turns the
    // projection this leaves under the top N into a scan of two columns rather than a scan of a
    // hundred and five with a projection over it.
    crate::optimizer::columns::prune(plan);
}

/// The rewritten top of `at` when it is a top N this applies to, and nothing when it is not.
fn fetch(plan: &mut Plan, at: NodeRef) -> Option<NodeRef> {
    let span = plan.node_span(at);
    let logical::TopN { input, keys, count, offset } =
        (plan.node(at)).downcast_ref::<logical::TopN>().copied()?;
    if count.saturating_add(offset) > WORTH_FETCHING {
        return None;
    }
    let logical::Project { input: under, index, exprs, names } =
        (plan.node(input)).downcast_ref::<logical::Project>().copied()?;
    let held: Vec<_> = plan.expr_list(exprs).to_vec();
    let labels: Vec<_> = plan.name_list(names).to_vec();
    let ordering: Vec<SortKey> = plan.sort_key_list(keys).to_vec();
    if held.len() < ordering.len() + WORTH_DEFERRING {
        return None;
    }

    // Every key has to be a bare column of this projection, so that the narrowed projection can
    // produce the key columns and the new keys can be written against it without copying a tree.
    let mut wanted = Vec::with_capacity(ordering.len());
    for key in &ordering {
        match plan.expr_as::<ColumnExpr>(key.expr) {
            Some(&ColumnExpr { binding }) if binding.table == index => {
                let at = binding.column as usize;
                wanted.push((*held.get(at)?, *labels.get(at)?));
            }
            _ => return None,
        }
    }

    let chain = chain(plan, under)?;
    let scan = *chain.last()?;
    let columns = file_columns(plan, &chain, &held);
    let deferred_projects = if columns.is_none() {
        let scan_index = file_index(plan, scan)?;
        let projects = projects(plan, &chain, index, &held, &labels);
        replayable(plan, scan_index, &projects).then_some((scan_index, projects))
    } else {
        None
    };
    if columns.is_none() && deferred_projects.is_none() {
        return None;
    }
    let columns = match columns {
        Some(columns) => columns,
        None => {
            (0..file_width(plan, scan)?).map(|at| u32::try_from(at).ok()).collect::<Option<_>>()?
        }
    };

    // Bottom up, because each level's new column refers to the one below it. What comes back is the
    // ordinal as the projection under the top N will produce it.
    let mut carried = number(plan, scan)?;
    for &node in chain.iter().rev().skip(1) {
        carried = carry(plan, node, carried);
    }
    let row = plan.add_expression_at(ColumnExpr::new(carried), LogicalType::BigInt, span);

    let narrow = narrow(plan, under, &wanted, row, span);
    let above = top(plan, narrow, &ordering, count, offset, span);
    let deferred = fields(plan, scan, &columns);
    let ordinal = plan.add_expression_at(
        ColumnExpr::new(ColumnBinding::new(narrow_index(plan, narrow), wanted.len() as u32)),
        LogicalType::BigInt,
        span,
    );
    let fetched_index = if deferred_projects.is_some() { walk::fresh_index(plan) } else { index };
    let fetched = {
        let matched_relation = plan.node(scan);

        if let Some(logical::TableFunction { args, index: source_index, .. }) =
            matched_relation.function_scan().copied()
        {
            plan.copy_scan_binding(source_index, fetched_index);
            plan.add_node_at(
                logical::Fetch {
                    input: above,
                    index: fetched_index,
                    args,
                    columns: deferred,
                    row: ordinal,
                },
                span,
            )
        } else if let Some(logical::CatalogScan { catalog, schema, table, .. }) =
            matched_relation.catalog_scan().copied()
        {
            plan.add_node_at(
                logical::TableFetch {
                    input: above,
                    index: fetched_index,
                    catalog,
                    schema,
                    table,
                    columns: deferred,
                    row: ordinal,
                    keep_input: false,
                },
                span,
            )
        } else {
            return None;
        }
    };
    match deferred_projects {
        Some((scan_index, projects)) => {
            Some(replay(plan, fetched, fetched_index, scan_index, projects))
        }
        None => Some(fetched),
    }
}

/// Defers wide non-key columns of a catalog table scan sitting beneath inner joins under a small
/// `TopN`, fetching them by `file_row_number` after the `TopN` via `TableFetch { keep_input: true }`.
///
/// Unlike [`crate::optimizer::toplink::TopNThroughLinks`], this requires no foreign-key link
/// certificate and preserves exact SQL semantics even when join keys do not match or repeat.
fn fetch_through_joins(plan: &mut Plan, at: NodeRef) -> Option<NodeRef> {
    let span = plan.node_span(at);
    let logical::TopN { input, keys, count, offset } =
        plan.node(at).downcast_ref::<logical::TopN>().copied()?;
    if count.saturating_add(offset) > WORTH_FETCHING {
        return None;
    }
    let logical::Project {
        input: proj_under,
        index: top_proj_idx,
        exprs: top_exprs_slice,
        names: top_names_slice,
    } = plan.node(input).downcast_ref::<logical::Project>().copied()?;
    let top_exprs: Vec<u32> = plan.expr_list(top_exprs_slice).to_vec();
    let top_names: Vec<u32> = plan.name_list(top_names_slice).to_vec();
    let ordering: Vec<SortKey> = plan.sort_key_list(keys).to_vec();

    // Every TopN sort key must be a bare column of the top projection so we can rewrite it onto
    // the narrowed projection cleanly.
    let mut sort_slots: HashSet<usize> = HashSet::new();
    for key in &ordering {
        let &ColumnExpr { binding } = plan.expr_as::<ColumnExpr>(key.expr)?;
        if binding.table != top_proj_idx {
            return None;
        }
        sort_slots.insert(binding.column as usize);
    }

    // Walk through leading Projections below `input` until we reach an Inner Join.
    let mut projs: Vec<NodeRef> = vec![input];
    let mut cur = proj_under;
    while let Some(logical::Project { input: next, .. }) =
        plan.node(cur).downcast_ref::<logical::Project>().copied()
    {
        projs.push(cur);
        cur = next;
    }
    let join_root = cur;
    if !matches!(
        plan.node(join_root).downcast_ref::<logical::Join>().copied(),
        Some(logical::Join { kind: JoinKind::Inner, .. })
    ) {
        return None;
    }

    // Trace each top projection slot down through `projs` as a bare ColumnExpr, if possible.
    let trace_slot = |plan: &Plan, mut expr: u32, projs: &[NodeRef]| -> Option<ColumnBinding> {
        let mut binding = plan.expr_as::<ColumnExpr>(expr)?.binding;
        for &p in &projs[1..] {
            let logical::Project { index, exprs, .. } =
                plan.node(p).downcast_ref::<logical::Project>().copied()?;
            if binding.table != index {
                return Some(binding);
            }
            expr = *plan.expr_list(exprs).get(binding.column as usize)?;
            binding = plan.expr_as::<ColumnExpr>(expr)?.binding;
        }
        Some(binding)
    };

    // Collect every candidate path from `join_root` through inner joins/filters/projects to a TableScan.
    let mut paths: Vec<Vec<NodeRef>> = Vec::new();
    let mut stack: Vec<(NodeRef, Vec<NodeRef>)> = vec![(join_root, vec![join_root])];
    while let Some((node, path)) = stack.pop() {
        let rel = plan.node(node);
        if rel.catalog_scan().is_some() {
            paths.push(path);
        } else if let Some(logical::Join { left, right, kind: JoinKind::Inner, .. }) =
            rel.downcast_ref::<logical::Join>().copied()
        {
            // If TopNThroughLinks already pushed a small TopN onto the sibling branch, skip.
            let small_topn = |n: NodeRef| {
                plan.node(n)
                    .downcast_ref::<logical::TopN>()
                    .is_some_and(|t| t.count.saturating_add(t.offset) <= WORTH_FETCHING)
            };
            if !small_topn(right) {
                let mut lp = path.clone();
                lp.push(left);
                stack.push((left, lp));
            }
            if !small_topn(left) {
                let mut rp = path;
                rp.push(right);
                stack.push((right, rp));
            }
        } else if let Some(logical::Filter { input: child, .. }) =
            rel.downcast_ref::<logical::Filter>().copied()
        {
            let mut p = path;
            p.push(child);
            stack.push((child, p));
        } else if let Some(logical::Project { input: child, .. }) =
            rel.downcast_ref::<logical::Project>().copied()
        {
            let mut p = path;
            p.push(child);
            stack.push((child, p));
        }
    }

    // Evaluate each candidate TableScan path and pick the first one with enough deferrable wide columns.
    for path in paths {
        let scan = *path.last()?;
        let logical::CatalogScan {
            index: scan_idx,
            catalog,
            schema,
            table,
            columns: scan_cols,
            ..
        } = plan.node(scan).catalog_scan().copied()?;
        let scan_fields = plan.field_list(scan_cols).to_vec();
        if scan_fields.iter().any(|f| f.name == FILE_ROW_NUMBER) {
            continue;
        }
        // Trace each top projection slot through `projs` AND any Projects on `path`.
        let mut path_projs: Vec<NodeRef> = projs.clone();
        for &node in &path {
            if plan.node(node).is::<logical::Project>() {
                path_projs.push(node);
            }
        }
        let traced: Vec<Option<ColumnBinding>> =
            top_exprs.iter().map(|&e| trace_slot(plan, e, &path_projs)).collect();

        // Collect all columns of `scan_idx` required below TopN.
        let mut required: HashSet<u32> = HashSet::new();
        for &node in &path {
            let rel = plan.node(node);
            if let Some(logical::Join { conditions, .. }) =
                rel.downcast_ref::<logical::Join>().copied()
            {
                for &cond in plan.expr_list(conditions) {
                    walk::columns(plan, cond, &mut |b| {
                        if b.table == scan_idx {
                            required.insert(b.column);
                        }
                    });
                }
            } else if let Some(logical::Filter { predicate, .. }) =
                rel.downcast_ref::<logical::Filter>().copied()
            {
                walk::columns(plan, predicate, &mut |b| {
                    if b.table == scan_idx {
                        required.insert(b.column);
                    }
                });
            }
        }
        // Any column of `scan_idx` referenced inside a computed (non-passthrough) expression in
        // any intervening Project must stay available below TopN.
        for &p in &path_projs {
            if let Some(logical::Project { exprs, .. }) =
                plan.node(p).downcast_ref::<logical::Project>().copied()
            {
                for &expr in plan.expr_list(exprs) {
                    if plan.expr_as::<ColumnExpr>(expr).is_none() {
                        walk::columns(plan, expr, &mut |b| {
                            if b.table == scan_idx {
                                required.insert(b.column);
                            }
                        });
                    }
                }
            }
        }
        // Also mark any column of `scan_idx` referenced by TopN sort keys.
        for &slot in &sort_slots {
            if let Some(b) = traced.get(slot).copied().flatten()
                && b.table == scan_idx
            {
                required.insert(b.column);
            }
        }

        // Determine which top projection slots can be deferred to TableFetch.
        let mut deferred_cols: Vec<u32> = Vec::new();
        let mut slot_to_fetch_pos: HashMap<usize, usize> = HashMap::new();
        for (slot, b) in traced.iter().enumerate() {
            if sort_slots.contains(&slot) {
                continue;
            }
            if let Some(b) = b
                && b.table == scan_idx
                && !required.contains(&b.column)
            {
                let pos = match deferred_cols.iter().position(|&c| c == b.column) {
                    Some(pos) => pos,
                    None => {
                        let pos = deferred_cols.len();
                        deferred_cols.push(b.column);
                        pos
                    }
                };
                slot_to_fetch_pos.insert(slot, pos);
            }
        }
        let deferred_varchars = deferred_cols
            .iter()
            .filter(|&&c| scan_fields.get(c as usize).is_some_and(|f| f.ty == LogicalType::Varchar))
            .count();
        if deferred_cols.len() < 2
            || (deferred_varchars < 2 && deferred_cols.len() < WORTH_DEFERRING)
            || deferred_cols.len() >= scan_fields.len()
        {
            continue;
        }

        // Perform the rewrite!
        let mut carried = number(plan, scan)?;
        for &node in path.iter().rev().skip(1) {
            carried = carry(plan, node, carried);
        }
        for &node in projs.iter().rev().take(projs.len() - 1) {
            carried = carry(plan, node, carried);
        }

        // Narrow top projection: keep only non-deferred slots + carried file_row_number.
        let narrow_idx = walk::fresh_index(plan);
        let mut narrow_exprs: Vec<u32> = Vec::new();
        let mut narrow_names: Vec<u32> = Vec::new();
        let mut slot_to_narrow_pos: HashMap<usize, usize> = HashMap::new();
        for (slot, (&expr, &name)) in top_exprs.iter().zip(&top_names).enumerate() {
            if slot_to_fetch_pos.contains_key(&slot) {
                continue;
            }
            slot_to_narrow_pos.insert(slot, narrow_exprs.len());
            narrow_exprs.push(expr);
            narrow_names.push(name);
        }
        let row_pos = narrow_exprs.len() as u32;
        let row_expr = plan.add_expression_at(ColumnExpr::new(carried), LogicalType::BigInt, span);
        narrow_exprs.push(row_expr);
        narrow_names.push(plan.intern(FILE_ROW_NUMBER));
        let narrow_exprs_slice = plan.add_expr_list(&narrow_exprs);
        let narrow_names_slice = plan.add_name_list(&narrow_names);
        let narrow_proj = plan.add_node_at(
            logical::Project {
                input: proj_under,
                index: narrow_idx,
                exprs: narrow_exprs_slice,
                names: narrow_names_slice,
            },
            span,
        );

        // Rewrite TopN sort keys onto `narrow_idx`.
        let mut new_keys = Vec::with_capacity(ordering.len());
        for key in &ordering {
            let &ColumnExpr { binding } = plan.expr_as::<ColumnExpr>(key.expr)?;
            let new_col = *slot_to_narrow_pos.get(&(binding.column as usize))? as u32;
            let ty = plan.expr_type(key.expr).clone();
            let expr_span = plan.expr_span(key.expr);
            let expr = plan.add_expression_at(
                ColumnExpr::new(ColumnBinding::new(narrow_idx, new_col)),
                ty,
                expr_span,
            );
            new_keys.push(SortKey {
                expr,
                descending: key.descending,
                nulls_first: key.nulls_first,
            });
        }
        let new_keys_slice = plan.add_sort_keys(&new_keys);
        let new_topn = plan.add_node_at(
            logical::TopN { input: narrow_proj, keys: new_keys_slice, count, offset },
            span,
        );

        // TableFetch above TopN preserving input columns (`keep_input: true`).
        let fetch_idx = walk::fresh_index(plan);
        let fetched_cols = fields(plan, scan, &deferred_cols);
        let ordinal = plan.add_expression_at(
            ColumnExpr::new(ColumnBinding::new(narrow_idx, row_pos)),
            LogicalType::BigInt,
            span,
        );
        let fetched = plan.add_node_at(
            logical::TableFetch {
                input: new_topn,
                index: fetch_idx,
                catalog,
                schema,
                table,
                columns: fetched_cols,
                row: ordinal,
                keep_input: true,
            },
            span,
        );

        // Final Project restoring the original `top_proj_idx`, column order, and names.
        let mut final_exprs = Vec::with_capacity(top_exprs.len());
        for (slot, &orig_expr) in top_exprs.iter().enumerate() {
            let ty = plan.expr_type(orig_expr).clone();
            let expr_span = plan.expr_span(orig_expr);
            let binding = if let Some(&fpos) = slot_to_fetch_pos.get(&slot) {
                ColumnBinding::new(fetch_idx, fpos as u32)
            } else {
                let npos = *slot_to_narrow_pos.get(&slot)?;
                ColumnBinding::new(narrow_idx, npos as u32)
            };
            final_exprs.push(plan.add_expression_at(ColumnExpr::new(binding), ty, expr_span));
        }
        let final_exprs_slice = plan.add_expr_list(&final_exprs);
        let final_proj = plan.add_node_at(
            logical::Project {
                input: fetched,
                index: top_proj_idx,
                exprs: final_exprs_slice,
                names: top_names_slice,
            },
            span,
        );
        return Some(final_proj);
    }
    None
}

/// The table index of the raw file row.
fn file_index(plan: &Plan, scan: NodeRef) -> Option<u32> {
    {
        let matched_relation = plan.node(scan);

        if let Some((index,)) = matched_relation
            .function_scan()
            .copied()
            .map(|logical::TableFunction { index, .. }| (index,))
            .or_else(|| {
                matched_relation
                    .catalog_scan()
                    .copied()
                    .map(|logical::CatalogScan { index, .. }| (index,))
            })
        {
            Some(index)
        } else {
            None
        }
    }
}

/// The width of the file row a scan produces before an ordinal is appended to it.
fn file_width(plan: &Plan, scan: NodeRef) -> Option<usize> {
    {
        let matched_relation = plan.node(scan);

        if let Some((columns,)) = matched_relation
            .function_scan()
            .copied()
            .map(|logical::TableFunction { columns, .. }| (columns,))
            .or_else(|| {
                matched_relation
                    .catalog_scan()
                    .copied()
                    .map(|logical::CatalogScan { columns, .. }| (columns,))
            })
        {
            Some(
                plan.field_list(columns)
                    .iter()
                    .filter(|field| field.name != FILE_ROW_NUMBER)
                    .count(),
            )
        } else {
            None
        }
    }
}

/// The projections that turn a raw file row into the row the top N used to produce.
fn projects(
    plan: &Plan,
    chain: &[NodeRef],
    outer_index: u32,
    outer_exprs: &[u32],
    outer_names: &[u32],
) -> Vec<(u32, Vec<u32>, Vec<u32>)> {
    let mut found = Vec::new();
    for &node in chain.iter().rev() {
        if let Some(logical::Project { index, exprs, names, .. }) =
            (plan.node(node)).downcast_ref::<logical::Project>().copied()
        {
            found.push((index, plan.expr_list(exprs).to_vec(), plan.name_list(names).to_vec()));
        }
    }
    found.push((outer_index, outer_exprs.to_vec(), outer_names.to_vec()));
    found
}

/// Whether every computed projection can be rebuilt from the file row below it.
fn replayable(plan: &Plan, scan_index: u32, projects: &[(u32, Vec<u32>, Vec<u32>)]) -> bool {
    let mut tables = HashSet::from([scan_index]);
    for (index, exprs, _) in projects {
        for &expr in exprs {
            let mut missing = false;
            walk::columns(plan, expr, &mut |binding| missing |= !tables.contains(&binding.table));
            if missing {
                return false;
            }
        }
        tables.insert(*index);
    }
    true
}

/// Rebuilds deferred computed projections over the raw rows a fetch returned.
fn replay(
    plan: &mut Plan,
    mut input: NodeRef,
    fetched_index: u32,
    scan_index: u32,
    projects: Vec<(u32, Vec<u32>, Vec<u32>)>,
) -> NodeRef {
    let mut tables = HashMap::from([(scan_index, fetched_index)]);
    let count = projects.len();
    for (at, (old_index, exprs, names)) in projects.into_iter().enumerate() {
        let rewritten: Vec<u32> =
            exprs.into_iter().map(|expr| rebase(plan, expr, &tables)).collect();
        let exprs = plan.add_expr_list(&rewritten);
        let names = plan.add_name_list(&names);
        let index = if at + 1 == count { old_index } else { walk::fresh_index(plan) };
        input = plan.add_node(logical::Project { input, index, exprs, names });
        tables.insert(old_index, index);
    }
    input
}

/// Copies one expression while changing the table indexes of its column references.
fn rebase(plan: &mut Plan, expr: u32, tables: &HashMap<u32, u32>) -> u32 {
    if let Some(&ColumnExpr { binding }) = plan.expr_as::<ColumnExpr>(expr) {
        let table = tables.get(&binding.table).copied().unwrap_or(binding.table);
        let ty = plan.expr_type(expr).clone();
        let span = plan.expr_span(expr);
        return plan.add_expression_at(
            ColumnExpr::new(ColumnBinding::new(table, binding.column)),
            ty,
            span,
        );
    }
    walk::rebuild(plan, expr, &mut |plan, child| rebase(plan, child, tables))
}

/// The table index of the projection this pass just built.
fn narrow_index(plan: &Plan, node: NodeRef) -> u32 {
    plan.node(node).table_index().unwrap_or(0)
}

/// The projection that goes under the top N: the ordering columns and then the ordinal.
fn narrow(
    plan: &mut Plan,
    input: NodeRef,
    wanted: &[(u32, u32)],
    row: u32,
    span: brew_common::Span,
) -> NodeRef {
    let index = walk::fresh_index(plan);
    let mut exprs: Vec<u32> = wanted.iter().map(|&(expr, _)| expr).collect();
    let mut names: Vec<u32> = wanted.iter().map(|&(_, name)| name).collect();
    exprs.push(row);
    names.push(plan.intern(FILE_ROW_NUMBER));
    let exprs = plan.add_expr_list(&exprs);
    let names = plan.add_name_list(&names);
    plan.add_node_at(logical::Project { input, index, exprs, names }, span)
}

/// The top N over the narrowed projection, ordering by the columns it now produces.
fn top(
    plan: &mut Plan,
    input: NodeRef,
    ordering: &[SortKey],
    count: u64,
    offset: u64,
    span: brew_common::Span,
) -> NodeRef {
    let index = narrow_index(plan, input);
    let mut keys = Vec::with_capacity(ordering.len());
    for (at, key) in ordering.iter().enumerate() {
        let column = u32::try_from(at).unwrap_or(u32::MAX);
        let ty = plan.expr_type(key.expr).clone();
        let expr_span = plan.expr_span(key.expr);
        let expr = plan.add_expression_at(
            ColumnExpr::new(ColumnBinding::new(index, column)),
            ty,
            expr_span,
        );
        keys.push(SortKey { expr, descending: key.descending, nulls_first: key.nulls_first });
    }
    let keys = plan.add_sort_keys(&keys);
    plan.add_node_at(logical::TopN { input, keys, count, offset }, span)
}

/// The fields the fetch produces, which are the file's own for the columns it was asked for.
fn fields(plan: &mut Plan, scan: NodeRef, columns: &[u32]) -> Slice {
    let held = {
        let matched_relation = plan.node(scan);

        if let Some((columns,)) = matched_relation
            .function_scan()
            .copied()
            .map(|logical::TableFunction { columns, .. }| (columns,))
            .or_else(|| {
                matched_relation
                    .catalog_scan()
                    .copied()
                    .map(|logical::CatalogScan { columns, .. }| (columns,))
            })
        {
            plan.field_list(columns).to_vec()
        } else {
            Vec::new()
        }
    };
    let wanted: Vec<Field> =
        columns.iter().filter_map(|&at| held.get(at as usize).cloned()).collect();
    plan.add_fields(&wanted)
}

/// The straight run of one input operators from `at` down to a table function, when that is what
/// is there.
///
/// A join, a set operation, an aggregate or a base table stops it, because none of those is a file
/// whose rows have an ordinal.
fn chain(plan: &Plan, at: NodeRef) -> Option<Vec<NodeRef>> {
    let mut found = vec![at];
    let mut node = at;
    loop {
        {
            let matched_relation = plan.node(node);

            if (matched_relation.function_scan().is_some())
                || (matched_relation.catalog_scan().is_some())
            {
                return Some(found);
            } else if let Some((input,)) = matched_relation
                .downcast_ref::<logical::Project>()
                .copied()
                .map(|logical::Project { input, .. }| (input,))
                .or_else(|| {
                    matched_relation
                        .downcast_ref::<logical::Filter>()
                        .copied()
                        .map(|logical::Filter { input, .. }| (input,))
                })
                .or_else(|| {
                    matched_relation
                        .downcast_ref::<logical::Sort>()
                        .copied()
                        .map(|logical::Sort { input, .. }| (input,))
                })
                .or_else(|| {
                    matched_relation
                        .downcast_ref::<logical::Limit>()
                        .copied()
                        .map(|logical::Limit { input, .. }| (input,))
                })
                .or_else(|| {
                    matched_relation
                        .downcast_ref::<logical::TopN>()
                        .copied()
                        .map(|logical::TopN { input, .. }| (input,))
                })
                .or_else(|| {
                    matched_relation
                        .downcast_ref::<logical::Distinct>()
                        .copied()
                        .map(|logical::Distinct { input, .. }| (input,))
                })
            {
                {
                    node = input;
                    found.push(node);
                }
            } else {
                return None;
            }
        }
    }
}

/// Which file column each of `exprs` is, when every one of them is one.
///
/// `exprs` are the projection's expressions, so they are written against the first node of the
/// chain rather than against the projection itself. Each one is followed down the chain a
/// projection at a time until it lands on the table function, and anything that is not a bare
/// column on the way gives up on the whole rewrite.
fn file_columns(plan: &Plan, chain: &[NodeRef], exprs: &[u32]) -> Option<Vec<u32>> {
    let mut carried = Vec::with_capacity(exprs.len());
    for &expr in exprs {
        carried.push(plan.expr_as::<ColumnExpr>(expr)?.binding);
    }
    for &node in chain {
        {
            let matched_relation = plan.node(node);

            if let Some(logical::Project { index, exprs, .. }) =
                matched_relation.downcast_ref::<logical::Project>().copied()
            {
                {
                    let held = plan.expr_list(exprs);
                    let mut next = Vec::with_capacity(carried.len());
                    for binding in &carried {
                        if binding.table != index {
                            return None;
                        }
                        next.push(
                            plan.expr_as::<ColumnExpr>(*held.get(binding.column as usize)?)?
                                .binding,
                        );
                    }
                    carried = next;
                }
            } else if let Some((index,)) = matched_relation
                .function_scan()
                .copied()
                .map(|logical::TableFunction { index, .. }| (index,))
                .or_else(|| {
                    matched_relation
                        .catalog_scan()
                        .copied()
                        .map(|logical::CatalogScan { index, .. }| (index,))
                })
            {
                {
                    if carried.iter().any(|binding| binding.table != index) {
                        return None;
                    }
                    return Some(carried.into_iter().map(|binding| binding.column).collect());
                };
            } else {
                {}
            }
        }
    }
    None
}

/// Turns `file_row_number` on for a scan and hands back the column it now produces.
///
/// Nothing when the scan is not a single file `read_parquet`, or when it already produces a column
/// of that name, since the reader reads the last column being called that as the one it counted.
fn number(plan: &mut Plan, scan: NodeRef) -> Option<ColumnBinding> {
    if let Some(logical::CatalogScan { index, columns, .. }) =
        (plan.node(scan)).catalog_scan().copied()
    {
        let mut fields = plan.field_list(columns).to_vec();
        if fields.iter().any(|field| field.name == FILE_ROW_NUMBER) {
            return None;
        }
        let at = u32::try_from(fields.len()).ok()?;
        fields.push(Field::required(FILE_ROW_NUMBER.to_string(), LogicalType::BigInt));
        let widened = plan.add_fields(&fields);
        {
            if let Some(logical::CatalogScan { columns, .. }) =
                (plan.node_mut(scan)).catalog_scan_mut()
            {
                *columns = widened
            } else {
                return None;
            }
        }
        return Some(ColumnBinding::new(index, at));
    }
    // A column after the ordinality would take its place as the last.
    let logical::TableFunction {
        index,
        execution: Some(brew_functions::table::TableExecution::Storage { row_fetch: true }),
        function: _,
        args,
        options,
        settings,
        columns,
        ordinality: false,
    } = (plan.node(scan)).function_scan().copied()?
    else {
        return None;
    };
    if plan.expr_list(args).len() != 1 {
        return None;
    }
    // A filename or a partition column is not in the file, so the fetch could not read it back.
    let extra = |name: &u32| matches!(plan.string(*name), "filename" | "hive_partitioning");
    if plan.name_list(options).iter().any(extra) {
        return None;
    }
    let mut fields = plan.field_list(columns).to_vec();
    if fields.iter().any(|field| field.name == FILE_ROW_NUMBER) {
        return None;
    }
    let at = u32::try_from(fields.len()).ok()?;
    fields.push(Field::required(FILE_ROW_NUMBER.to_string(), LogicalType::BigInt));
    if let Some(bound) = plan.bound_scan_mut(index) {
        // The ordinal is appended to the original storage schema, even if earlier pruning
        // has already narrowed the logical output.
        let widened = bound.storage.file_access()?.with_row_number()?;
        bound.request.columns.push(bound.storage.schema().len());
        bound.request.count_only = false;
        bound.storage = widened;
    }
    let widened = plan.add_fields(&fields);

    let mut names = plan.name_list(options).to_vec();
    let mut values = plan.expr_list(settings).to_vec();
    names.push(plan.intern(FILE_ROW_NUMBER));
    let span = plan.node_span(scan);
    let value = plan.add_value(Value::Boolean(true));
    values.push(plan.add_expression_at(ConstantExpr::new(value), LogicalType::Boolean, span));
    let named = plan.add_name_list(&names);
    let given = plan.add_expr_list(&values);

    {
        if let Some(logical::TableFunction { columns, options, settings, .. }) =
            (plan.node_mut(scan)).function_scan_mut()
        {
            {
                *columns = widened;
                *options = named;
                *settings = given;
            }
        } else {
            return None;
        }
    }
    Some(ColumnBinding::new(index, at))
}

/// Carries the ordinal through one node of the chain, appending a column where the node has any.
fn carry(plan: &mut Plan, node: NodeRef, below: ColumnBinding) -> ColumnBinding {
    let Some(logical::Project { index, exprs, names, .. }) =
        (plan.node(node)).downcast_ref::<logical::Project>().copied()
    else {
        return below;
    };
    let mut held = plan.expr_list(exprs).to_vec();
    let mut labels = plan.name_list(names).to_vec();
    let at = u32::try_from(held.len()).unwrap_or(u32::MAX);
    let span = plan.node_span(node);
    held.push(plan.add_expression_at(ColumnExpr::new(below), LogicalType::BigInt, span));
    labels.push(plan.intern(FILE_ROW_NUMBER));
    let widened = plan.add_expr_list(&held);
    let renamed = plan.add_name_list(&labels);
    {
        if let Some(logical::Project { exprs, names, .. }) =
            (plan.node_mut(node)).downcast_mut::<logical::Project>()
        {
            {
                *exprs = widened;
                *names = renamed;
            }
        } else {
            return below;
        }
    }
    ColumnBinding::new(index, at)
}

#[cfg(test)]
mod tests {
    use crate::plan::Plan;

    use super::defer;

    #[derive(Debug)]
    struct WideReader;
    impl brew_functions::table::TableFunction for WideReader {
        fn name(&self) -> &str {
            "wide_reader"
        }
        fn declaration(&self) -> Option<brew_functions::table::TableDeclaration> {
            use brew_functions::table::{TableDeclaration, TableExecution};
            Some(TableDeclaration::new("wide_reader", TableExecution::Storage { row_fetch: true }))
        }
    }
    /// A wide `wide_reader` with a top N over it, in the shape a view expansion leaves.
    ///
    /// `columns` names the file's columns and `keys` is what the top N orders by, written as the
    /// sort key text a dump uses.
    fn wide(columns: &[&str], keys: &str, extra: &str) -> String {
        let schema: Vec<String> = columns.iter().map(|name| format!("{name}::INTEGER")).collect();
        let project: Vec<String> = columns
            .iter()
            .enumerate()
            .map(|(at, name)| format!("#1.{at}::INTEGER AS {name}"))
            .collect();
        let above: Vec<String> = columns
            .iter()
            .enumerate()
            .map(|(at, name)| format!("#3.{at}::INTEGER AS {name}"))
            .collect();
        format!(
            "Project #9 [{}]\n  TopN 10 offset 0 [{keys}]\n    Project #3 [{}]\n{extra}      \
             TableFunction wide_reader args=['hits.parquet'::VARCHAR] #1 [{}]\n",
            above.join(", "),
            project.join(", "),
            schema.join(", ")
        )
    }

    /// What the plan a text prints looks like once the pass has run over it.
    fn deferred(text: &str) -> String {
        let mut registry = brew_functions::registry::FunctionRegistry::default();
        registry.register_table_definition(std::sync::Arc::new(WideReader)).unwrap();
        let mut plan = Plan::parse_using(text, registry.view().tables())
            .unwrap_or_else(|error| panic!("{text} did not parse: {error}"));
        defer(&mut plan);
        plan.validate().unwrap_or_else(|error| panic!("{text} did not stay valid: {error}"));
        plan.to_string()
    }

    const TEN: [&str; 10] = ["a", "b", "c", "d", "e", "f", "g", "h", "i", "j"];

    #[test]
    fn a_top_n_over_a_wide_scan_keeps_the_ordering_column_and_fetches_the_rest() {
        let out = deferred(&wide(&TEN, "#3.1::INTEGER ASC NULLS LAST", ""));
        assert!(out.contains("Fetch args=['hits.parquet'::VARCHAR]"), "{out}");
        assert!(out.contains("file_row_number=TRUE"), "{out}");
        // The scan is down to the ordering column and the ordinal, which is what the whole rewrite
        // is for. Nine columns of ten are no longer read to answer a question about one.
        assert!(out.contains("#1 [b::INTEGER, file_row_number::BIGINT]"), "{out}");
    }

    #[test]
    fn the_answer_still_has_the_columns_the_query_asked_for() {
        let out = deferred(&wide(&TEN, "#3.0::INTEGER ASC NULLS LAST", ""));
        let fetched = out.lines().find(|line| line.contains("Fetch")).unwrap_or_default();
        for name in TEN {
            assert!(fetched.contains(&format!("{name}::INTEGER")), "{name} missing from {out}");
        }
    }

    #[test]
    fn a_filter_between_the_scan_and_the_top_n_comes_along() {
        let text = wide(&TEN, "#3.0::INTEGER ASC NULLS LAST", "").replace(
            "      TableFunction",
            "      Filter (#1.9::INTEGER = 5::INTEGER)::BOOLEAN\n        TableFunction",
        );
        let out = deferred(&text);
        assert!(out.contains("Fetch args="), "{out}");
        // The filter's column is read under the top N as well as the ordering one, because a row
        // that the filter drops is a row the top N never sees.
        assert!(out.contains("#1 [a::INTEGER, j::INTEGER, file_row_number::BIGINT]"), "{out}");
    }

    #[test]
    fn computed_file_columns_are_replayed_after_the_fetch() {
        let text = wide(&TEN, "#3.1::BIGINT ASC NULLS LAST", "")
            .replace("#1.1::INTEGER AS b", "CAST(#1.1::INTEGER)::BIGINT AS b");
        let out = deferred(&text);
        assert!(out.contains("Fetch args="), "{out}");
        assert!(out.contains("CAST(#"), "{out}");
        assert!(out.contains("[b::INTEGER, file_row_number::BIGINT]"), "{out}");
        assert!(out.lines().next().is_some_and(|line| line.starts_with("Project #9")), "{out}");
    }

    #[test]
    fn a_scan_that_is_not_much_wider_than_the_ordering_is_left_alone() {
        let text = wide(&["a", "b", "c"], "#3.0::INTEGER ASC NULLS LAST", "");
        assert!(!deferred(&text).contains("Fetch"), "{text}");
    }

    #[test]
    fn a_limit_too_large_to_be_worth_fetching_for_is_left_alone() {
        let text = wide(&TEN, "#3.0::INTEGER ASC NULLS LAST", "").replace("TopN 10", "TopN 100000");
        assert!(!deferred(&text).contains("Fetch"), "{text}");
    }

    #[test]
    fn an_ordering_that_is_not_a_bare_column_is_left_alone() {
        let text = wide(&TEN, "CAST(#3.0::INTEGER)::BIGINT ASC NULLS LAST", "");
        assert!(!deferred(&text).contains("Fetch"), "{text}");
    }

    #[test]
    fn a_top_n_over_a_base_table_fetches_wide_rows_after_the_limit() {
        let text = wide(&TEN, "#3.0::INTEGER ASC NULLS LAST", "").replace(
            "TableFunction wide_reader args=['hits.parquet'::VARCHAR] #1",
            "TableScan memory.main.t AS t #1",
        );
        let out = deferred(&text);
        assert!(out.contains("TableFetch memory.main.t"), "{out}");
        assert!(out.contains("file_row_number::BIGINT"), "{out}");
    }

    #[test]
    fn running_it_twice_is_running_it_once() {
        let once = deferred(&wide(&TEN, "#3.0::INTEGER ASC NULLS LAST", ""));
        assert_eq!(deferred(&once), once);
    }

    #[test]
    fn a_top_n_over_inner_joins_defers_wide_varchar_columns_with_keep_input() {
        let text = concat!(
            "TopN 20 offset 0 [#5.2::BIGINT DESC NULLS LAST]\n",
            "  Project #5 [#4.0::BIGINT AS ck, #4.1::VARCHAR AS name, #4.4::BIGINT AS rev, #4.2::VARCHAR AS addr, #4.3::VARCHAR AS comment]\n",
            "    Project #4 [#0.0::BIGINT AS c0, #0.1::VARCHAR AS c1, #0.2::VARCHAR AS c2, #0.3::VARCHAR AS c3, #1.1::BIGINT AS c4]\n",
            "      Join INNER on=[(#0.0::BIGINT = #1.0::BIGINT)::BOOLEAN]\n",
            "        TableScan memory.main.customer AS customer #0 [ck::BIGINT, name::VARCHAR, addr::VARCHAR, comment::VARCHAR]\n",
            "        TableScan memory.main.totals AS totals #1 [ck::BIGINT, rev::BIGINT]\n",
        );
        let once = deferred(text);
        assert!(once.contains("TableFetch memory.main.customer"), "{once}");
        assert!(once.contains("keep_input"), "{once}");
        assert!(once.contains("file_row_number::BIGINT"), "{once}");
        assert!(
            once.contains("TableScan memory.main.customer AS customer #0 [ck::BIGINT, file_row_number::BIGINT]"),
            "{once}"
        );
        assert_eq!(deferred(&once), once, "rewrite must be idempotent");
    }
}
