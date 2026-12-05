//! Transitional planning implementation; see README.md for removal owners.

use brew_catalog::Catalog;
use brew_common::{Result, Session};
use brew_storage_native::graph::Edge;
use brew_logical_planner::Plan;

use crate::adapters::*;

/// A query bound and then optimized, which is the plan that runs.
///
/// What [`Database::plan`] dumps, and it optimizes rather than stopping at the bound plan because a
/// dump of the bound plan next to a run of the optimized one would make the dump a description of
/// something nobody executes, which is the one thing a plan dump must not be. `EXPLAIN` and the
/// query path do the same two steps in that order for the same reason.
pub(crate) fn planned(
    sql: &str,
    catalog: &Catalog,
    context: &brew_logical_planner::optimizer::pass::Context,
    session: &Session,
    functions: brew_expr::function::FunctionView,
) -> Result<Plan> {
    let ast = crate::dialects::duckdb()
        .parse_with_case(
            sql,
            brew_parser::dialect::ParseMode::Strict,
            session.semantics().identifier_case(),
        )?
        .ast;
    let parameters = brew_logical_planner::bind::Parameters::new().with_functions(functions);
    let mut plan = brew_logical_planner::bind::bind_with(&ast, catalog, &parameters, session)?;
    brew_logical_planner::optimizer::optimize_with(&mut plan, context)?;
    Ok(plan)
}

/// The header of the forward link the child's file holds for that relationship, built against that
/// parent, which says whether every child row found a parent through it and which form it took.
///
/// The same question `brew_links()` answers in its stored columns, asked here for one relationship
/// at a time. `None` is no link, a header whose `linked` is short of its `children` is a link some
/// of whose children matched nothing, and one where they agree is both certificates of
/// `docs/specs/stats/07-graph-statistics.md` section 7.3. Totality is read off the link's header rather
/// than out of the degree section beside it, because the link counted the children on its way to
/// being written and a file from before that section existed still answers.
///
/// Both tables have to be in the same file, because a row id is a position in a table and a link
/// that named a parent in another file would only be resolvable by a reader that had both open and
/// had checked that neither had moved. The binding check inside `stored_link_counts` is what catches a
/// parent that was rewritten since the link was built.
pub(crate) fn stored_link(
    catalog: &Catalog,
    child: (&str, &[String]),
    parent: (&str, &[String]),
) -> Option<brew_storage_native::graph_model::link::Counts> {
    on_edge(catalog, child, parent, brew_storage_native::graph::stored_link_counts)
}

/// The children and the ones that found a parent, as the build counted them for a relationship it
/// measured, when its link was not kept.
///
/// What [`stored_link`] reads off a link's header, read off the counts the build keeps for every
/// relationship it measured, under the same binding check.
pub(crate) fn measured_link(
    catalog: &Catalog,
    child: (&str, &[String]),
    parent: (&str, &[String]),
) -> Option<(u64, u64)> {
    on_edge(catalog, child, parent, brew_storage_native::graph::measured_counts)
}

/// What `read` finds in the child's file for the relationship between those columns, when both
/// tables are native and both keys resolve.
pub(crate) fn on_edge<T>(
    catalog: &Catalog,
    child: (&str, &[String]),
    parent: (&str, &[String]),
    read: impl FnOnce(&brew_storage_native::Reader, &brew_storage_native::Reader, &Edge) -> Option<T>,
) -> Option<T> {
    let child_table = table_named(catalog, child.0)?;
    let parent_table = table_named(catalog, parent.0)?;
    let (Some(child_rows), Some(parent_rows)) = (
        child_table.rows().stored().and_then(brew_storage_native::native_reader),
        parent_table.rows().stored().and_then(brew_storage_native::native_reader),
    ) else {
        return None;
    };
    let (Some(child_column), Some(parent_column)) =
        (key_in(child_table, child.1), key_in(parent_table, parent.1))
    else {
        return None;
    };
    let edge = Edge {
        child: child_table.name().table.clone(),
        child_column,
        parent: parent_table.name().table.clone(),
        parent_column,
    };
    read(child_rows, parent_rows, &edge)
}

/// The spans the child's file measured for a relationship over one column, by column name.
///
/// Only asked for a relationship [`stored_link`] found, so the link's binding has already been
/// checked against the parent as it is now. A span names its columns by position, which is what the
/// file stores, and the plan names them, so they are turned into names here against the tables the
/// positions were measured in.
pub(crate) fn stored_spans(
    catalog: &Catalog,
    child: (&str, &String),
    parent: (&str, &String),
) -> Vec<brew_logical_planner::optimizer::link::Span> {
    let (Some(child_table), Some(parent_table)) =
        (table_named(catalog, child.0), table_named(catalog, parent.0))
    else {
        return Vec::new();
    };
    let (Some(child_rows), Some(parent_rows)) = (
        child_table.rows().stored().and_then(brew_storage_native::native_reader),
        parent_table.rows().stored().and_then(brew_storage_native::native_reader),
    ) else {
        return Vec::new();
    };
    let Some(child_column) = key_in(child_table, std::slice::from_ref(child.1)) else {
        return Vec::new();
    };
    let (child_fields, parent_fields) = (child_rows.table().fields(), parent_rows.table().fields());
    brew_storage_native::graph::stored_spans(child_rows, child_column)
        .into_iter()
        .filter_map(|span| {
            let child = child_fields.get(span.child as usize)?;
            let parent = parent_fields.get(span.parent as usize)?;
            Some(brew_logical_planner::optimizer::link::Span {
                child_column: child.name.clone(),
                parent_column: parent.name.clone(),
                low: span.low,
                high: span.high,
                onto_parent: span.onto_parent,
                onto_child: span.onto_child,
            })
        })
        .collect()
}

/// Whether the parent's file holds a key map over its key column, which says the column is a key.
pub(crate) fn parent_keyed(catalog: &Catalog, table: &str, columns: &[String]) -> bool {
    let Some(table) = table_named(catalog, table) else { return false };
    let Some(rows) = table.rows().stored().and_then(brew_storage_native::native_reader) else { return false };
    key_in(table, columns).is_some_and(|column| brew_storage_native::graph::holds_key_map(rows, column))
}

/// Whether the parent holds a key map over these columns in the identity form, which a join can
/// find a parent row through from the child's key alone.
pub(crate) fn parent_identity(catalog: &Catalog, table: &str, columns: &[String]) -> bool {
    let Some(table) = table_named(catalog, table) else { return false };
    let Some(rows) = table.rows().stored().and_then(brew_storage_native::native_reader) else { return false };
    key_in(table, columns)
        .is_some_and(|column| brew_storage_native::graph::holds_identity_key_map(rows, column))
}

/// The first table of that name in any schema of any database.
///
/// A relationship names a table and not a qualified name, because the `graph_links` grammar has no
/// dot in it and the tables of one benchmark are in one schema. A name that is ambiguous across two
/// databases resolves to the first, which is the order `duckdb_tables()` lists them in.
pub(crate) fn table_named<'a>(catalog: &'a Catalog, name: &str) -> Option<&'a brew_catalog::Table> {
    catalog.tables().into_iter().find(|table| table.name().table.eq_ignore_ascii_case(name))
}
