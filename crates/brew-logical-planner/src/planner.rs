//! Unified logical planning facade ([`LogicalPlanner`]) and catalog graph-relationship discovery.
//!
//! Coordinates SQL dialect parsing, binding, and logical optimization inside `brew-logical-planner`
//! rather than splitting planning entry points across `brew-engine`.

use brew_catalog::{Catalog, TableMeta};
use brew_common::{Result, Session};
use brew_functions::common::FunctionView;
use brew_parser::ast::Ast;
use brew_parser::dialect::{ParseMode, SqlDialect};
use brew_storage::TableResolver;
use brew_storage::graph_model::{self, Edge, Relationship, Side, columns_of, key_of, parse_links};
use brew_storage::persisted::ColumnarSnapshot;

use crate::bind::{BindContext, Binder, Parameters, StatementContext};
use crate::optimizer::link::{Linked, Span};
use crate::optimizer::optimize_with;
use crate::optimizer::pass::Context as OptimizerContext;
use crate::plan::Plan;
use brew_parser::statement::{SqlStatement, from_ast, single_statement};

/// High-level logical planner coordinating parse → bind → optimize over a [`SqlDialect`].
#[derive(Debug, Clone, Copy, Default)]
pub struct LogicalPlanner;

impl LogicalPlanner {
    /// Parses `sql` with `dialect`, binds it against `catalog`, and optimizes the resulting
    /// logical [`Plan`].
    ///
    /// # Errors
    /// Returns a parse, bind, or optimization error if any stage fails.
    pub fn plan_sql(
        sql: &str,
        dialect: &dyn SqlDialect,
        catalog: &Catalog,
        context: &OptimizerContext,
        session: &Session,
        functions: FunctionView,
    ) -> Result<Plan> {
        let statements = dialect
            .parse_statements_with_case(
                sql,
                ParseMode::Strict,
                session.semantics().identifier_case(),
            )?
            .statements;
        let bind =
            BindContext::new(catalog, session).with_dialect(dialect).with_functions(functions);
        Self::plan_statement(single_statement(&statements)?, &bind, context)
    }

    /// Binds an already-parsed [`Ast`] against `catalog` and runs the logical optimizer.
    ///
    /// # Errors
    /// Returns a bind or optimization error if either stage fails.
    pub fn plan_ast(
        ast: &Ast,
        catalog: &Catalog,
        context: &OptimizerContext,
        session: &Session,
        functions: FunctionView,
    ) -> Result<Plan> {
        let statements = from_ast(ast.clone());
        let bind = BindContext::new(catalog, session).with_functions(functions);
        Self::plan_statement(single_statement(&statements)?, &bind, context)
    }

    fn plan_statement(
        stmt: &dyn SqlStatement,
        bind: &BindContext<'_>,
        context: &OptimizerContext,
    ) -> Result<Plan> {
        let parameters = Parameters::new();
        let ctx = StatementContext::new(bind, &parameters);
        let mut plan = Binder::bind(&ctx, stmt)?.into_query()?;
        optimize_with(&mut plan, context)?;
        Ok(plan)
    }
}

fn persisted_of<'a>(
    tables: Option<&dyn TableResolver<'a>>,
    meta: &TableMeta,
) -> Option<&'a dyn ColumnarSnapshot> {
    let name = meta.name();
    tables?
        .resolve_table(&name.catalog, &name.schema, &name.table)
        .ok()?
        .row_storage()?
        .rows()
        .stored()
}

/// Discovers all declared and persisted graph relationships in `catalog` (combining `graph_links`
/// declarations and stored relationship metadata) and builds the optimizer's [`Linked`] facts.
#[must_use]
pub fn related(
    catalog: &Catalog,
    declared: &str,
    tables: Option<&dyn TableResolver<'_>>,
) -> Vec<Linked> {
    let mut found = Vec::new();
    for link in known_relationships(catalog, declared, tables) {
        let (child_keys, parent_keys) = (&link.child.columns, &link.parent.columns);
        let (Some(child_key), Some(parent_key)) = (child_keys.first(), parent_keys.first()) else {
            continue;
        };
        let second = match (&child_keys[1..], &parent_keys[1..]) {
            ([], []) => None,
            ([child], [parent]) => Some((child, parent)),
            _ => continue,
        };
        let built = stored_link(
            catalog,
            tables,
            (&link.child.table, child_keys),
            (&link.parent.table, parent_keys),
        );
        let sides = (&link.child.table, child_key, &link.parent.table, parent_key);
        let counted = if built.is_none() && second.is_none() {
            measured_link(
                catalog,
                tables,
                (&link.child.table, child_keys),
                (&link.parent.table, parent_keys),
            )
        } else {
            None
        };
        let linked = match built {
            Some(head) if head.linked == head.children => {
                Linked::verified(sides.0, sides.1, sides.2, sides.3)
            }
            Some(_) => Linked::built(sides.0, sides.1, sides.2, sides.3),
            None if counted.is_some_and(|(children, linked)| linked == children) => {
                Linked::certified(sides.0, sides.1, sides.2, sides.3)
            }
            None => Linked::declared(sides.0, sides.1, sides.2, sides.3),
        };
        let linked = match built {
            Some(head) if head.form == graph_model::link::Form::Monotone => linked.monotone(),
            _ => linked,
        };
        let linked = if built.is_some() && second.is_none() {
            linked.spanned(stored_spans(
                catalog,
                tables,
                (&link.child.table, child_key),
                (&link.parent.table, parent_key),
            ))
        } else {
            linked
        };
        found.push(match second {
            Some((child, parent)) => linked.and(child, parent),
            None if parent_identity(catalog, tables, &link.parent.table, parent_keys) => {
                linked.identity()
            }
            None if parent_keyed(catalog, tables, &link.parent.table, parent_keys) => {
                linked.keyed()
            }
            None => linked,
        });
    }
    found
}

/// Returns every declared foreign-key / `graph_links` relationship plus any stored relationship
/// recorded in persisted table metadata.
#[must_use]
pub fn known_relationships(
    catalog: &Catalog,
    setting: &str,
    tables: Option<&dyn TableResolver<'_>>,
) -> Vec<Relationship> {
    let mut known = declared_relationships(catalog, setting);
    for table in catalog.tables() {
        let Some(rows) = persisted_of(tables, table) else { continue };
        for (child_key, parent, parent_key) in rows.stored_relationships() {
            let Some(parent) = table_named(catalog, &parent) else { continue };
            let names = |on: &TableMeta, key: usize| {
                columns_of(key)
                    .into_iter()
                    .map(|at| on.columns().get(at).map(|field| field.name.clone()))
                    .collect::<Option<Vec<String>>>()
            };
            let (Some(child_columns), Some(parent_columns)) =
                (names(table, child_key), names(parent, parent_key))
            else {
                continue;
            };
            let (Ok(child), Ok(parent)) = (
                Side::composite(table.name().table.clone(), child_columns),
                Side::composite(parent.name().table.clone(), parent_columns),
            ) else {
                continue;
            };
            let Ok(link) = Relationship::declare(child, parent) else { continue };
            if !same_relationship_listed(&known, &link) {
                known.push(link);
            }
        }
    }
    known
}

fn declared_relationships(catalog: &Catalog, setting: &str) -> Vec<Relationship> {
    let mut out = Vec::new();
    for table in catalog.tables() {
        for fk in table.foreign() {
            let child_columns: Vec<String> = fk
                .columns
                .iter()
                .filter_map(|&at| table.columns().get(at).map(|f| f.name.clone()))
                .collect();
            let Some(parent) = catalog.table(&fk.table).ok() else { continue };
            let parent_columns: Vec<String> = fk
                .referenced
                .iter()
                .filter_map(|&at| parent.columns().get(at).map(|f| f.name.clone()))
                .collect();
            let (Ok(child), Ok(parent)) = (
                Side::composite(table.name().table.clone(), child_columns),
                Side::composite(parent.name().table.clone(), parent_columns),
            ) else {
                continue;
            };
            let Ok(link) = Relationship::declare(child, parent) else { continue };
            if !same_relationship_listed(&out, &link) {
                out.push(link);
            }
        }
    }
    if let Ok(parsed) = parse_links(setting) {
        for link in parsed {
            if !same_relationship_listed(&out, &link) {
                out.push(link);
            }
        }
    }
    out
}

fn same_relationship_listed(list: &[Relationship], candidate: &Relationship) -> bool {
    list.iter().any(|existing| {
        existing.child.table.eq_ignore_ascii_case(&candidate.child.table)
            && existing.parent.table.eq_ignore_ascii_case(&candidate.parent.table)
            && existing.child.columns.len() == candidate.child.columns.len()
            && existing.parent.columns.len() == candidate.parent.columns.len()
            && existing
                .child
                .columns
                .iter()
                .zip(&candidate.child.columns)
                .all(|(a, b)| a.eq_ignore_ascii_case(b))
            && existing
                .parent
                .columns
                .iter()
                .zip(&candidate.parent.columns)
                .all(|(a, b)| a.eq_ignore_ascii_case(b))
    })
}

/// Header counts of the forward link stored for `(child, parent)`, if bound to the current parent.
#[must_use]
pub fn stored_link(
    catalog: &Catalog,
    tables: Option<&dyn TableResolver<'_>>,
    child: (&str, &[String]),
    parent: (&str, &[String]),
) -> Option<graph_model::Counts> {
    on_edge(
        catalog,
        tables,
        child,
        parent,
        brew_storage::persisted::SnapshotLinks::stored_link_counts,
    )
}

/// Measured `(children, matched_children)` counts for a relationship whose link was not kept.
#[must_use]
pub fn measured_link(
    catalog: &Catalog,
    tables: Option<&dyn TableResolver<'_>>,
    child: (&str, &[String]),
    parent: (&str, &[String]),
) -> Option<(u64, u64)> {
    on_edge(
        catalog,
        tables,
        child,
        parent,
        brew_storage::persisted::SnapshotLinks::measured_link_counts,
    )
}

/// Executes `read` against the persisted storage handles for both sides of a relationship edge.
pub fn on_edge<T>(
    catalog: &Catalog,
    tables: Option<&dyn TableResolver<'_>>,
    child: (&str, &[String]),
    parent: (&str, &[String]),
    read: impl FnOnce(&dyn ColumnarSnapshot, &dyn ColumnarSnapshot, &Edge) -> Option<T>,
) -> Option<T> {
    let child_table = table_named(catalog, child.0)?;
    let parent_table = table_named(catalog, parent.0)?;
    let (Some(child_rows), Some(parent_rows)) =
        (persisted_of(tables, child_table), persisted_of(tables, parent_table))
    else {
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

/// Cross-table column spans measured for a single-column relationship.
#[must_use]
pub fn stored_spans(
    catalog: &Catalog,
    tables: Option<&dyn TableResolver<'_>>,
    child: (&str, &String),
    parent: (&str, &String),
) -> Vec<Span> {
    let (Some(child_table), Some(parent_table)) =
        (table_named(catalog, child.0), table_named(catalog, parent.0))
    else {
        return Vec::new();
    };
    let (Some(child_rows), Some(parent_rows)) =
        (persisted_of(tables, child_table), persisted_of(tables, parent_table))
    else {
        return Vec::new();
    };
    let Some(child_column) = key_in(child_table, std::slice::from_ref(child.1)) else {
        return Vec::new();
    };
    let (child_fields, parent_fields) = (child_rows.fields(), parent_rows.fields());
    child_rows
        .stored_spans(child_column)
        .into_iter()
        .filter_map(|span| {
            let child = child_fields.get(span.child as usize)?;
            let parent = parent_fields.get(span.parent as usize)?;
            Some(Span {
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

/// Whether `table` holds a usable key map over `columns`.
#[must_use]
pub fn parent_keyed(
    catalog: &Catalog,
    tables: Option<&dyn TableResolver<'_>>,
    table: &str,
    columns: &[String],
) -> bool {
    let Some(table) = table_named(catalog, table) else { return false };
    let Some(rows) = persisted_of(tables, table) else { return false };
    key_in(table, columns).is_some_and(|column| rows.holds_key_map(column))
}

/// Whether `table` holds a usable identity-form key map over `columns`.
#[must_use]
pub fn parent_identity(
    catalog: &Catalog,
    tables: Option<&dyn TableResolver<'_>>,
    table: &str,
    columns: &[String],
) -> bool {
    let Some(table) = table_named(catalog, table) else { return false };
    let Some(rows) = persisted_of(tables, table) else { return false };
    key_in(table, columns).is_some_and(|column| rows.holds_identity_key_map(column))
}

/// First table matching `name` (case-insensitive) across attached schemas.
#[must_use]
pub fn table_named<'a>(catalog: &'a Catalog, name: &str) -> Option<&'a TableMeta> {
    catalog.tables().find(|table| table.name().table.eq_ignore_ascii_case(name))
}

/// Packed column key index for `columns` in `table`.
#[must_use]
pub fn key_in(table: &TableMeta, columns: &[String]) -> Option<usize> {
    let at = columns.iter().map(|column| table.column_index(column)).collect::<Option<Vec<_>>>()?;
    key_of(&at)
}
