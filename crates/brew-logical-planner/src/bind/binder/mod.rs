//! From an `Ast` to a `Plan`.
//!
//! The binder walks the written query once, in the order the operators end up in rather than the
//! order the clauses are written in, which is `FROM`, `WHERE`, `GROUP BY`, `HAVING`, `SELECT`,
//! `DISTINCT`, `ORDER BY`, `LIMIT`. That order is not a stylistic choice: it is the reason `WHERE`
//! cannot see an output alias and `HAVING` cannot see a column that was not grouped, and doing it
//! in any other order means special casing both of those instead of getting them for free.
//!
//! Two things leave here settled that nothing downstream reconsiders. Every column is a table index
//! and a position rather than a name, so the optimizer never has to ask which `id` a name meant.
//! And every expression has a type, with the casts that make the types line up already written into
//! the plan as [`CastExpr`] nodes, so an executor never has to decide what a comparison between
//! an `INTEGER` and a `BIGINT` does.

mod aggregate_window;
mod file_scan;
mod from;
mod grouping;
mod order_limit;
mod set_ops;

use crate::plan as logical;
use std::sync::Arc;

use brew_catalog::{Catalog, DETACHED, Entry, FileStamp, QualifiedName, same_name};
use brew_common::bounds::Zones;
use brew_common::{
    AggregateTypes, Collations, CommonTypes, ConditionTypes, DeclaredType, DistinctOrder,
    EmptyTargets, Error, ErrorTexts, Field, FrameOffsets, FunctionRules, JoinColumns, LogicalType,
    Origin, RecursiveUnion, Result, Semantics, Session, ShowBehavior, SortOperators, SortedTargets,
    Span, SqlState, Stat, StateKey, TableNames, UnknownTypes, Value, ValuesNames, WindowOrder,
};
use brew_functions::common::{percentage, row_count};
use brew_functions::kernels::json::scan;
use brew_functions::{
    Columns, FILE_ROW_NUMBER, FunctionKind, Resolved, TableFunction, kind_of, resolve,
    resolve_pragma, resolve_table,
};
use brew_storage::format::{
    Extras, FileCompression, Footers, Given, MAIN_FILE, ParquetMetadataKind, Retype, TYPES_SET,
    content_files, csv_columns, csv_types, files, is_file, is_pattern, union_fields,
};

use crate::bind::host::{
    default_format_inspector, parse_sql as parse_ast, parse_sql_with_case as parse_ast_with_case,
};
use crate::plan::{
    AggregateExpr, Arm, Bound, BoundExprVisitor, BuildSide, CaseExpr, CastExpr, ColumnBinding,
    ColumnExpr, CompareExpr, ConjunctionExpr, ConjunctionOp, ConstantExpr, ExprRef, Expression,
    FunctionExpr, InputExpr, JoinKind, LambdaExpr, LambdaParamExpr, NodeRef, Plan, SetOpKind,
    Share, SortKey, WindowBound, WindowExclude, WindowExpr, WindowFrame, WindowUnit,
};
use brew_parser::ast::{self, Ast, Distinct, LiteralKind, Nulls, Order, Quantifier, SetOp};
use brew_parser::{NONE, identifier_parts};

use crate::bind::expr::{describe, postgres_oid, written_oid};
use crate::bind::fold;
use crate::bind::ordinality::unnumbered;
use crate::bind::overcall;
use crate::bind::parameters::{Parameters, Written};
use crate::bind::pgcalls::ENGINE_SERIES;
use crate::bind::scope::{Joined, Scope, Visible};

/// The PostgreSQL type `name`, which `current_user` and the other session names have.
const NAME: DeclaredType = DeclaredType { oid: brew_pgtypes::oid::NAME, typmod: -1 };
const VOID: DeclaredType = DeclaredType { oid: brew_pgtypes::oid::VOID, typmod: -1 };
/// The name a table's row number answers to.
pub(crate) const ROWID: &str = "rowid";

/// Binds a parsed statement against a catalog.
///
/// # Errors
///
/// If the script does not hold exactly one statement, if a name does not resolve, if a type does
/// not work out, or if the query uses something M0 does not bind yet.
pub fn bind(ast: &Ast, catalog: &Catalog) -> Result<Plan> {
    bind_with(ast, catalog, &Parameters::new(), &Session::new())
}

/// Binds a parsed query against a catalog, with values for its parameters and its settings.
///
/// The session is what `current_setting()` reads, and a caller with no database behind it passes an
/// empty one, which makes every setting name unrecognized rather than making up an answer.
///
/// # Errors
///
/// Everything [`bind`] reports, plus an error for a parameter that was given no value.
pub fn bind_with(
    ast: &Ast,
    catalog: &Catalog,
    parameters: &Parameters,
    session: &Session,
) -> Result<Plan> {
    let query = match ast.statements.as_slice() {
        [ast::Statement::Query(query)] => *query,
        [] => return Err(Error::binder("no statement to bind")),
        // One statement that is not a query is its own answer. Reporting it as a script of several
        // reads as a count being wrong, and the count is right.
        [_] => return Err(Error::not_implemented("a statement that is not a query")),
        _ => return Err(Error::not_implemented("a script of more than one statement")),
    };
    let mut binder = Binder::with(catalog, parameters, session);
    let (root, _) = binder.bind_query(ast, query)?;
    let mut plan = binder.into_plan();
    plan.set_root(root);
    plan.validate()?;
    Ok(plan)
}

/// Records on `plan` what the stored table bound at `index` knows about its rows, which is what the
/// estimates are made from and what a plan kept to run again reads again off a catalog whose rows
/// have moved on.
///
/// What the store wrote down about itself goes against the table index the same way a Parquet
/// footer does. A table with nothing to say records nothing and the estimate falls back to the
/// constants it used before, which is what every table did until the file had a directory worth
/// asking.
pub(crate) fn attach_facts(
    plan: &mut Plan,
    index: u32,
    storage: &dyn brew_storage::engine::TableStorage,
    want_ascending: bool,
) {
    let stats = storage.statistics();
    if let Some(zones) = stats.zones() {
        plan.set_zones(index, zones);
    }
    if let Some(frequencies) = stats.frequencies() {
        plan.set_frequencies(index, frequencies);
    }
    // A stored table hands over what it gathered once for the whole plan to share. Only a table
    // whose rows can change is asked column by column.
    if let Some(facts) = stats.column_facts() {
        plan.set_facts(index, facts, want_ascending);
        return;
    }
    for (column, distinct) in stats.distincts() {
        plan.measure_distinct(index, &column, distinct);
    }
    if want_ascending {
        for column in stats.ascending() {
            plan.mark_ascending(index, &column);
        }
    }
    for (column, bytes) in stats.widths() {
        plan.measure_width(index, &column, bytes);
    }
}

/// Parses and binds one query, which is the whole front end in one call.
///
/// # Errors
///
/// Anything the parser or the binder reports.
pub fn bind_sql(query: &str, catalog: &Catalog) -> Result<Plan> {
    bind_sql_with(query, catalog, &Session::new())
}

/// Parses and binds one query, with the settings a call to `current_setting()` reads.
///
/// # Errors
///
/// Anything the parser or the binder reports.
pub fn bind_sql_with(query: &str, catalog: &Catalog, session: &Session) -> Result<Plan> {
    let ast = parse_ast_with_case(query, session.semantics().identifier_case())?;
    bind_with(&ast, catalog, &Parameters::new(), session)
}

/// What an aggregating select block has decided so far.
#[derive(Debug)]
pub(crate) struct Aggregation {
    /// The table index the aggregate's output binds against.
    pub(crate) index: u32,
    /// The group expressions, over the input, which are the first output columns.
    pub(crate) groups: Vec<ExprRef>,
    /// The aggregate calls found so far, which follow the groups in the output.
    pub(crate) aggregates: Vec<ExprRef>,
    /// Active key positions, when this block has multiple/explicit grouping sets.
    pub(crate) sets: Option<Arc<[Arc<[u32]>]>>,
}

impl Aggregation {
    /// Aggregate calls follow the keys and, for grouping sets, one internal mask column.
    pub(crate) fn aggregate_offset(&self) -> usize {
        self.groups.len() + usize::from(self.sets.is_some())
    }

    pub(crate) fn output_expression(&self, position: usize) -> Option<ExprRef> {
        if position < self.groups.len() {
            self.groups.get(position).copied()
        } else {
            position
                .checked_sub(self.aggregate_offset())
                .and_then(|position| self.aggregates.get(position))
                .copied()
        }
    }
}

/// The part of a window call being bound, which decides how PostgreSQL words a window inside it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WindowPart {
    /// The arguments, and the `ORDER BY` inside the brackets.
    Arguments,
    /// The partition, the order and the frame of the `OVER`.
    Definition,
    /// The `FILTER`.
    Filter,
}

/// The clause a select block's aliases are being read from, which decides how they are read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AliasClause {
    /// One that may not read them, such as a join condition or the `GROUP BY`, which follows the
    /// aliases its own way.
    None,
    /// The select list, where an alias is read once the target it names has been bound.
    Select,
    /// `WHERE`, where a column of the `FROM` wins over an alias of the same name.
    Where,
    /// `HAVING`, where an alias wins over a column that is not grouped.
    Having,
    /// `QUALIFY`, which reads them as `WHERE` does.
    Qualify,
    /// A DuckDB ORDER BY expression reads already bound target values by alias.
    Order,
}

/// The aliases of a select block's targets, which a clause of the block may name in place of the
/// expression they were written for.
///
/// The pin binds the expression again where the alias is named rather than reading the target's
/// column, so `SELECT x + 1 AS y FROM t WHERE y > 1` filters on `x + 1`, and that is what happens
/// here. An alias is not followed while it is being bound, so `SELECT y + 1 AS y FROM t WHERE y >
/// 1` over a table without a `y` is the column missing and not a loop.
#[derive(Debug, Clone)]
pub(crate) struct Aliases {
    /// Each alias, the expression it was written for and the position of its target.
    entries: Vec<(String, ast::ExprRef, usize)>,
    /// The clause being bound.
    pub(crate) clause: AliasClause,
    /// References to the materialized targets for ORDER BY, parallel to entries. A lower
    /// projection evaluates the targets once before a complex sort expression reads them.
    ordered: Vec<Option<ExprRef>>,
    order_index: Option<u32>,
    /// How many targets of the select list are bound, while the select list is.
    pub(crate) defined: usize,
    /// The aliases whose expressions are being bound.
    visiting: Vec<usize>,
}

impl Aliases {
    /// The aliases a select block writes, of which the last of a name is the one that counts.
    fn of(ast: &Ast, select: &ast::Select) -> Self {
        let entries = ast
            .target_list(select.targets)
            .iter()
            .enumerate()
            .filter(|(_, target)| {
                target.alias != NONE && !crate::bind::columns::has_star(ast, target.expr)
            })
            .map(|(at, target)| (ast.string(target.alias).to_string(), target.expr, at))
            .collect();
        Self {
            entries,
            clause: AliasClause::None,
            ordered: Vec::new(),
            order_index: None,
            defined: 0,
            visiting: Vec::new(),
        }
    }

    /// The entry for `name` that the clause being bound may follow.
    pub(crate) fn find(&self, name: &str) -> Option<(usize, ast::ExprRef, usize)> {
        if self.clause == AliasClause::None {
            return None;
        }
        let at = self.entries.iter().rposition(|(alias, ..)| same_name(alias, name))?;
        if self.visiting.contains(&at) {
            return None;
        }
        let (_, expr, target) = self.entries[at];
        Some((at, expr, target))
    }
}

/// One run of window calls that agree on where the rows come from and in what order.
///
/// The run is the unit the plan has an operator for, so two calls that write the same partition,
/// the same order and the same frame are one operator and one sort, and a third that writes a
/// different order is a second operator stacked on the first. Nothing here merges runs that only
/// look compatible, because a window is evaluated over the rows the operator below it produced and
/// deciding two runs are the same is the optimizer's job rather than the binder's.
#[derive(Debug)]
pub(crate) struct WindowRun {
    /// The table index the run's result columns bind against.
    index: u32,
    /// What divides the input into independent partitions.
    pub(crate) partition: Vec<ExprRef>,
    /// The order within a partition.
    pub(crate) order: Vec<SortKey>,
    /// The frame every call in the run shares.
    frame: WindowFrame,
    /// The calls, in the order their columns are appended.
    calls: Vec<ExprRef>,
    /// The window the run was written as, a window of the `WINDOW` clause when one of its calls
    /// named one. See [`crate::bind::windoworder`].
    pub(crate) spec: ast::WindowRef,
    /// Whether `spec` is a window of the `WINDOW` clause.
    pub(crate) named: bool,
}

/// One aggregate call as it was written, before any of it has been bound.
#[derive(Clone, Copy)]
pub(crate) struct AggregateCall<'a> {
    /// The function name, as written and not yet resolved.
    name: &'a str,
    /// The arguments.
    args: &'a [ast::ExprRef],
    /// Whether `DISTINCT` was written inside the parens.
    distinct: bool,
    /// The `FILTER (WHERE ...)` predicate, or `NONE`.
    filter: ast::ExprRef,
    /// The `ORDER BY` written inside the parens.
    sorted: &'a [ast::OrderItem],
}

/// One window call as it was written, before any of it has been bound.
///
/// These six travel together from the parser all the way to the run they end up filed under, and
/// carrying them as one thing keeps the call that binds them readable.
pub(crate) struct WindowCall<'a> {
    /// The call, which errors are placed at.
    pub(crate) call: ast::ExprRef,
    /// The function name, as written and not yet resolved.
    pub(crate) name: &'a str,
    /// The arguments, which may include a star that only `count` is allowed to be given.
    pub(crate) args: &'a [ast::ExprRef],
    /// Whether `DISTINCT` was written inside the parens.
    pub(crate) distinct: bool,
    /// The `FILTER (WHERE ...)` predicate, which is written before the `OVER`, or `NONE`.
    pub(crate) filter: ast::ExprRef,
    /// Whether `IGNORE NULLS` was written inside the parens, which is where DuckDB puts it.
    pub(crate) ignore_nulls: bool,
    /// The `ORDER BY` written inside the parens, which says what order the call reads the rows of
    /// its frame in and is a different clause from the one in the `OVER`.
    pub(crate) order: ast::Slice,
    /// The `OVER`, which the parser has already resolved against any `WINDOW` clause.
    pub(crate) spec: ast::WindowRef,
}

/// Everything inside one window call once it is bound, which is what decides its run.
struct WindowParts {
    /// The arguments, before the casts the resolved signature asks for.
    args: Vec<ExprRef>,
    /// What divides the input into independent partitions.
    partition: Vec<ExprRef>,
    /// The order within a partition.
    order: Vec<SortKey>,
    /// The order the call reads the rows of its frame in, which is the `ORDER BY` written inside
    /// the brackets rather than the one in the `OVER` and is empty far more often than not.
    inner: Vec<SortKey>,
    /// The frame, with both ends and the exclusion.
    frame: WindowFrame,
}

/// What opening the files behind a table function call said about them.
///
/// The answers travel together because they come out of the same footer. A Parquet file states its
/// columns, its row count and its statistics in the same few kilobytes at the end of it, so a
/// binder that has read one has read all of them, and splitting them into four arguments would
/// mean four ways to forget one.
#[derive(Debug)]
struct Read {
    /// The columns the call produces, in the order the file stores them.
    fields: Vec<Field>,
    /// How many rows all of the files hold, where anybody counted.
    rows: Stat<u64>,
    /// How many distinct values a column holds, by name, for the columns anybody counted.
    distincts: Vec<(String, Stat<u64>)>,
    /// The bounds the files keep per part of themselves, where anything can answer for them.
    zones: Option<Arc<dyn Zones>>,
}

impl Read {
    /// Columns that came from somewhere other than a file, so nothing counted anything.
    fn uncounted(fields: Vec<Field>) -> Self {
        Self { fields, rows: Stat::Unknown, distincts: Vec::new(), zones: None }
    }
}

/// A materialised `WITH` definition that has been bound and can be read by name.
#[derive(Debug)]
struct Materialized {
    /// Which written definition this is, as an index into `Ast::ctes`.
    written: u32,
    /// The number the plan uses to pair a read with what it reads.
    cte: u32,
    /// The name it was written with, which is the table name a read is reachable through.
    name: String,
    /// What it produces, in order, under the declared names when a column list was written.
    fields: Vec<Field>,
    /// Where each column of `fields` comes from, which a read keeps as a read of a definition
    /// that is put in place does. A column of a recursive definition has no table, and has the
    /// type its non-recursive term declares, as `markTargetListOrigin` and `analyzeCTE` of
    /// PostgreSQL leave it.
    origins: Vec<Option<Origin>>,
    /// The number a `recurring.` read of it is paired with, which is `cte` for a definition that
    /// does not read itself and so has no such read.
    recurring: u32,
    /// What a `recurring.` read of it sees, which is `fields` except while the recursive side of
    /// a definition with `USING KEY` aggregates is bound, when the rows a round reads are not yet
    /// the rows of the table.
    finished: Vec<Field>,
    /// The table index of the columns of the definition, which a read takes its collations from.
    /// For a recursive definition it is the query that starts it.
    output: Option<u32>,
}

/// An aggregate `USING KEY` names, bound against one side of a recursive definition.
struct Fold {
    /// The column its answer lands in.
    into: u32,
    /// The call as written, which is bound again for the other side.
    call: ast::ExprRef,
    /// The aggregate it runs, as the executor knows it.
    name: String,
    /// What it answers.
    ty: LogicalType,
    /// Its arguments, over the side it was bound against.
    args: Vec<ExprRef>,
}

#[derive(Debug)]
pub(crate) struct PendingSubquery {
    pub(crate) node: NodeRef,
    pub(crate) kind: JoinKind,
    pub(crate) conditions: Vec<ExprRef>,
    pub(crate) dependent: bool,
    /// The outer columns the query's body read, which is what `dependent` counts.
    ///
    /// Kept rather than reduced to the flag because a join's `ON` has to decide which of its two
    /// inputs the query is joined into, and the answer is the side those columns come from. A
    /// query that reads neither side can go on either.
    pub(crate) reads: Vec<ColumnBinding>,
    /// The table index this query's join adds to the rows it is joined into.
    ///
    /// Kept so that a `HAVING` which reads one of these can say which columns came from a query
    /// joined above the grouping rather than from the table underneath it. Those columns are not
    /// the table's and the grouping rule has nothing to say about them.
    pub(crate) index: u32,
    /// Whether the query was written inside an aggregate call's argument or its `FILTER`.
    ///
    /// One written there is read once per row going into the aggregate, so it has to be joined in
    /// underneath the grouping however uncorrelated it is. Every other query a grouped block writes
    /// is one row for the whole block and is lifted over the grouping instead, which is what
    /// [`Binder::lift_over_aggregate`] decides.
    pub(crate) inside_aggregate: bool,
}

/// Which input of a join a query written in that join's `ON` is joined into.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Side {
    Left,
    Right,
}

/// The expressions of a select list, the name of each and the table column of each.
type Targets = (Vec<ExprRef>, Vec<String>, Vec<Option<Origin>>);

/// The state one binding run carries.
#[derive(Debug)]
pub(crate) struct Binder<'a> {
    catalog: &'a Catalog,
    /// What the parameters were given, empty for a statement that is not prepared.
    pub(crate) parameters: &'a Parameters,
    pub(crate) functions: Option<brew_expr::function::FunctionView>,
    pub(crate) table_functions: brew_storage::table_function::TableFunctionView,
    pub(crate) replacement_scans: Vec<Arc<dyn brew_storage::table_function::ReplacementScan>>,
    /// Open `TypeId`-indexed dispatcher binding each [`brew_parser::ParsedExpression`].
    pub(crate) expr_dispatcher: &'a crate::bind::expr_dispatcher::ExprBinderDispatcher,
    /// Optional bind context for read-only storage metadata/statistics lookup.
    pub(crate) bind_context: Option<&'a dyn crate::bind::BindContext>,
    /// What the settings are now, which is what `current_setting()` folds to.
    pub(crate) session: &'a Session,
    /// Meaning-changing choices copied once and resolved into the plan above execution.
    pub(crate) semantics: Semantics,
    plan: Plan,
    next_index: u32,
    /// Source range inherited by plan objects built for the current AST expression or query.
    pub(crate) current_span: Span,
    /// The span every expression is placed at while a built-in macro's body is bound, which is the
    /// span of the call. See `crate::bind::macros`.
    pub(crate) pinned_span: Option<Span>,
    /// The collations the statement wrote with `COLLATE`. See `crate::bind::collate`.
    pub(crate) collated: crate::bind::collate::Collated,
    /// The collations of DuckDB the statement met.
    pub(crate) pin_collated: crate::bind::collation::PinCollated,
    /// The arguments of a function in SQL of `pg_proc` while its body is bound in place of the
    /// call, which `$1` and the others name there. See `crate::bind::pgcalls`.
    pub(crate) inlined: Option<Vec<ExprRef>>,
    /// Set while a select block aggregates, which changes what a bare column means.
    pub(crate) aggregation: Option<Aggregation>,
    /// A grouped block may need stored column order to close groups while it scans. Other queries
    /// leave the summaries in the file instead of reading every column's section while binding.
    want_ascending: bool,
    /// Whether this binds the query of an `ON CONFLICT DO UPDATE`, whose `excluded` reads the new
    /// rows rather than the table.
    pub(crate) upsert: bool,
    /// Whether the next table bound has no `rowid`, which is the table an `INSERT` or an `UPDATE`
    /// returns its rows from. Only that one, so a query in its `RETURNING` reads its own.
    pub(crate) unnumbered: bool,
    /// Whether the statement last asked about writes `count(t.*)`, kept against where its syntax
    /// tree is and how many expressions it holds so that every source of it asks only once.
    pub(crate) counted: Option<((usize, usize), bool)>,
    /// The type and the default of each column an `INSERT` writes, handed to the `VALUES` right
    /// under it so that a `DEFAULT` item there can be the default of the column it lands in.
    pub(crate) insert_defaults: Option<Vec<(LogicalType, Option<String>)>>,
    /// The PostgreSQL type of each column an `INSERT` writes, in a PostgreSQL session, so that a
    /// string literal in the `VALUES` right under it is read by the input function of that type.
    pub(crate) insert_inputs: Option<Vec<u32>>,
    /// The columns a `COPY t FROM` loads, in the order the file holds them, handed to the
    /// `read_csv` the statement was rewritten into so that the file is read as the table's types
    /// under the table's names rather than as whatever the sniffer guessed.
    pub(crate) copy_into: Option<Vec<Field>>,
    /// Whether a `DEFAULT` binds as a null that the statement replaces afterwards, which is what an
    /// `UPDATE` does with `SET c = DEFAULT`.
    pub(crate) default_as_null: bool,
    /// Whether the select list of the next block keeps a parameter of no type as it is, so that
    /// the `INSERT` or the `UPDATE` above it gives the parameter the type of its column. In other
    /// blocks PostgreSQL makes such a column a `text`.
    pub(crate) unknowns_kept: bool,
    /// Set while an aggregate's own arguments are being bound, so nesting is caught.
    pub(crate) in_aggregate: bool,
    /// Whether an aggregate of `USING KEY` is being bound, where one inside another is refused in
    /// other words.
    pub(crate) folding: bool,
    /// Set while an aggregate's `FILTER` is being bound, which is refused its own aggregate.
    pub(crate) in_filter: bool,
    /// The window runs this select block has collected, in the order they were first written.
    pub(crate) windows: Vec<WindowRun>,
    /// The select block's own aliases while a clause that may read them is bound.
    pub(crate) aliases: Option<Aliases>,
    /// The `unnest` calls this select block has written, in the order they were written.
    pub(crate) unnests: Vec<crate::bind::unnest::UnnestCall>,
    /// The table index the block's `unnest` calls produce their columns under, once there is one.
    pub(crate) unnest_index: Option<u32>,
    /// Whether an `unnest` may be written where the binder is, which is the select list and the
    /// `ORDER BY` of a select block.
    pub(crate) unnest_here: bool,
    /// Set while an `unnest` call's own argument is being bound, so nesting is caught.
    pub(crate) in_unnest: bool,
    /// Set while a select target that is an `unnest` call and nothing more is being bound, which is
    /// the one place an `unnest` of a struct may be written.
    pub(crate) unnest_root: bool,
    /// The struct such a target left to be taken apart into columns.
    pub(crate) unnest_struct: Option<crate::bind::unnest::UnnestStruct>,
    /// Set while the block's `GROUP BY` is being bound, where an `unnest` runs under the grouping.
    /// It is `Some(true)` for `GROUP BY ALL`, which is not allowed to group on one.
    pub(crate) unnest_grouping: Option<bool>,
    /// The `unnest` calls the block's `GROUP BY` wrote, so the same call in the select list reads
    /// the grouped column rather than taking the list apart a second time.
    pub(crate) grouped_unnests: Vec<crate::bind::unnest::GroupedUnnest>,
    /// The sequences a `nextval`, `currval` or `setval` named, which a table's default depends on.
    pub(crate) sequences: Vec<QualifiedName>,
    /// Set while a window call's own arguments and keys are being bound, so nesting is caught.
    pub(crate) in_window: bool,
    /// The part of a window call being bound, while [`Self::in_window`] is set.
    pub(crate) window_part: WindowPart,
    /// Uncorrelated scalar queries waiting to be joined into the select block that uses them.
    pub(crate) scalar_subqueries: Vec<PendingSubquery>,
    /// The PostgreSQL type, with its type modifier, of each scalar query or `ARRAY(SELECT ...)`
    /// whose column declares one, by the expression it binds to, so a target that is the query
    /// keeps it.
    pub(crate) subquery_types: Vec<(ExprRef, DeclaredType)>,
    /// The values of each source of `SET (a, b) = (SELECT ...)` that is bound already, by the
    /// source as it was written, so the other columns of the list read the same row.
    pub(crate) multi_assigned: Vec<(ast::ExprRef, Vec<ExprRef>)>,
    /// Table indices of the queries this block will join in above its grouping, not below it.
    ///
    /// Only ever set while a `HAVING` is being rewritten over the aggregate. A column from one of
    /// these is not a column of the grouped table, so the rule about grouping every column does not
    /// reach it, and the join that produces it goes on top of the `Aggregate` rather than under it.
    pub(crate) joined_above: Vec<u32>,
    /// Each `typeof` answered so far, as the constant it became and the argument it was asked of,
    /// so that `typeof(b)` in a select list can be the `typeof(b)` it is grouped by.
    pub(crate) typeofs: Vec<(ExprRef, ExprRef)>,
    pub(crate) outer_scopes: Vec<Scope>,
    /// The nulls that stand for parameters of no known type while a statement is described, each
    /// with the parameter's name, so a cast of one gives the parameter its type.
    pub(crate) placeholders: Vec<(ExprRef, String)>,
    /// Which of the outer scopes are a FROM entry's left neighbours rather than an enclosing query.
    ///
    /// The two are resolved the same way and refused differently. An aggregate may read a column of
    /// the query it is written in and may not read one a LATERAL brought in from the left, so the
    /// check needs to know which scope the name came out of. Each entry is a position in
    /// `outer_scopes`.
    pub(crate) lateral_scopes: Vec<usize>,
    /// The left neighbours of each closed FROM entry being bound, which a name in the entry does
    /// not reach. They are kept to say why a name that one of them has is not found.
    pub(crate) closed_scopes: Vec<(Scope, ast::Closed)>,
    pub(crate) correlations: Vec<Vec<ColumnBinding>>,
    /// The column a `COLUMNS` stands for while the expression it is in is bound for that column.
    pub(crate) star_entry: Option<crate::bind::columns::Picked>,
    /// The FROM clause a `COLUMNS` argument is picking out of while it is bound, which is what a
    /// `*` inside it stands for. See `crate::bind::columns`.
    pub(crate) columns_scope: Option<Scope>,
    /// The column name a star stands for while a pattern applied to it is tried on that name, as
    /// in `* LIKE 'a%'`.
    pub(crate) star_name: Option<String>,
    /// The lambdas whose bodies are being bound, innermost last. See `crate::bind::lambda`.
    pub(crate) lambda_frames: Vec<crate::bind::lambda::Frame>,
    /// Whether the expression being bound is inside a `TRY`, which refuses what it cannot rerun.
    pub(crate) trying: bool,
    /// Whether the call being bound wrote `EXPORT_STATE` after it, which an aggregate takes to
    /// mean it answers with its state rather than with its result.
    pub(crate) exporting: bool,
    /// Where we are, for an error message that says which clause the writer should look at.
    pub(crate) clause: &'static str,
    /// Whether a name that is no column is read as the string it spells, which is what the pin
    /// does in the arguments of most table functions. See [`TableFunction::takes_identifiers`].
    pub(crate) identifiers_as_strings: bool,
    /// Whether a Parquet file that could be read through a native mirror is bound from its outline
    /// alone, which is the columns and the row count and none of the row groups.
    ///
    /// Set by a bind whose plan is thrown away: a `CREATE VIEW`, and the first bind of a query that
    /// may be bound again once its mirrors are in. A plan bound this way knows no bounds and no
    /// distinct counts for the file, so the caller must not run it, and every read it did this for
    /// asked for a mirror, which is how the caller knows to bind again. See
    /// [`brew_formats::parquet::Outline`].
    pub(crate) outlined: bool,
    /// The views whose bodies are open on the stack, which is what catches a cycle.
    expanding: Vec<String>,
    /// The materialised `WITH` definitions whose bodies are being bound, innermost last.
    ///
    /// A stack rather than a map from what was written, because a plain `WITH` is put into every
    /// place it is named, so a materialised one written inside a plain one is bound once per use
    /// and each of those is a materialisation of its own with a number of its own.
    materialized: Vec<Materialized>,
    /// The recursive definitions whose recursive side is being bound, as indexes into
    /// `Ast::ctes`, innermost last.
    recursing: Vec<u32>,
    /// The block of the right side of a recursive definition with a `SEARCH` or `CYCLE` clause,
    /// while that side is being bound.
    pub(crate) passing: Option<crate::bind::searchcycle::Passing>,
    /// How many materialisations have been numbered, which is where the next number comes from.
    next_cte: u32,
    /// When this statement started, read once and kept, which is what `now()` folds to.
    started: Option<i64>,
    /// The text of the statement, kept from the first tree bound so that a view or a macro body,
    /// which is parsed from text of its own, still answers `current_query()` with the statement.
    source: Option<Arc<str>>,
    /// The join sides being held so they run once, as their definitions, innermost last.
    ///
    /// See [`Binder::bind_held_side`]. Each is wrapped around the join that held it once the join is
    /// bound.
    held: Vec<HeldSide>,
    /// The written sources that are held, with what a read of one is, so binding the same source
    /// again reads what was held rather than running the source a second time.
    held_sources: Vec<(ast::SourceRef, HeldSide, Scope)>,
    /// The sources of the pivots being bound, innermost last, each under the name the query written
    /// for its pivot reads it by. See `crate::bind::pivot`.
    pub(crate) pivot_sources: Vec<(String, NodeRef, Scope)>,
}

/// One side of a join that is materialised so it runs once.
#[derive(Debug, Clone, Copy)]
struct HeldSide {
    /// The side, projected onto the columns its scope has.
    definition: NodeRef,
    /// The number its reads are paired with.
    cte: u32,
    /// The name the printer shows.
    name: crate::plan::StrRef,
    /// The held columns, into the field pool.
    columns: crate::plan::Slice,
}

impl<'a> Binder<'a> {
    pub(crate) fn with_context(
        catalog: &'a Catalog,
        context: &crate::bind::parameters::BindingContext<'a>,
        session: &'a Session,
    ) -> Self {
        let mut binder = Self::with(catalog, context.parameters, session);
        binder.functions = Some(context.functions.clone());
        binder.table_functions = context.table_functions.clone();
        binder.replacement_scans = context.replacement_scans.clone();
        binder.expr_dispatcher = context.expr_dispatcher;
        binder.bind_context = context.bind_context;
        binder.plan.set_function_version(context.functions.version());
        binder
    }

    pub(crate) fn with(
        catalog: &'a Catalog,
        parameters: &'a Parameters,
        session: &'a Session,
    ) -> Self {
        let mut plan = Plan::new();
        if let Some(functions) = parameters.functions() {
            plan.set_function_version(functions.version());
        }
        if parameters.kept().is_some() {
            plan.watch_parameters();
        }
        Self {
            catalog,
            parameters,
            functions: parameters.functions().cloned(),
            table_functions: brew_functions::builtin_table_function_view(),
            replacement_scans: Vec::new(),
            expr_dispatcher: crate::bind::expr_dispatcher::default_expr_dispatcher(),
            bind_context: None,
            session,
            semantics: session.semantics(),
            plan,
            next_index: 0,
            current_span: Span::new(0, 0),
            pinned_span: None,
            collated: crate::bind::collate::Collated::default(),
            pin_collated: crate::bind::collation::PinCollated::for_session(session),
            inlined: None,
            aggregation: None,
            want_ascending: false,
            upsert: false,
            unnumbered: false,
            counted: None,
            insert_defaults: None,
            insert_inputs: None,
            copy_into: None,
            default_as_null: false,
            unknowns_kept: false,
            in_aggregate: false,
            folding: false,
            in_filter: false,
            windows: Vec::new(),
            aliases: None,
            unnests: Vec::new(),
            unnest_index: None,
            unnest_here: false,
            in_unnest: false,
            unnest_root: false,
            unnest_struct: None,
            unnest_grouping: None,
            grouped_unnests: Vec::new(),
            sequences: Vec::new(),
            in_window: false,
            window_part: WindowPart::Arguments,
            scalar_subqueries: Vec::new(),
            subquery_types: Vec::new(),
            multi_assigned: Vec::new(),
            joined_above: Vec::new(),
            typeofs: Vec::new(),
            outer_scopes: Vec::new(),
            placeholders: Vec::new(),
            lateral_scopes: Vec::new(),
            closed_scopes: Vec::new(),
            correlations: Vec::new(),
            star_entry: None,
            columns_scope: None,
            star_name: None,
            lambda_frames: Vec::new(),
            trying: false,
            exporting: false,
            clause: "SELECT clause",
            identifiers_as_strings: false,
            outlined: false,
            expanding: Vec::new(),
            materialized: Vec::new(),
            recursing: Vec::new(),
            passing: None,
            next_cte: 0,
            started: None,
            source: None,
            held: Vec::new(),
            held_sources: Vec::new(),
            pivot_sources: Vec::new(),
        }
    }

    pub(crate) fn catalog(&self) -> &Catalog {
        self.catalog
    }

    /// When this statement started, in microseconds since the epoch.
    ///
    /// Read from the clock the first time something asks and kept after that, so a query that
    /// writes `now()` twice gets one answer for both. That is what the pin does and what it reports
    /// in the `stability` column of `duckdb_functions()`, where every one of these is
    /// `CONSISTENT_WITHIN_QUERY`. A query that never asks never reads the clock.
    pub(crate) fn instant(&mut self) -> i64 {
        let begun = self.session.begun().or(self.session.statement_start());
        *self.started.get_or_insert_with(|| begun.unwrap_or_else(crate::bind::context::micros_now))
    }

    /// Notes, for a statement that is being described, that it calls a function whose answer is
    /// settled once per transaction. See [`crate::bind::Described::per_transaction`].
    pub(crate) fn read_per_transaction(&self) {
        if let Some(placeholders) = self.parameters.placeholders() {
            placeholders.read_per_transaction();
        }
    }

    /// The text of the statement being bound, which is what `current_query()` folds to.
    pub(crate) fn statement_text(&mut self, ast: &Ast) -> Arc<str> {
        Arc::clone(self.source.get_or_insert_with(|| Arc::clone(&ast.source)))
    }

    /// Keeps the text of `ast` as the statement's, unless a tree was kept before it.
    ///
    /// Called with the tree a view or a macro is bound from, before its body is parsed, so that
    /// the tree of the body, which has text of its own, is not the first one to be asked.
    pub(crate) fn keep_statement(&mut self, ast: &Ast) {
        self.source.get_or_insert_with(|| Arc::clone(&ast.source));
    }

    pub(crate) fn plan(&self) -> &Plan {
        &self.plan
    }

    pub(crate) fn plan_mut(&mut self) -> &mut Plan {
        &mut self.plan
    }

    pub(crate) fn add_expression(
        &mut self,
        expr: impl brew_expr::InsertExpression,
        ty: LogicalType,
    ) -> ExprRef {
        self.plan.add_expression_at(expr, ty, self.current_span)
    }

    pub(crate) fn add_constant(&mut self, value: Value) -> ExprRef {
        let ty = value.logical_type();
        let reference = self.plan.add_value(value);
        self.plan.add_expression_at(ConstantExpr::new(reference), ty, self.current_span)
    }

    pub(crate) fn add_node(&mut self, node: impl crate::plan::InsertOperator) -> NodeRef {
        self.plan.add_node_at(node, self.current_span)
    }

    /// The plan, which a prepared statement cannot keep when `now()` was folded into it.
    pub(crate) fn into_plan(mut self) -> Plan {
        if self.started.is_some() {
            self.plan.spoil_parameters();
        }
        self.plan
    }

    /// A table index nothing else has.
    pub(crate) fn fresh_index(&mut self) -> u32 {
        let index = self.next_index;
        self.next_index += 1;
        index
    }

    /// A reference to one column of an operator's output.
    pub(crate) fn column(&mut self, index: u32, position: usize, ty: LogicalType) -> ExprRef {
        let binding = ColumnBinding::new(index, position as u32);
        self.plan.add_expression(ColumnExpr::new(binding), ty)
    }

    /// Joins scalar query results into the row stream that contains their expressions.
    pub(crate) fn attach_scalar_subqueries(&mut self, mut input: NodeRef) -> NodeRef {
        let subqueries = std::mem::take(&mut self.scalar_subqueries);
        for pending in subqueries {
            input = self.attach_subquery(input, pending);
        }
        input
    }

    /// Joins one query's result into a row stream, which is where its columns come from.
    ///
    /// Split out from [`Self::attach_scalar_subqueries`] because a join's `ON` does not attach its
    /// queries to the rows the whole `FROM` produced. It attaches them to one of the join's two
    /// inputs, since a join condition is evaluated by the join and can only read what the join was
    /// given.
    pub(crate) fn attach_subquery(&mut self, input: NodeRef, pending: PendingSubquery) -> NodeRef {
        let PendingSubquery {
            node: mut right,
            kind,
            conditions,
            dependent,
            reads: _,
            index: _,
            inside_aggregate: _,
        } = pending;
        if kind == JoinKind::Single && !self.semantics.scalar_subquery_error_on_multiple_rows() {
            right = self.add_node(logical::Limit {
                input: right,
                count: Bound::Rows(1),
                offset: Bound::Rows(0),
            });
        }
        let conditions = self.plan.add_expr_list(&conditions);
        if dependent {
            self.add_node(logical::DependentJoin { left: input, right, kind, conditions })
        } else {
            self.add_node(logical::Join {
                left: input,
                right,
                kind,
                conditions,
                build: BuildSide::default(),
            })
        }
    }

    // ---------------------------------------------------------------- queries

    pub(crate) fn bind_query(
        &mut self,
        ast: &Ast,
        query: ast::QueryRef,
    ) -> Result<(NodeRef, Scope)> {
        let span = ast.query_span(query);
        let outer = std::mem::replace(&mut self.current_span, span);
        // A subquery in the arguments of a table function is bound the way any query is, so a name
        // there that is no column is still a missing column.
        let identifiers = std::mem::replace(&mut self.identifiers_as_strings, false);
        let result =
            self.bind_query_inner(ast, query).map_err(|error| error.with_fallback_span(span));
        self.identifiers_as_strings = identifiers;
        self.current_span = outer;
        result
    }

    fn bind_query_inner(&mut self, ast: &Ast, query: ast::QueryRef) -> Result<(NodeRef, Scope)> {
        let written = ast.query(query);
        if written.ctes.is_empty() && ast.defined_in(query).next().is_none() {
            return self.bind_body(ast, &written);
        }
        // The names a query introduces are gone again once it is bound, and they go whether the
        // binding worked or not, which is why the stack is cut back here rather than at the end of
        // the call that pushed onto it.
        let depth = self.materialized.len();
        let result = self.bind_materialized(ast, query, &written);
        self.materialized.truncate(depth);
        result
    }

    /// A query with materialised `WITH` definitions in front of it.
    ///
    /// The definitions are bound first and in the order they were written, so that a later one can
    /// read an earlier one, and then the body. The wrapping runs backwards so that the first
    /// definition ends up outermost, which is the order they have to be filled in.
    ///
    /// The PostgreSQL grammar also reads each definition that is not held where it is written,
    /// in between the held ones, see [`Self::analyze_definitions`].
    fn bind_materialized(
        &mut self,
        ast: &Ast,
        query: ast::QueryRef,
        written: &ast::Query,
    ) -> Result<(NodeRef, Scope)> {
        let depth = self.materialized.len();
        // A parameter of no type in a definition is a `text`, whatever the body keeps.
        let unknowns_kept = std::mem::replace(&mut self.unknowns_kept, false);
        let held = ast.cte_list(written.ctes).to_vec();
        let mut definitions = Vec::with_capacity(held.len());
        for (at, &index) in held.iter().enumerate() {
            self.analyze_definitions(ast, query, at)?;
            definitions.push(self.bind_definition(ast, index)?);
        }
        self.analyze_definitions(ast, query, held.len())?;
        self.unknowns_kept = unknowns_kept;
        let (mut node, scope) = self.bind_body(ast, written)?;
        for (at, definition) in definitions.into_iter().enumerate().rev() {
            let entry = &self.materialized[depth + at];
            let cte = entry.cte;
            let name = entry.name.clone();
            let fields = entry.fields.clone();
            let name = self.plan.intern(&name);
            let columns = self.plan.add_fields(&fields);
            node = self.add_node(logical::MaterializedCte {
                definition,
                body: node,
                name,
                cte,
                columns,
            });
        }
        Ok((node, scope))
    }

    /// Binds the definitions of the PostgreSQL grammar that the query `owner` does not hold and
    /// that come after `after` of the ones it holds, as `analyzeCTE` in `parse_cte.c` reads each
    /// definition where it is written. A definition that is put into the places that read it is
    /// bound there again, and one that nothing reads is bound only here, so that an error in it is
    /// still found. What is bound here is dropped.
    fn analyze_definitions(&mut self, ast: &Ast, owner: ast::QueryRef, after: usize) -> Result<()> {
        let analyzed: Vec<ast::Defined> = ast
            .defined_in(owner)
            .filter(|defined| !defined.held && defined.after as usize == after)
            .copied()
            .collect();
        for defined in analyzed {
            if defined.cte != NONE && ast.cte(defined.cte).recursive {
                let depth = self.materialized.len();
                let bound = self.bind_recursive(ast, defined.cte);
                self.materialized.truncate(depth);
                bound?;
                continue;
            }
            let (_, mut scope) = self.bind_query(ast, defined.query)?;
            let name = ast.string(defined.name);
            self.declare_columns(ast, defined.columns, name, Some(defined.span), &mut scope)?;
        }
        Ok(())
    }

    /// Puts the column list of a `WITH` definition on the columns of its query.
    ///
    /// PostgreSQL refuses a list with more names than there are columns, at the name of the
    /// definition, which is `written` when its grammar wrote the definition. The pin takes no
    /// more names than there are columns and ignores the rest, see [`Scope::rename_prefix`].
    fn declare_columns(
        &self,
        ast: &Ast,
        columns: ast::Slice,
        name: &str,
        written: Option<Span>,
        scope: &mut Scope,
    ) -> Result<()> {
        if columns.is_empty() {
            return Ok(());
        }
        let names: Vec<&str> = ast.name(columns).collect();
        if let Some(span) = written
            && names.len() > scope.len()
        {
            return Err(Error::binder(format!(
                "WITH query \"{name}\" has {} columns available but {} columns specified",
                scope.len(),
                names.len()
            ))
            .state(SqlState::INVALID_COLUMN_REFERENCE)
            .with_span(span));
        }
        scope.rename_prefix(&names);
        Ok(())
    }

    /// Binds one materialised `WITH` definition and makes its name readable from there on.
    ///
    /// The definition is projected onto exactly the columns a read of it sees, under the names the
    /// column list declared when there was one. That projection is not decoration: what is held is
    /// what a read gets back, so the held rows have to be the rows of the definition's own select
    /// list and nothing it happened to carry along underneath.
    ///
    /// A column list with more names in it than the definition has columns is not an error here
    /// under the DuckDB grammar, which is the pinned build's rule and is written out on
    /// [`Scope::rename_prefix`]. It is one under the PostgreSQL grammar, see
    /// [`Self::declare_columns`].
    fn bind_definition(&mut self, ast: &Ast, index: u32) -> Result<NodeRef> {
        let held = ast.cte(index);
        if held.recursive {
            return self.bind_recursive(ast, index);
        }
        let name = ast.string(held.name).to_string();
        let (node, mut scope) = if held.dml.is_some() {
            self.bind_written(index, &name)?
        } else {
            self.bind_query(ast, held.query)?
        };
        self.declare_columns(ast, held.columns, &name, ast.defined_at(index), &mut scope)?;
        let table = self.fresh_index();
        let mut exprs = Vec::with_capacity(scope.len());
        let mut names = Vec::with_capacity(scope.len());
        for column in &scope.columns {
            exprs
                .push(self.plan.add_expression(ColumnExpr::new(column.binding), column.ty.clone()));
            names.push(self.plan.intern(&column.name));
        }
        let exprs = self.plan.add_expr_list(&exprs);
        let names = self.plan.add_name_list(&names);
        let node = self.add_node(logical::Project { input: node, index: table, exprs, names });
        let cte = self.next_cte;
        self.next_cte += 1;
        let fields = scope.fields();
        let finished = fields.clone();
        let origins = scope.origins();
        self.materialized.push(Materialized {
            written: index,
            cte,
            name,
            fields,
            origins,
            recurring: cte,
            finished,
            output: Some(table),
        });
        Ok(node)
    }

    /// The rows a data changing definition produced, as literal rows.
    ///
    /// The statement runs before anything reading it is bound, so its rows are known by now and are
    /// handed in with the parameters. A plan wanted without running it, which is what `EXPLAIN`
    /// asks for, has no rows to read.
    fn bind_written(&mut self, index: u32, name: &str) -> Result<(NodeRef, Scope)> {
        let Some(written) = self.parameters.written(index) else {
            return Err(Error::not_implemented(
                "a data-modifying WITH definition in a statement that does not run it",
            ));
        };
        let written = written.clone();
        self.bind_rows(&written, name)
    }

    /// Rows known before the statement was bound, as literal rows under `name`.
    fn bind_rows(&mut self, written: &Written, name: &str) -> Result<(NodeRef, Scope)> {
        // A definition with no `RETURNING` has a row for each row it changed and no columns, and
        // the rows are kept by a column of their own that nothing can name.
        let blank = written.names.is_empty();
        let mut rows = Vec::with_capacity(written.rows.len());
        for row in &written.rows {
            let mut items = Vec::with_capacity(row.len().max(1));
            for (value, ty) in row.iter().zip(&written.types) {
                let item = self.plan.add_constant(value.clone());
                items.push(self.cast_to(item, ty));
            }
            if blank {
                items.push(self.plan.add_constant(Value::Boolean(true)));
            }
            rows.push(self.plan.add_expr_list(&items));
        }
        let rows = self.plan.add_rows(&rows);
        let fields: Vec<Field> = written
            .names
            .iter()
            .zip(&written.types)
            .map(|(name, ty)| Field::new(name.clone(), ty.clone()))
            .collect();
        let mut columns = fields.clone();
        if blank {
            columns.push(Field::new("changed", LogicalType::Boolean));
        }
        let held = self.plan.add_fields(&columns);
        let table = self.fresh_index();
        let node = self.add_node(logical::Values { index: table, columns: held, rows });
        let mut scope = Scope::empty();
        for (at, field) in fields.iter().enumerate() {
            scope.push(Visible {
                table: name.to_string(),
                name: field.name.clone(),
                binding: ColumnBinding::new(table, at as u32),
                ty: field.ty.clone(),
                not_null: false,
                key: None,
                default: None,
                origin: written.origins.get(at).copied().flatten(),
                qualified: false,
                also: None,
                hidden: false,
                using: None,
            });
        }
        Ok((node, scope))
    }

    /// Binds a definition that reads itself, which the parser has already checked is a `UNION` or
    /// `UNION ALL` whose right side holds every read of it.
    ///
    /// The left side is bound first and on its own, because it is what fixes the columns: their
    /// names, under the declared list when there is one, and their types, which the right side is
    /// cast to rather than met halfway as an ordinary union would. Only then is the name made
    /// readable, so the reads in the right side bind as scans of the rows the round before made.
    fn bind_recursive(&mut self, ast: &Ast, index: u32) -> Result<NodeRef> {
        let held = ast.cte(index);
        let name = ast.string(held.name).to_string();
        let written = ast.query(held.query);
        let ast::QueryBody::SetOp { quantifier, left, right, .. } = written.body else {
            unreachable!("the parser only marks a union as recursive")
        };
        if !written.ctes.is_empty() {
            return Err(Error::not_implemented(
                "a WITH clause inside a recursive definition is not supported yet",
            ));
        }
        // PostgreSQL reads the mark of a `CYCLE` clause before the query of the definition.
        let mark = match held.cycle {
            Some(cycle) => Some(self.cycle_mark(ast, &cycle)?),
            None => None,
        };
        let (anchor, mut scope) = self.bind_query(ast, left)?;
        self.declare_columns(ast, held.columns, &name, ast.defined_at(index), &mut scope)?;
        let fields = scope.fields();
        let width = fields.len();
        let (anchor, over) = self.project_onto(anchor, &scope, &fields, &name)?;
        let added = self.search_cycle(ast, &held, &fields, mark)?;
        let (anchor, over, fields) = match &added {
            Some(added) => {
                let (anchor, over) = self.with_added(anchor, &over, width, added, &name)?;
                let fields = over.fields();
                (anchor, over, fields)
            }
            None => (anchor, over, fields),
        };
        let (key, folds) = self.recursive_key(ast, held.key, &over, &fields)?;
        let args: Vec<ExprRef> = folds.iter().flat_map(|fold| fold.args.iter().copied()).collect();
        let anchor = self.with_arguments(anchor, &over, &args);
        // The table holds each aggregate's answer where its column was, typed as the answer. With
        // `UNION ALL` a round reads the rows the round before made, which are the anchor's types,
        // and with `UNION` it reads rows of the table.
        let mut table = fields.clone();
        for fold in &folds {
            table[fold.into as usize].ty = fold.ty.clone();
        }
        let all = quantifier == Quantifier::All;
        let working = if all { fields.clone() } else { table.clone() };
        let cte = self.next_cte;
        let recurring = cte + 1;
        self.next_cte += 2;
        let output = self.plan.node(anchor).table_index();
        let mut origins: Vec<Option<Origin>> = scope
            .columns
            .iter()
            .filter(|column| !column.hidden)
            .map(|column| declared_type(column).map(Origin::typed))
            .collect();
        origins.resize(table.len(), None);
        for fold in &folds {
            origins[fold.into as usize] = None;
        }
        self.materialized.push(Materialized {
            written: index,
            cte,
            name: name.clone(),
            fields: working,
            origins,
            recurring,
            finished: table.clone(),
            output,
        });
        if let Some(added) = &added {
            self.passing = Some(self.passing(ast, index, (left, right), width, added)?);
        }
        self.recursing.push(index);
        let bound = self.bind_query(ast, right);
        self.recursing.pop();
        let passed = self.passing.take().map_or(0, |passing| passing.len());
        let (recursive, other) = bound?;
        if other.len() != width + passed {
            return Err(Error::binder(
                "Set operations can only apply to expressions with the same number of result columns",
            )
            .state(SqlState::SYNTAX_ERROR)
            .pg("each UNION query must have the same number of columns")
            .with_span(first_column(ast, right)));
        }
        if self.semantics.common_types() == CommonTypes::Postgres {
            recursive_types(ast, &name, (left, &scope), (right, &other))?;
        }
        let (recursive, over) = self.project_onto(recursive, &other, &fields, &name)?;
        let (recursive, over) = match &added {
            Some(added) => self.with_added(recursive, &over, width, added, &name)?,
            None => (recursive, over),
        };
        if !all {
            for (at, field) in fields.iter().enumerate().take(width) {
                let span = set_op_column(ast, left, at, fields.len());
                self.sort_group_operators(&field.ty, false, span)?;
            }
        }
        if !all
            && self.semantics.recursive_union() == RecursiveUnion::Postgres
            && !table.iter().all(|field| hashable(&field.ty))
        {
            return Err(Error::not_implemented("could not implement recursive UNION")
                .state(SqlState::FEATURE_NOT_SUPPORTED)
                .detail("All column datatypes must be hashable.")
                .unplaced());
        }
        let mut args = Vec::with_capacity(args.len());
        for fold in &folds {
            args.extend(self.fold_call(ast, fold.call, &over)?.args);
        }
        let recursive = self.with_arguments(recursive, &over, &args);
        // What reads the name from here on reads the finished table.
        if let Some(held) = self.materialized.iter_mut().rev().find(|held| held.written == index) {
            held.fields = table.clone();
        }
        let node_index = self.fresh_index();
        let name = self.plan.intern(&name);
        let columns = self.plan.add_fields(&table);
        let key = self.plan.add_positions(&key);
        let calls: Vec<Field> =
            folds.iter().map(|fold| Field::new(fold.name.clone(), fold.ty.clone())).collect();
        let aggregates = self.plan.add_fields(&calls);
        let into: Vec<u32> =
            folds.iter().flat_map(|fold| [fold.into, fold.args.len() as u32]).collect();
        let folds = self.plan.add_positions(&into);
        Ok(self.add_node(logical::RecursiveCte {
            anchor,
            recursive,
            index: node_index,
            cte,
            name,
            all,
            columns,
            recurring,
            key,
            aggregates,
            folds,
            wanted: None,
        }))
    }

    /// The positions of the columns `USING KEY (...)` names, in the order it names them, and the
    /// aggregates it names, bound against `over`, the left side's columns.
    ///
    /// A key is a column of the definition, by name, the case not mattering and a qualifier not
    /// looked at. An aggregate lands in the column its alias names, or failing an alias in the one
    /// its first argument is, when that argument is a bare column. The list is read in order and
    /// the pin's checks go with it, so a column named as a key after an aggregate already landed
    /// in it is taken, where the other order is refused.
    fn recursive_key(
        &mut self,
        ast: &Ast,
        key: ast::Slice,
        over: &Scope,
        fields: &[Field],
    ) -> Result<(Vec<u32>, Vec<Fold>)> {
        let mut positions = Vec::new();
        let mut folds: Vec<Fold> = Vec::new();
        for target in ast.target_list(key) {
            let span = ast.expr_span(target.expr);
            let node = ast.expression(target.expr);
            if let Some(&ast::ColumnExpr { name }) = node.downcast_ref::<ast::ColumnExpr>() {
                if target.alias != NONE {
                    return Err(Error::binder(
                        "In USING KEY, only direct calls to an aggregate function can have an alias.",
                    )
                    .with_span(span));
                }
                let written = ast.name(name).last().unwrap_or_default();
                let Some(at) = fields.iter().position(|field| same_name(&field.name, written))
                else {
                    let names: Vec<&str> = fields.iter().map(|field| field.name.as_str()).collect();
                    return Err(Error::binder(format!(
                        "Referenced column \"{written}\" not found in FROM clause! Candidate bindings: \"{}\"",
                        names.join("\", \"")
                    ))
                    .with_span(span));
                };
                let at = at as u32;
                if !positions.contains(&at) {
                    positions.push(at);
                }
            } else if let Some(&ast::FunctionExpr { name, args, distinct, filter }) =
                node.downcast_ref::<ast::FunctionExpr>()
                && Self::folded(&ast.name(name).collect::<Vec<_>>())
            {
                let refused = if filter != NONE {
                    Some("FILTER clause is not yet supported for aggregates in USING KEY")
                } else if distinct {
                    Some("DISTINCT is not yet supported for aggregates in USING KEY")
                } else if !ast.aggregate_order(target.expr).is_empty() {
                    Some("ORDER BY clause is not yet supported for aggregates in USING KEY")
                } else {
                    None
                };
                if let Some(refused) = refused {
                    return Err(Error::binder(refused).with_span(span));
                }
                // A lone star is no argument at all to the pin, which finds the column before
                // it looks for the function, so `count(*)` needs an alias and `avg(*)` with one
                // is `avg()`.
                let starred = matches!(ast.expr_list(args), [arg] if matches!(
                    ast.expr_as::<ast::StarExpr>(*arg),
                    Some(&ast::StarExpr { qualifier, replacements })
                        if qualifier.is_empty() && replacements.is_empty()
                ));
                if starred && target.alias == NONE {
                    return Err(Error::binder(
                        "In USING KEY, an aggregate must either have a column reference or an alias.",
                    )
                    .with_span(span));
                }
                let written = ast.name(name).last().unwrap_or_default();
                if starred && !same_name(written, "count") {
                    let error = resolve(written, &[])
                        .err()
                        .unwrap_or_else(|| Error::internal("an aggregate that takes no arguments"));
                    return Err(Error::binder(format!("No matching aggregate function\n{error}"))
                        .with_span(span));
                }
                let mut fold = self.fold_call(ast, target.expr, over)?;
                let first = ast
                    .expr_list(args)
                    .first()
                    .and_then(|&arg| ast.expr_as::<ast::ColumnExpr>(arg));
                let written = if target.alias != NONE {
                    ast.string(target.alias)
                } else if let Some(&ast::ColumnExpr { name }) = first {
                    ast.name(name).last().unwrap_or_default()
                } else {
                    return Err(Error::binder(
                        "In USING KEY, an aggregate must either have a column reference or an alias.",
                    )
                    .with_span(span));
                };
                let Some(into) = fields.iter().position(|field| same_name(&field.name, written))
                else {
                    return Err(Error::binder(format!(
                        "Could not find column with name '\"{written}\"' to bind aggregate to."
                    ))
                    .with_span(span));
                };
                let into = into as u32;
                if positions.contains(&into) {
                    return Err(Error::binder(format!(
                        "Column '\"{written}\"' cannot be used as both key and aggregate in USING KEY clause. Try using an alias for the aggregation."
                    ))
                    .with_span(span));
                }
                if folds.iter().any(|fold| fold.into == into) {
                    return Err(Error::binder(format!(
                        "Column '\"{written}\"' referenced multiple times in USING KEY clause. Try using an alias for one of the aggregates."
                    ))
                    .with_span(span));
                }
                fold.into = into;
                folds.push(fold);
            } else {
                return Err(Error::binder(format!(
                    "'{}' can't be used in the USING KEY clause. It has to be either a column name as a key or a direct call to an aggregate function.",
                    brew_parser::deparse::expression(ast, target.expr)
                ))
                .with_span(span));
            }
        }
        if positions.is_empty() && !folds.is_empty() {
            return Err(Error::binder("USING KEY clause requires at least one key column."));
        }
        Ok((positions, folds))
    }

    /// Whether a call in `USING KEY` names an aggregate. A catalog in front of the name has to be
    /// `system`, where the aggregates are, and a schema is not looked at, which is what the pin
    /// does.
    fn folded(name: &[&str]) -> bool {
        let catalog = name.len() < 3 || same_name(name[0], "system");
        catalog
            && kind_of(name.last().copied().unwrap_or_default()) == Some(FunctionKind::Aggregate)
    }

    /// An aggregate call of `USING KEY`, bound against one side's columns the way a call in a
    /// select list is, so it is resolved and checked by the same rules.
    ///
    /// It is bound into an aggregation of its own that is thrown away after, since what is kept is
    /// the call's name, its answer's type and its arguments, which the side computes as columns.
    fn fold_call(&mut self, ast: &Ast, call: ast::ExprRef, over: &Scope) -> Result<Fold> {
        // recursive_key already resolved this aggregate, ignoring its schema as the pin does.
        // Drop only this call's qualifier so expression binding cannot turn it into a method
        // call. Calls inside its arguments still use ordinary expression binding.
        let mut direct;
        let ast = if let Some(&ast::FunctionExpr { name, args, distinct, filter }) =
            ast.expr_as::<ast::FunctionExpr>(call)
            && name.len > 1
        {
            direct = ast.clone();
            let name = ast::Slice { start: name.start + name.len - 1, len: 1 };
            direct.replace_expr(call, ast::FunctionExpr { name, args, distinct, filter });
            &direct
        } else {
            ast
        };
        let index = self.fresh_index();
        let aggregation =
            Aggregation { index, groups: Vec::new(), aggregates: Vec::new(), sets: None };
        let outer = self.aggregation.replace(aggregation);
        self.folding = true;
        let bound = self.bind_expr(ast, call, over);
        self.folding = false;
        let aggregation = std::mem::replace(&mut self.aggregation, outer);
        let bound = bound?;
        let aggregates = aggregation.map(|held| held.aggregates).unwrap_or_default();
        let at = match self.plan.expr_as::<ColumnExpr>(bound) {
            Some(&ColumnExpr { binding }) if binding.table == index => binding.column as usize,
            _ => return Err(Error::internal("a USING KEY aggregate bound to something else")),
        };
        let Some(&found) = aggregates.get(at) else {
            return Err(Error::internal("a USING KEY aggregate that was not recorded"));
        };
        let Some(&AggregateExpr { name, args, .. }) = self.plan.expr_as::<AggregateExpr>(found)
        else {
            return Err(Error::internal("a USING KEY aggregate that is not an aggregate"));
        };
        Ok(Fold {
            into: 0,
            call,
            name: self.plan.string(name).to_string(),
            ty: self.plan.expr_type(found).clone(),
            args: self.plan.expr_list(args).to_vec(),
        })
    }

    /// Projects a side of a recursive definition onto the definition's columns by position, casting
    /// each to the type the left side gave it, and answers the scope of what it produces.
    fn project_onto(
        &mut self,
        node: NodeRef,
        scope: &Scope,
        fields: &[Field],
        name: &str,
    ) -> Result<(NodeRef, Scope)> {
        let table = self.fresh_index();
        let mut exprs = Vec::with_capacity(fields.len());
        let mut names = Vec::with_capacity(fields.len());
        let mut over = Scope::empty();
        for (at, (column, field)) in scope.columns.iter().zip(fields).enumerate() {
            let expr = self.plan.add_expression(ColumnExpr::new(column.binding), column.ty.clone());
            exprs.push(self.checked_cast_to(expr, &field.ty, false)?);
            names.push(self.plan.intern(&field.name));
            over.push(Visible {
                table: name.to_string(),
                name: field.name.clone(),
                binding: ColumnBinding::new(table, at as u32),
                ty: field.ty.clone(),
                not_null: false,
                key: None,
                default: None,
                origin: None,
                qualified: false,
                also: None,
                hidden: false,
                using: None,
            });
        }
        let exprs = self.plan.add_expr_list(&exprs);
        let names = self.plan.add_name_list(&names);
        let node = self.add_node(logical::Project { input: node, index: table, exprs, names });
        Ok((node, over))
    }

    /// A side of a recursive definition with the arguments of its `USING KEY` aggregates computed
    /// as columns after its own, or the side as it was when there are none.
    fn with_arguments(&mut self, node: NodeRef, over: &Scope, args: &[ExprRef]) -> NodeRef {
        if args.is_empty() {
            return node;
        }
        let table = self.fresh_index();
        let mut exprs = Vec::with_capacity(over.len() + args.len());
        let mut names = Vec::with_capacity(over.len() + args.len());
        for column in &over.columns {
            exprs
                .push(self.plan.add_expression(ColumnExpr::new(column.binding), column.ty.clone()));
            names.push(self.plan.intern(&column.name));
        }
        for (at, &arg) in args.iter().enumerate() {
            exprs.push(arg);
            names.push(self.plan.intern(&format!("#{at}")));
        }
        let exprs = self.plan.add_expr_list(&exprs);
        let names = self.plan.add_name_list(&names);
        self.add_node(logical::Project { input: node, index: table, exprs, names })
    }

    fn bind_body(&mut self, ast: &Ast, written: &ast::Query) -> Result<(NodeRef, Scope)> {
        match written.body {
            ast::QueryBody::Select(select) => self.bind_select(ast, select, written),
            ast::QueryBody::SetOp { op, quantifier, by_name, left, right } => {
                let operator = Operator { op, quantifier, by_name };
                self.bind_set_op(ast, written, operator, left, right)
            }
            ast::QueryBody::Values(rows) => self.bind_values(ast, written, rows),
            ast::QueryBody::Describe(inner) => self.bind_describe(ast, written, inner),
            ast::QueryBody::Show { name, relation } => self.bind_show(ast, written, name, relation),
        }
    }

    // ----------------------------------------------------------------- select

    /// The expression the alias `word` was written for, bound where the alias is named.
    pub(crate) fn bind_alias(
        &mut self,
        ast: &Ast,
        word: &str,
        (at, expr, target): (usize, ast::ExprRef, usize),
        scope: &Scope,
    ) -> Result<ExprRef> {
        let Some(aliases) = &mut self.aliases else {
            unreachable!("an alias was found without any")
        };
        if aliases.clause == AliasClause::Order {
            return aliases
                .ordered
                .get(at)
                .copied()
                .flatten()
                .ok_or_else(|| Error::internal("an ORDER BY alias has no bound target"));
        }
        if aliases.clause == AliasClause::Select {
            if target >= aliases.defined {
                return Err(Error::binder(format!(
                    "Column \"{word}\" referenced that exists in the SELECT clause - but this column cannot be referenced before it is defined"
                )));
            }
            if crate::bind::columns::has_subquery(ast, expr) {
                return Err(Error::binder(format!(
                    "Alias \"{word}\" referenced in a SELECT clause - but the expression has a subquery. This is not yet supported."
                )));
            }
        }
        aliases.visiting.push(at);
        let bound = self.bind_expr(ast, expr, scope);
        if let Some(aliases) = &mut self.aliases {
            aliases.visiting.pop();
        }
        bound
    }

    /// Which clause the select block's aliases are being read from, if any.
    fn alias_clause(&mut self, clause: AliasClause) {
        if let Some(aliases) = &mut self.aliases {
            aliases.clause = clause;
        }
    }

    fn bind_select(
        &mut self,
        ast: &Ast,
        select: ast::SelectRef,
        query: &ast::Query,
    ) -> Result<(NodeRef, Scope)> {
        let written = ast.select(select);
        let unknowns_kept = std::mem::replace(&mut self.unknowns_kept, false);
        self.want_ascending |=
            !written.group_by.is_empty() || !written.groupings.is_empty() || written.group_by_all;
        // A window belongs to the block that wrote it, and a block can be bound inside another one
        // without a subquery in between, so the outer block's runs are put aside for the duration
        // rather than left where a nested block would append to them.
        let outer_windows = std::mem::take(&mut self.windows);
        // The same for the unnests, which also run over this block's rows and nobody else's.
        let outer_unnests = std::mem::take(&mut self.unnests);
        let outer_unnest_index = self.unnest_index.take();
        let outer_unnest_here = std::mem::replace(&mut self.unnest_here, false);
        let outer_in_unnest = std::mem::replace(&mut self.in_unnest, false);
        let outer_unnest_grouping = self.unnest_grouping.take();
        let outer_grouped_unnests = std::mem::take(&mut self.grouped_unnests);
        // Same argument for the queries lifted over this block's grouping. They are recorded while
        // the select list is being bound and read until the sort keys are done, and a block bound
        // inside that stretch has its own set, so the outer block's is put aside rather than left
        // where the inner one would clear it.
        let outer_joined_above = std::mem::take(&mut self.joined_above);
        // A block reads its own aliases and not the ones of the block it sits in, which the pin
        // allows and this does not yet.
        let outer_aliases = self.aliases.take();
        let (mut node, input) = self.bind_from(ast, written.from)?;
        node = self.attach_scalar_subqueries(node);
        self.aliases = Some(Aliases::of(ast, &written));

        if written.filter != NONE {
            self.clause = "WHERE clause";
            self.alias_clause(AliasClause::Where);
            let predicate = if crate::bind::columns::has_star(ast, written.filter) {
                self.bind_star_predicate(ast, written.filter, &input)?
            } else {
                let predicate = self.bind_expr(ast, written.filter, &input)?;
                self.as_boolean(ast, written.filter, predicate, "WHERE")?
            };
            node = self.attach_scalar_subqueries(node);
            node = self.add_node(logical::Filter { input: node, predicate });
        }
        self.alias_clause(AliasClause::None);

        let targets = ast.target_list(written.targets).to_vec();
        if targets.is_empty() && self.semantics.empty_targets() == EmptyTargets::Pin {
            return Err(Error::binder("a SELECT needs at least one expression to select"));
        }

        let grouping::Items { expressions: group_items, sets } =
            self.group_items(ast, &written, &targets)?;
        let aggregating = sets.is_some()
            || !group_items.is_empty()
            || written.having != NONE
            || self.aggregates(ast, written.qualify)
            || targets.iter().any(|target| self.aggregates(ast, target.expr));
        if aggregating {
            self.clause = "GROUP BY clause";
            // An unnest in a grouping key runs under the grouping, over the rows of the `FROM`,
            // and makes the rows that are grouped. `SELECT unnest(tags) AS tag, count(*) ... GROUP
            // BY tag` counts the rows each tag appears in.
            self.unnest_here = true;
            let everything = groups_everything(ast, &written)?;
            self.unnest_grouping = Some(everything);
            let mut groups = Vec::with_capacity(group_items.len());
            let mut positions = Vec::with_capacity(group_items.len());
            for &(item, written) in &group_items {
                // `GROUP BY ALL` groups on what a star or a `COLUMNS` in the list stands for.
                if everything && let Some(expanded) = self.bind_star_each(ast, item, &input)? {
                    groups.extend(expanded);
                    continue;
                }
                let group = self.bind_expr(ast, item, &input)?;
                let ty = self.plan.expr_type(group).clone();
                self.sort_group_operators(&ty, false, ast.leftmost_span(written))?;
                self.check_sort_collation(group)?;
                let position = if sets.is_some() {
                    groups.iter().position(|&held| self.same_expr(held, group))
                } else {
                    None
                }
                .unwrap_or_else(|| {
                    groups.push(group);
                    groups.len() - 1
                });
                positions.push(position as u32);
            }
            self.unnest_here = false;
            self.unnest_grouping = None;
            let unnests = std::mem::take(&mut self.unnests);
            if let Some(index) = self.unnest_index.take() {
                node = self.plan_unnests(node, index, &unnests)?;
            }
            let index = self.fresh_index();
            let sets = sets
                .map(|sets| -> Result<Arc<[Arc<[u32]>]>> {
                    if groups.len() > 63 {
                        return Err(Error::binder(
                            "grouping sets support at most 63 distinct grouping expressions",
                        ));
                    }
                    let sets = sets
                        .into_iter()
                        .map(|set| {
                            let mut keys: Vec<_> = set
                                .into_iter()
                                .map(|position| positions[position as usize])
                                .collect();
                            keys.sort_unstable();
                            keys.dedup();
                            Arc::from(keys)
                        })
                        .collect::<Vec<_>>();
                    Ok(sets.into())
                })
                .transpose()?;
            let uncollated = self.collate_groups(&mut groups)?;
            self.aggregation = Some(Aggregation { index, groups, aggregates: Vec::new(), sets });
            self.first_of_groups(uncollated)?;
        }

        // The queries this block's clauses wrote that are joined in above the grouping rather than
        // below it. TPC-H q11 is the case in a `HAVING`: `HAVING sum(ps_supplycost * ps_availqty) >
        // (SELECT sum(...))` compares one group's total against a total over the whole table, and
        // the second total is one row that has nothing to do with the groups. Joined underneath the
        // grouping it would be a column of every input row and the grouping rule would ask for it in
        // the GROUP BY, which is the complaint this used to make.
        let mut above = Vec::new();

        // The pin refuses a star in a `HAVING` while it expands the stars, which is before it binds
        // the select list and finds anything wrong with that.
        if written.having != NONE && crate::bind::columns::has_star(ast, written.having) {
            return Err(Error::binder("STAR expression is not supported here"));
        }
        // `HAVING` and then `QUALIFY` are bound before the select list, which is the pin's order and
        // decides which of two mistakes is the one reported.
        let mut having = None;
        if written.having != NONE {
            self.clause = "HAVING clause";
            self.alias_clause(AliasClause::Having);
            let before = self.scalar_subqueries.len();
            let predicate = self.bind_expr(ast, written.having, &input)?;
            self.lift_over_aggregate(before, &mut above, &input)?;
            let predicate = self.over_aggregate(predicate, &input)?;
            having = Some(self.as_boolean(ast, written.having, predicate, "HAVING")?);
        }

        // `QUALIFY` filters the rows after the windows have run over them, so it is bound with the
        // windows allowed, and its filter and the queries it wrote go in above them. A column it
        // reads that is not grouped is reported after the select list's, as the pin does.
        let mut qualify = None;
        let mut over_windows = Vec::new();
        if written.qualify != NONE {
            if groups_everything(ast, &written)? {
                return Err(Error::binder(
                    "Combining QUALIFY with GROUP BY ALL is not supported yet",
                ));
            }
            self.clause = "QUALIFY clause";
            self.alias_clause(AliasClause::Qualify);
            let before = self.scalar_subqueries.len();
            qualify = Some(self.bind_expr(ast, written.qualify, &input)?);
            if self.aggregation.is_some() {
                self.lift_over_aggregate(before, &mut over_windows, &input)?;
            } else {
                over_windows = self.scalar_subqueries.split_off(before);
            }
        }

        self.clause = "SELECT clause";
        self.unnest_here = true;
        self.alias_clause(AliasClause::Select);
        self.unknowns_kept = unknowns_kept;
        let (mut exprs, mut names, mut origins) =
            self.bind_targets(ast, &targets, &input, &mut above)?;
        if self.passing.as_ref().is_some_and(|passing| passing.select == select) {
            self.pass_added(&input, &mut exprs, &mut names)?;
            origins.resize(exprs.len(), None);
        }
        self.unnest_here = false;
        let visible = exprs.len();
        let select_aliases = std::mem::replace(&mut self.aliases, outer_aliases);

        if let Some(predicate) = qualify {
            self.clause = "QUALIFY clause";
            let predicate = self.over_aggregate(predicate, &input)?;
            // Without a window the clause would be a `WHERE` or a `HAVING` written late.
            if self.windows.is_empty() {
                return Err(Error::binder(
                    "at least one window function must appear in the SELECT column or QUALIFY clause",
                ));
            }
            qualify = Some(self.as_boolean(ast, written.qualify, predicate, "QUALIFY")?);
        }

        // The projection's index has to exist before the sort keys are built, because a key is a
        // reference to a projected column even when the expression it sorts on is not selected.
        let project = self.fresh_index();
        let mut output = Scope::empty();
        for (at, (expr, name)) in exprs.iter().zip(&names).enumerate() {
            output.push(Visible {
                table: String::new(),
                name: name.clone(),
                binding: ColumnBinding::new(project, at as u32),
                ty: self.plan.expr_type(*expr).clone(),
                not_null: self.passes_through(*expr, &input),
                key: self.key_through(*expr, &input),
                default: self.through(*expr, &input).and_then(|column| column.default.clone()),
                origin: origins[at],
                qualified: false,
                also: None,
                hidden: false,
                using: None,
            });
        }

        self.clause = "ORDER BY clause";
        let mut sorted = Vec::new();
        self.unnest_here = true;
        let enclosing_aliases = std::mem::replace(&mut self.aliases, select_aliases);
        if let Some(aliases) = &mut self.aliases {
            if self.semantics.sorted_targets() == SortedTargets::Postgres {
                aliases.clause = AliasClause::None;
            } else {
                aliases.clause = AliasClause::Order;
                aliases.order_index = Some(project);
                aliases.ordered = aliases
                    .entries
                    .iter()
                    .map(|(name, _, _)| {
                        names.iter().rposition(|held| same_name(held, name)).map(|position| {
                            let ty = self.plan.expr_type(exprs[position]).clone();
                            self.plan.add_expression(
                                ColumnExpr::new(ColumnBinding::new(project, position as u32)),
                                ty,
                            )
                        })
                    })
                    .collect();
            }
        }
        let keys = self.select_sort_keys(
            ast,
            query,
            &input,
            &output,
            project,
            &mut exprs,
            &mut names,
            &mut sorted,
            &mut above,
        );
        self.aliases = enclosing_aliases;
        let mut keys = keys?;
        let extra = sorted.iter().any(|key| key.extra);
        // A column that is sorted on, or that `DISTINCT` compares, needs one collation.
        let compared = if written.distinct == Distinct::Yes { visible } else { 0 };
        let checked: Vec<usize> =
            (0..compared).chain(sorted.iter().map(|key| key.position)).collect();
        for at in checked {
            self.check_sort_collation(exprs[at])?;
        }
        self.unnest_here = outer_unnest_here;
        self.in_unnest = outer_in_unnest;
        self.unnest_grouping = outer_unnest_grouping;
        self.grouped_unnests = outer_grouped_unnests;
        self.joined_above = outer_joined_above;
        self.distinct_order(ast, written.distinct, &output, &sorted)?;
        let mut on = self.distinct_on(ast, written.distinct, &output)?;
        self.distinct_operators(ast, written.distinct, &targets, &exprs[..visible], &on)?;
        // A plain DISTINCT sorted on something it does not select is, as on the pin, a DISTINCT ON
        // what it selects, keeping the first row of each.
        if extra && written.distinct == Distinct::Yes {
            for column in &output.columns[..visible] {
                let (binding, ty) = (column.binding, column.ty.clone());
                on.push(self.plan.add_expression(ColumnExpr::new(binding), ty));
            }
        }

        node = self.attach_scalar_subqueries(node);
        self.check_recursive_aggregates(ast, &written)?;

        // What PostgreSQL numbers before the keys of the windows, which is read before the grouping
        // is taken. See `crate::bind::windoworder`.
        let postgres_windows =
            self.semantics.window_order() == WindowOrder::Postgres && self.windows.len() > 1;
        let numbered = if postgres_windows {
            let sorted = sorted.iter().map(|key| exprs[key.position]).collect::<Vec<_>>();
            self.numbered_before_windows(sorted, &written.distinct, &exprs[..visible])
        } else {
            Vec::new()
        };
        if let Some(aggregation) = self.aggregation.take() {
            let index = aggregation.index;
            let groups = self.plan.add_expr_list(&aggregation.groups);
            let aggregates = self.plan.add_expr_list(&aggregation.aggregates);
            node = if let Some(sets) = aggregation.sets {
                self.add_node(logical::GroupingSets {
                    input: node,
                    index,
                    groups,
                    sets,
                    aggregates,
                })
            } else {
                self.add_node(logical::Aggregate { input: node, index, groups, aggregates })
            };
        }
        if !above.is_empty() {
            debug_assert!(self.scalar_subqueries.is_empty(), "a query is waiting to be joined");
            self.scalar_subqueries = above;
            node = self.attach_scalar_subqueries(node);
        }
        if let Some(predicate) = having {
            node = self.add_node(logical::Filter { input: node, predicate });
        }

        // After the grouping and after `HAVING`, which is where the reference binary puts it:
        // `SELECT j, sum(count(i)) OVER () FROM t GROUP BY j HAVING count(i) > 1` totals only the
        // groups that survived the filter.
        let mut runs = std::mem::replace(&mut self.windows, outer_windows);
        if postgres_windows {
            runs = self.postgres_window_order(runs, &numbered);
        }
        for run in runs {
            let partition = self.plan.add_expr_list(&run.partition);
            let order = self.plan.add_sort_keys(&run.order);
            let expressions = self.plan.add_expr_list(&run.calls);
            node = self.add_node(logical::Window {
                input: node,
                index: run.index,
                partition,
                order,
                frame: run.frame,
                expressions,
            });
        }
        if !over_windows.is_empty() {
            let below = std::mem::replace(&mut self.scalar_subqueries, over_windows);
            node = self.attach_scalar_subqueries(node);
            self.scalar_subqueries = below;
        }
        if let Some(predicate) = qualify {
            node = self.add_node(logical::Filter { input: node, predicate });
        }
        // After the windows, which is also the pin's order: `SELECT unnest([1, 2]), count(*) OVER
        // ()` counts one row and then makes two of it.
        let unnests = std::mem::replace(&mut self.unnests, outer_unnests);
        if let Some(index) = std::mem::replace(&mut self.unnest_index, outer_unnest_index) {
            node = self.plan_unnests(node, index, &unnests)?;
        }

        let postponed = if unnests.is_empty() && written.distinct == Distinct::No {
            self.postponed(
                query,
                &keys,
                &sorted,
                project,
                visible,
                &mut exprs,
                &mut names,
                &mut output,
            )
        } else {
            Vec::new()
        };

        node = self.order_projection(node, project, &mut exprs)?;
        let interned: Vec<u32> = names.iter().map(|name| self.plan.intern(name)).collect();
        let exprs_slice = self.plan.add_expr_list(&exprs);
        let names_slice = self.plan.add_name_list(&interned);
        node = self.add_node(logical::Project {
            input: node,
            index: project,
            exprs: exprs_slice,
            names: names_slice,
        });

        if written.distinct != Distinct::No {
            // `DISTINCT ON` keeps the first row of each key in the order of the `ORDER BY`, in
            // PostgreSQL and on the pin. The distinct keeps the first row it reads and gives the rows
            // it keeps in the order it read them, so the sort goes below it and no sort is needed
            // above it. A plain `DISTINCT` keeps whole rows, and which of two equal rows it keeps
            // makes no difference.
            if !on.is_empty() && !keys.is_empty() {
                let keys = self.plan.add_sort_keys(&std::mem::take(&mut keys));
                node = self.add_node(logical::Sort { input: node, keys });
            }
            let on = self.collate_distinct(on, &output.columns[..visible])?;
            let on = self.plan.add_expr_list(&on);
            node = self.add_node(logical::Distinct { input: node, on });
        }
        if !keys.is_empty() {
            let keys = self.plan.add_sort_keys(&keys);
            node = self.add_node(logical::Sort { input: node, keys });
        }
        node = self.apply_limit(ast, query, node, &mut output)?;
        let mut skipped = None;
        if !postponed.is_empty() {
            (node, skipped) = self.split_offset(node);
        }

        if !extra && postponed.is_empty() {
            output.columns.truncate(visible);
            return Ok((node, output));
        }
        // An expression sorted on but not selected was carried this far to make the sort possible,
        // and now it goes, because the query did not ask for it. A target that was postponed is
        // computed here, from the columns that were carried for it.
        let index = self.fresh_index();
        let mut kept = Vec::with_capacity(visible);
        let mut kept_names = Vec::with_capacity(visible);
        let mut scope = Scope::empty();
        for (at, name) in names.iter().enumerate().take(visible) {
            let ty = output.columns[at].ty.clone();
            // Through the scope rather than through `project`, because a limit that had a query
            // joined in under it put a projection of its own over the top and these columns are
            // that projection's now.
            let binding = output.columns[at].binding;
            let expr = match postponed.iter().find(|target| target.at == at) {
                Some(target) => {
                    let carried: Vec<(ColumnBinding, ColumnBinding)> = target
                        .reads
                        .iter()
                        .map(|&(read, held)| (read, output.columns[held].binding))
                        .collect();
                    self.moved(target.expr, &carried)
                }
                None => self.plan.add_expression(ColumnExpr::new(binding), ty.clone()),
            };
            kept.push(expr);
            kept_names.push(self.plan.intern(name));
            scope.push(Visible {
                table: String::new(),
                name: name.clone(),
                binding: ColumnBinding::new(index, at as u32),
                ty,
                not_null: output.columns[at].not_null,
                key: output.columns[at].key,
                default: output.columns[at].default.clone(),
                origin: output.columns[at].origin,
                qualified: false,
                also: None,
                hidden: false,
                using: None,
            });
        }
        let exprs = self.plan.add_expr_list(&kept);
        let names = self.plan.add_name_list(&kept_names);
        node = self.add_node(logical::Project { input: node, index, exprs, names });
        if let Some(offset) = skipped {
            node = self.add_node(logical::Limit { input: node, count: Bound::All, offset });
        }
        Ok((node, scope))
    }

    /// The targets of a sorted query that are computed over the sorted rows and not before the
    /// sort.
    ///
    /// PostgreSQL leaves a target that calls something volatile out of what its sort reads when
    /// the query does not sort on that target, in `make_sort_input_target`, and computes it over
    /// the rows that come out of the sort. With a limit, only the rows that the limit reads call
    /// it, so `SELECT a, nextval('s') FROM t ORDER BY a LIMIT 10` takes ten values of the sequence
    /// and gives them in the order of `a`.
    ///
    /// The place of the target in the projection under the sort holds a null of its type, and
    /// each column that the target reads is carried through the sort in a hidden column of
    /// `output`, so the projection over the limit can read it there. A `DISTINCT` compares every
    /// target and a set-returning call makes rows of its own, so the caller does not ask then, and
    /// a limit with ties or a share keeps every target where it was.
    #[allow(clippy::too_many_arguments)]
    fn postponed(
        &mut self,
        query: &ast::Query,
        keys: &[SortKey],
        sorted: &[Sorted],
        project: u32,
        visible: usize,
        exprs: &mut Vec<ExprRef>,
        names: &mut Vec<String>,
        output: &mut Scope,
    ) -> Vec<Postponed> {
        if self.semantics.sorted_targets() != SortedTargets::Postgres
            || keys.is_empty()
            || query.with_ties
            || query.limit_percent
        {
            return Vec::new();
        }
        let mut postponed = Vec::new();
        let mut carried: Vec<(ColumnBinding, usize)> = Vec::new();
        for at in 0..visible {
            let expr = exprs[at];
            if sorted.iter().any(|key| key.position == at)
                || !crate::bind::expr::volatile(&self.plan, expr)
                || !movable(&self.plan, expr)
            {
                continue;
            }
            let mut read = Vec::new();
            self.plan.read_columns(expr, &mut |column, binding| read.push((column, binding)));
            let mut reads = Vec::with_capacity(read.len());
            for (column, binding) in read {
                if reads.iter().any(|&(held, _)| held == binding) {
                    continue;
                }
                let held = match carried.iter().find(|&&(held, _)| held == binding) {
                    Some(&(_, held)) => held,
                    None => {
                        let ty = self.plan.expr_type(column).clone();
                        let position = exprs.len();
                        exprs.push(self.plan.add_expression(ColumnExpr::new(binding), ty.clone()));
                        names.push(String::new());
                        output.push(Visible {
                            table: String::new(),
                            name: String::new(),
                            binding: ColumnBinding::new(project, position as u32),
                            ty,
                            not_null: false,
                            key: None,
                            default: None,
                            origin: None,
                            qualified: false,
                            also: None,
                            hidden: true,
                            using: None,
                        });
                        carried.push((binding, output.columns.len() - 1));
                        output.columns.len() - 1
                    }
                };
                reads.push((binding, held));
            }
            let ty = self.plan.expr_type(expr).clone();
            let null = self.plan.add_value(Value::Null);
            exprs[at] = self.plan.add_expression(ConstantExpr::new(null), ty);
            postponed.push(Postponed { at, expr, reads });
        }
        postponed
    }

    /// A limit with an offset, split so that a target computed over it is computed for the rows
    /// that the offset skips too.
    ///
    /// The limit of PostgreSQL reads the rows it skips from the node under it, so a target
    /// computed under the limit is computed for them. Here the target is computed over the limit,
    /// so the limit under it keeps the rows it skips and a limit over the target skips them. A
    /// bound read from the rows stays as it was.
    fn split_offset(&mut self, node: NodeRef) -> (NodeRef, Option<Bound>) {
        let Some(logical::Limit { input, count, offset: Bound::Rows(offset) }) =
            (self.plan.node(node)).downcast_ref::<logical::Limit>().copied()
        else {
            return (node, None);
        };
        if offset == 0 {
            return (node, None);
        }
        match count {
            Bound::All => (input, Some(Bound::Rows(offset))),
            Bound::Rows(count) => {
                let count = Bound::Rows(count.saturating_add(offset));
                let kept = self.add_node(logical::Limit { input, count, offset: Bound::Rows(0) });
                (kept, Some(Bound::Rows(offset)))
            }
            _ => (node, None),
        }
    }

    /// A copy of `expr` that reads each column of `carried` from the column paired with it.
    fn moved(&mut self, expr: ExprRef, carried: &[(ColumnBinding, ColumnBinding)]) -> ExprRef {
        struct MoveExpr<'a, 'b> {
            binder: &'a mut Binder<'b>,
            carried: &'a [(ColumnBinding, ColumnBinding)],
            ty: LogicalType,
            span: Span,
            out: ExprRef,
        }
        impl BoundExprVisitor for MoveExpr<'_, '_> {
            fn visit_column(&mut self, expr: &ColumnExpr) {
                let found = self.carried.iter().find(|&&(read, _)| read == expr.binding);
                let moved = ColumnExpr::new(found.map_or(expr.binding, |&(_, held)| held));
                self.out = self.binder.plan.add_expression_at(moved, self.ty.clone(), self.span);
            }
            fn visit_cast(&mut self, expr: &CastExpr) {
                let input = self.binder.moved(expr.input, self.carried);
                self.out = self.binder.plan.add_expression_at(
                    CastExpr { input, try_cast: expr.try_cast },
                    self.ty.clone(),
                    self.span,
                );
            }
            fn visit_compare(&mut self, expr: &CompareExpr) {
                let left = self.binder.moved(expr.left, self.carried);
                let right = self.binder.moved(expr.right, self.carried);
                self.out = self.binder.plan.add_expression_at(
                    CompareExpr { op: expr.op, left, right },
                    self.ty.clone(),
                    self.span,
                );
            }
            fn visit_conjunction(&mut self, expr: &ConjunctionExpr) {
                let children = self.binder.moved_list(expr.children, self.carried);
                self.out = self.binder.plan.add_expression_at(
                    ConjunctionExpr { op: expr.op, children },
                    self.ty.clone(),
                    self.span,
                );
            }
            fn visit_function(&mut self, expr: &FunctionExpr) {
                let args = self.binder.moved_list(expr.args, self.carried);
                self.out = self.binder.plan.add_expression_at(
                    FunctionExpr { name: expr.name, args },
                    self.ty.clone(),
                    self.span,
                );
            }
            fn visit_case(&mut self, expr: &CaseExpr) {
                let written = self.binder.plan.arm_list(expr.arms).to_vec();
                let mut copied = Vec::with_capacity(written.len());
                for arm in written {
                    let when = self.binder.moved(arm.when, self.carried);
                    let then = self.binder.moved(arm.then, self.carried);
                    copied.push(Arm { when, then });
                }
                let arms = self.binder.plan.add_arms(&copied);
                let otherwise =
                    expr.otherwise.map(|otherwise| self.binder.moved(otherwise, self.carried));
                self.out = self.binder.plan.add_expression_at(
                    CaseExpr { arms, otherwise },
                    self.ty.clone(),
                    self.span,
                );
            }
            fn visit_input(&mut self, expr: &InputExpr) {
                self.out = self.binder.plan.add_expression_at(*expr, self.ty.clone(), self.span);
            }
            fn visit_constant(&mut self, expr: &ConstantExpr) {
                self.out = self.binder.plan.add_expression_at(*expr, self.ty.clone(), self.span);
            }
            fn visit_aggregate(&mut self, expr: &AggregateExpr) {
                self.out = self.binder.plan.add_expression_at(*expr, self.ty.clone(), self.span);
            }
            fn visit_window(&mut self, expr: &WindowExpr) {
                self.out = self.binder.plan.add_expression_at(*expr, self.ty.clone(), self.span);
            }
            fn visit_lambda(&mut self, expr: &LambdaExpr) {
                self.out = self.binder.plan.add_expression_at(*expr, self.ty.clone(), self.span);
            }
            fn visit_lambda_param(&mut self, expr: &LambdaParamExpr) {
                self.out = self.binder.plan.add_expression_at(*expr, self.ty.clone(), self.span);
            }
            fn visit_extension(&mut self, expr: &dyn Expression) {
                self.out = self.binder.plan.add_expression_at(
                    expr.clone_expression(),
                    self.ty.clone(),
                    self.span,
                );
            }
        }
        let ty = self.plan.expr_type(expr).clone();
        let span = self.plan.expr_span(expr);
        let node = self.plan.expression(expr).clone_expression();
        let mut visitor = MoveExpr { binder: self, carried, ty, span, out: expr };
        node.accept(&mut visitor);
        visitor.out
    }

    fn moved_list(
        &mut self,
        list: crate::plan::Slice,
        carried: &[(ColumnBinding, ColumnBinding)],
    ) -> crate::plan::Slice {
        let written = self.plan.expr_list(list).to_vec();
        let copied: Vec<ExprRef> =
            written.into_iter().map(|expr| self.moved(expr, carried)).collect();
        self.plan.add_expr_list(&copied)
    }

    /// Binds the target list, expanding every star into the columns it stands for.
    /// Moves the queries a clause just wrote from under this block's grouping to over it.
    ///
    /// A query written in a select list, a `HAVING` or an `ORDER BY` is one row that has nothing to
    /// do with the groups, so it belongs on top of the grouping and not underneath it. Underneath,
    /// its column is a column of every row going into the aggregate, which the grouping rule then
    /// asks for in the `GROUP BY`, and the aggregate carries nothing but its groups and its
    /// aggregates upward, so the projection could not read the column even if the rule let it
    /// through. That is both halves of #1027.
    ///
    /// A correlated one goes over the grouping too when what it correlates to is a column the block
    /// groups by, which is [`Self::lift_correlated`], and stays underneath when it is not. One
    /// written inside an aggregate call stays underneath whatever it correlates to, since that is
    /// read once per row going into the aggregate and lifting it over would put it where the
    /// aggregate that reads it cannot.
    ///
    /// `before` is what [`Self::scalar_subqueries`] held before the clause was bound, so only the
    /// queries that clause wrote are considered.
    fn lift_over_aggregate(
        &mut self,
        before: usize,
        above: &mut Vec<PendingSubquery>,
        scope: &Scope,
    ) -> Result<()> {
        if self.aggregation.is_none() {
            return Ok(());
        }
        let mut lifted = Vec::new();
        for mut pending in self.scalar_subqueries.split_off(before) {
            let stays = pending.inside_aggregate
                || (pending.dependent && !self.lift_correlated(&mut pending));
            if stays {
                self.scalar_subqueries.push(pending);
            } else {
                self.joined_above.push(pending.index);
                lifted.push(pending);
            }
        }
        // A mark join carries its comparison rather than the expression carrying it, and that
        // comparison is written over the outer rows, so it needs the same rewrite the expression
        // gets. It is done in a second pass so that a comparison reading another query lifted by
        // the same clause finds that query's index already recorded.
        for pending in &mut lifted {
            let conditions = std::mem::take(&mut pending.conditions);
            let mut over = Vec::with_capacity(conditions.len());
            for condition in conditions {
                over.push(self.over_aggregate(condition, scope)?);
            }
            pending.conditions = over;
        }
        above.append(&mut lifted);
        Ok(())
    }

    /// Moves one correlated query over this block's grouping, if the grouping lets it.
    ///
    /// It does when every outer column the query reads is a column this block groups by. That value
    /// is the group's own column above the aggregate, the same value read from a different operator,
    /// so the query can be joined against the groups instead of against the rows going into them,
    /// and what the query answers per group is what it answered per row of a group since every row
    /// of a group agreed on it. The rewrite is the references inside the query's body, which were
    /// bound against the table underneath and have to read the aggregate's output instead.
    ///
    /// A correlation on a column that is neither grouped nor aggregated is a different question with
    /// a different answer and there is nothing above the grouping that holds it, so that query stays
    /// where it is and [`Self::over_aggregate`] reports it as the missing `GROUP BY` it is. That is
    /// #1032.
    ///
    /// The query stays a dependent join either way. What changed is which operator the outer rows
    /// come from, not that there are any.
    fn lift_correlated(&mut self, pending: &mut PendingSubquery) -> bool {
        let Some(index) = self.aggregation.as_ref().map(|aggregation| aggregation.index) else {
            return false;
        };
        let mut moved = Vec::with_capacity(pending.reads.len());
        for read in &pending.reads {
            let Some(at) = self.group_of(*read) else {
                return false;
            };
            moved.push((*read, ColumnBinding::new(index, at as u32)));
        }
        let mut rewrites = Vec::new();
        self.plan.subtree_columns(pending.node, &mut |reference, binding| {
            if let Some(&(_, to)) = moved.iter().find(|(from, _)| *from == binding) {
                rewrites.push((reference, to));
            }
        });
        for (reference, to) in rewrites {
            self.plan.rebind(reference, to);
        }
        pending.reads = moved.into_iter().map(|(_, to)| to).collect();
        true
    }

    fn bind_targets(
        &mut self,
        ast: &Ast,
        targets: &[ast::Target],
        input: &Scope,
        above: &mut Vec<PendingSubquery>,
    ) -> Result<Targets> {
        let unknowns_kept = std::mem::replace(&mut self.unknowns_kept, false);
        let mut exprs = Vec::with_capacity(targets.len());
        let mut names = Vec::with_capacity(targets.len());
        // The table column of each target that is a plain column, taken before the target is moved
        // over an aggregate, so a column of `GROUP BY` keeps it the way PostgreSQL keeps it.
        let mut origins = Vec::with_capacity(targets.len());
        for (at, target) in targets.iter().enumerate() {
            origins.resize(exprs.len(), None);
            if let Some(aliases) = &mut self.aliases {
                aliases.defined = at;
            }
            // `(r).*` is a column for each field of `r`, named by the fields whatever the alias.
            if let Some(&ast::FieldsExpr { record }) = ast.expr_as::<ast::FieldsExpr>(target.expr) {
                let before = self.scalar_subqueries.len();
                let fields = self.bind_fields(ast, record, input)?;
                self.lift_over_aggregate(before, above, input)?;
                for (expr, name) in fields {
                    exprs.push(self.over_aggregate(expr, input)?);
                    names.push(name);
                }
                continue;
            }
            if let Some(picks) = self.star_like(ast, target.expr, input)? {
                let alias = (target.alias != NONE).then(|| ast.string(target.alias));
                for picked in &picks.entries {
                    self.star_entry = Some(picked.clone());
                    let expr = self.bind_picked(ast, input);
                    self.star_entry = None;
                    let expr = expr?;
                    origins.push(self.through(expr, input).and_then(|column| column.origin));
                    exprs.push(self.over_aggregate(expr, input)?);
                    names.push(picks.name(picked, alias)?);
                }
                continue;
            }
            match crate::bind::columns::find_star(ast, target.expr)? {
                None => {}
                Some(crate::bind::columns::Found::Star) => {
                    for picked in self.star_columns(ast, target.expr, input)? {
                        // A replacement takes the column's place and its position.
                        let before = self.scalar_subqueries.len();
                        origins.push(picked.column.origin.filter(|_| picked.replacement == NONE));
                        let expr = if picked.replacement == NONE {
                            self.plan.add_expression(
                                ColumnExpr::new(picked.column.binding),
                                picked.column.ty,
                            )
                        } else {
                            self.bind_expr(ast, picked.replacement, input)?
                        };
                        self.lift_over_aggregate(before, above, input)?;
                        exprs.push(self.over_aggregate(expr, input)?);
                        names.push(picked.name);
                    }
                    continue;
                }
                Some(crate::bind::columns::Found::Columns(columns)) => {
                    let picks = self.columns_picks(ast, columns, input)?;
                    let alias = (target.alias != NONE).then(|| ast.string(target.alias));
                    for picked in &picks.entries {
                        let before = self.scalar_subqueries.len();
                        self.star_entry = Some(picked.clone());
                        let expr = self.bind_expr(ast, target.expr, input);
                        self.star_entry = None;
                        let expr = expr?;
                        self.lift_over_aggregate(before, above, input)?;
                        origins.push(self.through(expr, input).and_then(|column| column.origin));
                        exprs.push(self.over_aggregate(expr, input)?);
                        names.push(picks.name(picked, alias)?);
                    }
                    continue;
                }
                Some(crate::bind::columns::Found::Unpacked(columns)) => {
                    if ast.is_expr::<ast::ColumnsExpr>(target.expr) {
                        return Err(Error::binder(
                            "*COLUMNS not allowed at the root level, use COLUMNS instead",
                        ));
                    }
                    let picks = self.columns_picks(ast, columns, input)?;
                    let copy = self.unpacked(ast, target.expr, &picks);
                    let before = self.scalar_subqueries.len();
                    let expr = self.bind_expr(&copy, target.expr, input)?;
                    self.lift_over_aggregate(before, above, input)?;
                    exprs.push(self.over_aggregate(expr, input)?);
                    names.push(if target.alias == NONE {
                        self.target_name(&copy, target.expr, input)
                    } else {
                        ast.string(target.alias).to_string()
                    });
                    continue;
                }
            }
            let before = self.scalar_subqueries.len();
            self.unnest_root = matches!(
                ast.expr_as::<ast::FunctionExpr>(target.expr),
                Some(&ast::FunctionExpr { name, .. })
                    if name.len == 1
                        && same_name(ast.name(name).last().unwrap_or_default(), "unnest")
            );
            let expr = self.bind_expr(ast, target.expr, input);
            self.unnest_root = false;
            let mut expr = expr?;
            // PostgreSQL makes a result column of a parameter of no type a `text`.
            if self.semantics.unknown_types() == UnknownTypes::Postgres
                && !unknowns_kept
                && self.is_placeholder(expr)
            {
                expr = self.cast_to(expr, &LogicalType::Varchar);
            }
            self.lift_over_aggregate(before, above, input)?;
            if let Some(taking) = self.unnest_struct.take() {
                // A struct is a column per field, named by the fields whatever the target's alias.
                let expr = self.over_aggregate(expr, input)?;
                self.unnest_fields(expr, taking, None, &mut exprs, &mut names)?;
                continue;
            }
            // A cast that changes nothing, such as `b::text` of a `VARCHAR`, binds to the column
            // itself, and PostgreSQL gives it no table column, so the written target decides.
            let target_node = ast.expression(target.expr);
            let plain =
                target_node.is::<ast::ColumnExpr>() || target_node.is::<ast::PositionalExpr>();
            let origin = self.origin_through(expr, input);
            origins.push(
                if origin.is_none() && crate::bind::context::gives_name(ast, target.expr) {
                    // A bare `current_user` is a one-part column to the parser, so this comes first.
                    Some(Origin::typed(NAME))
                } else if self.semantics.function_rules() == FunctionRules::Postgres
                    && crate::bind::advisory::gives_void(ast, target.expr)
                {
                    // An advisory lock function such as `pg_advisory_lock` gives `void`.
                    Some(Origin::typed(VOID))
                } else if plain {
                    origin
                } else if target_node.is::<ast::SubqueryExpr>() {
                    // A scalar query is of the type that its column declares, as `exprTypmod` of a
                    // `SubLink` finds it, and is no table column.
                    self.subquery_types
                        .iter()
                        .find(|(at, _)| *at == expr)
                        .map(|&(_, declared)| Origin::typed(declared))
                } else if let Some(&ast::ParameterExpr { name }) =
                    target_node.downcast_ref::<ast::ParameterExpr>()
                {
                    // A parameter is of the type that the client declared for it, as in PostgreSQL.
                    self.parameters.declared_type(ast.string(name)).map(Origin::typed)
                } else if let Some(&ast::CastExpr { ty, .. }) =
                    target_node.downcast_ref::<ast::CastExpr>()
                {
                    // A cast keeps the type it wrote, with the typmod, and is no table column.
                    brew_pgtypes::declared_type(ast.string(ty)).map(Origin::typed)
                } else if matches!(
                    target_node.downcast_ref::<ast::BinaryExpr>(),
                    Some(ast::BinaryExpr { op: ast::BinaryOp::Collate, .. })
                ) {
                    // A `COLLATE` keeps the type of what it is written on and is no table column.
                    let inner = ast.expression(crate::bind::expr::uncollated(ast, target.expr));
                    if let Some(&ast::CastExpr { ty, .. }) = inner.downcast_ref::<ast::CastExpr>() {
                        brew_pgtypes::declared_type(ast.string(ty)).map(Origin::typed)
                    } else if inner.is::<ast::ColumnExpr>() {
                        origin.and_then(|origin| origin.ty).map(Origin::typed)
                    } else {
                        None
                    }
                } else {
                    None
                },
            );
            exprs.push(self.over_aggregate(expr, input)?);
            names.push(if target.alias == NONE {
                self.target_name(ast, target.expr, input)
            } else {
                ast.string(target.alias).to_string()
            });
        }
        if exprs.is_empty() && self.semantics.empty_targets() == EmptyTargets::Pin {
            return Err(Error::binder("SELECT list is empty after resolving * expressions!"));
        }
        origins.resize(exprs.len(), None);
        Ok((exprs, names, origins))
    }

    /// The name an unaliased target gets.
    ///
    /// A bare column keeps the spelling the table was created with rather than the spelling the
    /// query used, so `SELECT USERID FROM hits` has a column called `UserID`. Identifiers match
    /// without regard to case and the catalog is the one that holds the case.
    pub(crate) fn output_name(&self, ast: &Ast, target: ast::ExprRef, input: &Scope) -> String {
        if let Some(&ast::ColumnExpr { name }) = ast.expr_as::<ast::ColumnExpr>(target) {
            let parts: Vec<&str> = ast.name(name).collect();
            let compare = self.semantics.identifier_compare();
            if let Ok(found) = input.resolve(compare, &parts) {
                // A column found by its second name is headed by that name, so `t.range` over
                // `range(2) t` is a column called `range` on the pin while `SELECT *` calls it `t`.
                let written = parts.last().copied().unwrap_or_default();
                if let Some(also) = &found.also
                    && !compare.same(&found.name, written)
                    && compare.same(also, written)
                {
                    return also.clone();
                }
                return found.name.clone();
            }
            return brew_parser::quoted(parts.last().copied().unwrap_or_default());
        }
        if let Some(&ast::PositionalExpr { index }) = ast.expr_as::<ast::PositionalExpr>(target)
            && let Ok(found) = input.positional(index)
        {
            return found.name.clone();
        }
        describe(ast, target, self.semantics)
    }

    /// The expressions a `GROUP BY` clause names, with positions and output aliases followed,
    /// each with the item as written, where an error about the key is placed.
    fn group_items(
        &self,
        ast: &Ast,
        select: &ast::Select,
        targets: &[ast::Target],
    ) -> Result<grouping::Items> {
        if !select.groupings.is_empty() {
            let (leaves, sets) = grouping::expand(ast, select.groupings)?;
            let mut expressions = Vec::with_capacity(leaves.len());
            for item in leaves {
                let named = self.output_reference(ast, item, targets, "GROUP BY")?;
                expressions.push((named.unwrap_or(item), item));
            }
            return Ok(grouping::Items { expressions, sets: Some(sets) });
        }
        if groups_everything(ast, select)? {
            // GROUP BY ALL means every target that is not itself an aggregate, which is the set
            // that would otherwise have to be written out again by hand.
            return Ok(grouping::Items {
                expressions: targets
                    .iter()
                    .filter(|target| !self.aggregates(ast, target.expr))
                    .map(|target| (target.expr, target.expr))
                    .collect(),
                sets: None,
            });
        }
        let mut items = Vec::new();
        for &item in ast.expr_list(select.group_by) {
            let named = self.output_reference(ast, item, targets, "GROUP BY")?;
            items.push((named.unwrap_or(item), item));
        }
        Ok(grouping::Items { expressions: items, sets: None })
    }

    /// The target a `GROUP BY` or `ORDER BY` term names, when it names one by position or alias.
    fn output_reference(
        &self,
        ast: &Ast,
        item: ast::ExprRef,
        targets: &[ast::Target],
        clause: &str,
    ) -> Result<Option<ast::ExprRef>> {
        let node = ast.expression(item);
        if let Some(&ast::LiteralExpr { kind: LiteralKind::Number, text }) =
            node.downcast_ref::<ast::LiteralExpr>()
        {
            let written = ast.string(text);
            let position: usize = written
                .parse()
                .map_err(|_| Error::binder(format!("{clause} term {written} is not a column")))?;
            if position == 0 || position > targets.len() {
                return Err(Error::binder(format!(
                    "{clause} term out of range - should be between 1 and {}",
                    targets.len()
                ))
                .state(SqlState::INVALID_COLUMN_REFERENCE)
                .pg(format!("{clause} position {position} is not in select list"))
                .with_span(ast.expr_span(item)));
            }
            return Ok(Some(targets[position - 1].expr));
        }
        if let Some(&ast::ColumnExpr { name }) = node.downcast_ref::<ast::ColumnExpr>() {
            let parts: Vec<&str> = ast.name(name).collect();
            let [written] = parts.as_slice() else { return Ok(None) };
            let mut found = None;
            for target in targets {
                if target.alias != NONE
                    && self.semantics.identifier_compare().same(ast.string(target.alias), written)
                {
                    if found.is_some() {
                        return Ok(None);
                    }
                    found = Some(target.expr);
                }
            }
            return Ok(found);
        }
        Ok(None)
    }

    // -------------------------------------------------------------- modifiers

    // ------------------------------------------------------------------- from

    // -------------------------------------------------------------- aggregates

    /// Whether two bound expressions are the same expression, by shape rather than by reference.
    pub(crate) fn same_expr(&self, left: ExprRef, right: ExprRef) -> bool {
        self.plan.same_expr(left, right) && self.same_written_collation(left, right)
    }
}

/// The named parameters a table function call was written with.
///
/// A struct rather than the fields loose, because the seventeen DuckDB has on `read_parquet` and the
/// thirty on `read_csv` are all going to want somewhere to go, and because a call with none of them
/// written should read as the default of this rather than as a bare false somewhere.
///
/// The CSV half goes on to the reader and is opened with, here and again in the executor. The
/// Parquet half is answered here and nothing downstream sees it, which is what `binary_as_string`
/// turning a BLOB column into a VARCHAR one is.
#[derive(Debug, Default)]
struct Options {
    /// `binary_as_string`, which says an unannotated byte array column in a Parquet file holds
    /// text. The ClickBench file has twenty eight of those and every query reads them as strings.
    binary_as_string: bool,
    /// `file_row_number`, which adds a column holding each row's ordinal inside its own file.
    ///
    /// The one Parquet option here that the executor has to act on rather than the binder, since
    /// the column is not in the file and has to be counted as the rows come out of it.
    file_row_number: bool,
    /// `union_by_name` on a `read_parquet`, which matches the columns of the files by name rather
    /// than holding every file to the first one's. A `read_csv` has its own in [`Given`].
    union_by_name: bool,
    /// `delim`, `sep`, `quote`, `escape` and `header`, which are what the sniffer would decide.
    given: Given,
}

impl Options {
    /// What these named parameters add up to.
    ///
    /// Each one was already checked against the function's list, so a name in here is a name that
    /// function takes and the value is already the type it wants. What is left is reading them, and
    /// the last one written wins, which is DuckDB's answer to `delim='|', delim=','` and was
    /// measured rather than assumed.
    fn of(written: &[(&'static str, Value, ExprRef)], function: TableFunction) -> Result<Self> {
        let mut options = Self::default();
        for (parameter, value, _) in written {
            match (*parameter, value) {
                ("binary_as_string", Value::Boolean(on)) => options.binary_as_string = *on,
                ("file_row_number", Value::Boolean(on)) => options.file_row_number = *on,
                ("union_by_name", Value::Boolean(on)) => options.union_by_name = *on,
                _ => {}
            }
        }
        // Only `read_csv`'s, since `read_json` has an `auto_detect` and a `columns` of its own.
        if function == TableFunction::ReadCsv {
            let named: Vec<(&str, Value)> =
                written.iter().map(|(parameter, value, _)| (*parameter, value.clone())).collect();
            options.given = default_format_inspector().csv_given(&named)?;
        }
        Ok(options)
    }
}

/// Maps a Parquet metadata [`TableFunction`] to its storage-level [`ParquetMetadataKind`].
const fn parquet_metadata_kind(function: TableFunction) -> Option<ParquetMetadataKind> {
    match function {
        TableFunction::ParquetMetadata => Some(ParquetMetadataKind::Columns),
        TableFunction::ParquetSchema => Some(ParquetMetadataKind::Schema),
        TableFunction::ParquetKvMetadata => Some(ParquetMetadataKind::KeyValue),
        TableFunction::ParquetFileMetadata => Some(ParquetMetadataKind::File),
        TableFunction::ParquetFullMetadata => Some(ParquetMetadataKind::Full),
        _ => None,
    }
}

/// The one file a read names, canonical, with what the file system says about it now, or `None`
/// for a read of several files or of something that is not a regular file with a UTF-8 name.
/// The error for a name that the catalog does not hold, as `parserOpenTable` gives it in
/// PostgreSQL: `relation "s.t" does not exist` whether the schema or the table is missing. The
/// pin's message says which of the two it is.
pub fn missing_relation(missing: Error, parts: &[&str]) -> Error {
    missing
        .state(SqlState::UNDEFINED_TABLE)
        .pg(format!("relation \"{}\" does not exist", parts.join(".")))
}

fn mirror_target(paths: &[String]) -> Option<(String, FileStamp)> {
    let [path] = paths else { return None };
    let canonical = std::fs::canonicalize(path).ok()?;
    let stamp = FileStamp::of(&canonical)?;
    Some((canonical.to_str()?.to_string(), stamp))
}

/// How the pin names the clause that the binder is in, in an error about what the clause cannot
/// contain. A join condition is the `WHERE` clause there, which is upstream's wording and not a
/// simplification: `ON sum(a.i) OVER () = b.i` is refused with the words a window in a `WHERE` is
/// refused with. An `OFFSET` is bound the way a `LIMIT` is and has its name.
fn pin_clause(clause: &'static str) -> &'static str {
    match clause {
        "JOIN condition" => "WHERE clause",
        "OFFSET clause" => "LIMIT clause",
        clause => clause,
    }
}

/// How PostgreSQL names the clause that the binder is in, in an error about what the clause cannot
/// contain. This is `ParseExprKindName` and the special cases of `check_agglevels_and_constraints`.
/// A clause that PostgreSQL does not have gives `None`.
fn postgres_clause(clause: &str) -> Option<&'static str> {
    Some(match clause {
        "WHERE clause" => "WHERE",
        "JOIN condition" => "JOIN conditions",
        "GROUP BY clause" => "GROUP BY",
        "HAVING clause" => "HAVING",
        "LIMIT clause" => "LIMIT",
        "OFFSET clause" => "OFFSET",
        "VALUES clause" => "VALUES",
        "table function arguments" => "functions in FROM",
        _ => return None,
    })
}

/// Whether a hash table can hold the values of a type, which the rows of a PostgreSQL recursive
/// `UNION` need, as `brew_pgtypes::hashable` says for the PostgreSQL type of it.
fn hashable(ty: &LogicalType) -> bool {
    match ty {
        // `bit` and `bit varying`, which have no PostgreSQL type here yet. Their equality is the
        // one of a btree and not of a hash.
        LogicalType::Bit => false,
        LogicalType::List(element) | LogicalType::Array(element, _) => hashable(element),
        ty => crate::bind::pgcalls::exact_oid(ty).is_none_or(brew_pgtypes::hashable),
    }
}

/// The place of the first column that a query writes, or the place of the query when it writes no
/// column. PostgreSQL points there for an error about the columns of one side of a set operation.
fn first_column(ast: &Ast, query: ast::QueryRef) -> Span {
    let first = match ast.query(query).body {
        ast::QueryBody::Select(select) => {
            ast.target_list(ast.select(select).targets).first().map(|target| target.expr)
        }
        ast::QueryBody::SetOp { left, .. } => return first_column(ast, left),
        ast::QueryBody::Values(rows) => {
            ast.rows(rows).first().and_then(|&row| ast.expr_list(row).first().copied())
        }
        _ => None,
    };
    first.map_or_else(|| ast.query_span(query), |expr| ast.expr_span(expr))
}

/// Where PostgreSQL places an error about the column `at` of a set operation: at the column as
/// the leftmost `SELECT` under the operation writes it, or at its first column when the column
/// is not written one for one.
fn set_op_column(ast: &Ast, query: ast::QueryRef, at: usize, width: usize) -> Span {
    if let ast::QueryBody::SetOp { left, .. } = ast.query(query).body {
        return set_op_column(ast, left, at, width);
    }
    written_column(ast, query, at, width)
        .map_or_else(|| first_column(ast, query), |expr| ast.leftmost_span(expr))
}

/// A target of a sorted `SELECT` that is computed over the sorted rows: its place in the select
/// list, the expression, and each column it reads with the column of the output that carries it.
struct Postponed {
    at: usize,
    expr: ExprRef,
    reads: Vec<(ColumnBinding, usize)>,
}

/// Whether `Binder::moved` can copy an expression, which is one made of calls, casts,
/// comparisons, conjunctions, cases, columns and constants.
fn movable(plan: &Plan, expr: ExprRef) -> bool {
    struct Movable(bool);
    impl BoundExprVisitor for Movable {
        fn visit_column(&mut self, _expr: &ColumnExpr) {
            self.0 = true;
        }
        fn visit_constant(&mut self, _expr: &ConstantExpr) {
            self.0 = true;
        }
        fn visit_cast(&mut self, _expr: &CastExpr) {
            self.0 = true;
        }
        fn visit_compare(&mut self, _expr: &CompareExpr) {
            self.0 = true;
        }
        fn visit_conjunction(&mut self, _expr: &ConjunctionExpr) {
            self.0 = true;
        }
        fn visit_function(&mut self, _expr: &FunctionExpr) {
            self.0 = true;
        }
        fn visit_case(&mut self, _expr: &CaseExpr) {
            self.0 = true;
        }
        fn visit_input(&mut self, _expr: &InputExpr) {}
        fn visit_aggregate(&mut self, _expr: &AggregateExpr) {}
        fn visit_window(&mut self, _expr: &WindowExpr) {}
        fn visit_lambda(&mut self, _expr: &LambdaExpr) {}
        fn visit_lambda_param(&mut self, _expr: &LambdaParamExpr) {}
        fn visit_extension(&mut self, _expr: &dyn Expression) {}
    }
    let mut visitor = Movable(false);
    plan.expression(expr).accept(&mut visitor);
    if !visitor.0 {
        return false;
    }
    let mut operands = true;
    plan.for_each_operand(expr, &mut |operand| operands &= movable(plan, operand));
    operands
}

/// A key of the `ORDER BY` of a `SELECT`: the column of the projection that it sorts on, the
/// expression as written, and whether the column is one that the query does not select.
struct Sorted {
    position: usize,
    written: ast::ExprRef,
    extra: bool,
}

/// Checks the types of the columns of a recursive definition, as `analyzeCTE` of PostgreSQL does.
///
/// The non-recursive term fixes the type of each column, where a literal of no type is a `text`,
/// and the recursive term reads the rows of the round before at those types. The two terms then
/// meet as the sides of any `UNION` do, and the column has to come out of the union with the type
/// and the type modifier of the non-recursive term. Otherwise it is an error at the column of the
/// non-recursive term.
fn recursive_types(
    ast: &Ast,
    name: &str,
    (left, anchor): (ast::QueryRef, &Scope),
    (right, other): (ast::QueryRef, &Scope),
) -> Result<()> {
    for at in 0..anchor.len() {
        let (oid, typmod) = match side_type(ast, left, anchor, at).1 {
            SideType::Typed(oid, typmod) => (oid, typmod),
            SideType::Unknown => (brew_pgtypes::oid::TEXT, -1),
            SideType::Parameter | SideType::Other => continue,
        };
        let (written, recursive) = side_type(ast, right, other, at);
        let SideType::Typed(other_oid, other_typmod) = recursive else { continue };
        let common =
            brew_pgtypes::common_type(&[Some(oid), Some(other_oid)]).map_err(|mismatch| {
                let first = brew_pgtypes::format_type(mismatch.first);
                let second = brew_pgtypes::format_type(mismatch.other);
                let span = match mismatch.at {
                    0 => set_op_column(ast, left, at, anchor.len()),
                    _ => written
                        .map_or_else(|| first_column(ast, right), |expr| ast.leftmost_span(expr)),
                };
                Error::binder(format!(
                    "{} types {first} and {second} cannot be matched",
                    SetOp::Union.name()
                ))
                .state(SqlState::DATATYPE_MISMATCH)
                .with_span(span)
            })?;
        let overall = if oid == common && other_oid == common && typmod == other_typmod {
            typmod
        } else {
            -1
        };
        if common != oid || overall != typmod {
            return Err(Error::binder(format!(
                "recursive query \"{name}\" column {} has type {} in non-recursive term but type {} overall",
                at + 1,
                brew_pgtypes::format_type_with_typmod(oid, typmod),
                brew_pgtypes::format_type_with_typmod(common, overall),
            ))
            .state(SqlState::DATATYPE_MISMATCH)
            .hint("Cast the output of the non-recursive term to the correct type.")
            .with_span(set_op_column(ast, left, at, anchor.len())));
        }
    }
    Ok(())
}

/// The PostgreSQL type that a column declares, with its type modifier, as `exprType` and
/// `exprTypmod` of PostgreSQL see it: the type that a declaration or a cast wrote, or for a table
/// column the type of its values, whose modifier the logical type holds, as a `numeric(4,1)`
/// column is a `DECIMAL(4,1)`. Anything else declares no type.
pub(crate) fn declared_type(column: &Visible) -> Option<DeclaredType> {
    let origin = column.origin?;
    if let Some(declared) = origin.ty {
        let held = brew_pgtypes::logical_type(declared.oid).as_ref() == Some(&column.ty)
            || postgres_oid(&column.ty) == Some(declared.oid);
        return held.then_some(declared);
    }
    let oid = postgres_oid(&column.ty).filter(|_| origin.has_table())?;
    Some(DeclaredType { oid, typmod: brew_pgtypes::pg_type(&column.ty).typmod })
}

/// What `select_common_type` of PostgreSQL sees in a column of a side of a set operation.
enum SideType {
    /// A parameter of no type, which takes the type of the other side.
    Parameter,
    /// A string literal or a null, which has no type of its own.
    Unknown,
    /// A PostgreSQL type and its type modifier, which is -1 when it has none.
    Typed(u32, i32),
    /// A type that PostgreSQL does not have, such as a struct, which leaves the column to the pin.
    Other,
}

/// The expression that a side of a set operation writes as its column `at`, when there is one,
/// and what `select_common_type` sees in the column.
///
/// A side reads as the type its column declares, so a `char(n)` column is a `bpchar` and not the
/// `text` its value is, and it has the type modifier of the declaration.
fn side_type(
    ast: &Ast,
    query: ast::QueryRef,
    scope: &Scope,
    at: usize,
) -> (Option<ast::ExprRef>, SideType) {
    let ty = &scope.columns[at].ty;
    let written = written_column(ast, query, at, scope.len());
    let unknown = match written.map(|expr| ast.expression(expr)) {
        Some(node) if node.is::<ast::ParameterExpr>() => return (written, SideType::Parameter),
        Some(node)
            if matches!(
                node.downcast_ref::<ast::LiteralExpr>(),
                Some(ast::LiteralExpr { kind: LiteralKind::String, .. })
            ) =>
        {
            true
        }
        _ => *ty == LogicalType::Null,
    };
    if unknown {
        return (written, SideType::Unknown);
    }
    let declared = declared_type(&scope.columns[at]);
    let oid = match (declared, written) {
        (Some(declared), _) => Some(declared.oid),
        (None, Some(expr)) => written_oid(ast, expr, ty),
        (None, None) => postgres_oid(ty),
    };
    match oid {
        Some(oid) => {
            (written, SideType::Typed(oid, declared.map_or(-1, |declared| declared.typmod)))
        }
        None => (written, SideType::Other),
    }
}

/// The expression that a side of a set operation writes as its column `at`, when the side is a
/// plain `SELECT` whose targets are its columns one for one. A `UNION BY NAME` can have more
/// columns than either side, and a column past the end of this side is not written by it.
fn written_column(
    ast: &Ast,
    query: ast::QueryRef,
    at: usize,
    width: usize,
) -> Option<ast::ExprRef> {
    let ast::QueryBody::Select(select) = ast.query(query).body else {
        return None;
    };
    let targets = ast.target_list(ast.select(select).targets);
    let starred = targets.iter().any(|target| ast.is_expr::<ast::StarExpr>(target.expr));
    if starred || targets.len() != width {
        return None;
    }
    targets.get(at).map(|target| target.expr)
}

/// What was written between the two sides of a set operation.
#[derive(Clone, Copy)]
struct Operator {
    /// `UNION`, `EXCEPT` or `INTERSECT`.
    op: SetOp,
    /// `ALL`, `DISTINCT`, or neither, which means `DISTINCT` everywhere it is allowed.
    quantifier: Quantifier,
    /// Whether `BY NAME` was written, which only `UNION` takes.
    by_name: bool,
}

/// One column of the result of a set operation, and where each side keeps it.
struct Merged {
    /// The name it comes out under, which is the left side's when both sides wrote it.
    name: String,
    /// What it is, after the two sides' types have met.
    ty: LogicalType,
    /// Which column of the left side it is, absent when only the right side wrote it.
    left: Option<usize>,
    /// Which column of the right side it is, absent when only the left side wrote it.
    right: Option<usize>,
}

/// Matches the two sides of an ordinary set operation, which is first column to first column.
///
/// The names are the left side's, so `SELECT a FROM t UNION SELECT b FROM u` comes out as `a`.
fn match_by_position(left: &Scope, right: &Scope, op: SetOp) -> Result<Vec<Merged>> {
    if left.len() != right.len() {
        let context = op.name();
        return Err(Error::binder(format!(
            "Set operations can only apply to expressions with the same number of result columns, but left side has {} and right side has {}",
            left.len(),
            right.len()
        ))
        .state(SqlState::SYNTAX_ERROR)
        .pg(format!("each {context} query must have the same number of columns")));
    }
    let mut merged = Vec::with_capacity(left.len());
    for (at, (held, other)) in left.columns.iter().zip(&right.columns).enumerate() {
        merged.push(Merged {
            name: held.name.clone(),
            ty: meet(&held.ty, &other.ty)?,
            left: Some(at),
            right: Some(at),
        });
    }
    Ok(merged)
}

/// Matches the two sides of a `UNION BY NAME`, which is by column name and not by position.
///
/// The result has the left side's columns in the order the left side wrote them, then the right
/// side's columns the left side did not write, in the order the right side wrote them. A column
/// only one side wrote is that side's type and the other side fills it with a null, which is why
/// nothing here needs the two sides to be the same width. Names match without regard to case, and
/// the spelling that comes out is the left side's, both of which follow the rest of the engine.
fn match_by_name(left: &Scope, right: &Scope) -> Result<Vec<Merged>> {
    named_once(left)?;
    named_once(right)?;
    let mut merged = Vec::with_capacity(left.len() + right.len());
    for (at, held) in left.columns.iter().enumerate() {
        let other = right.columns.iter().position(|column| same_name(&column.name, &held.name));
        let ty = match other {
            Some(other) => meet(&held.ty, &right.columns[other].ty)?,
            None => held.ty.clone(),
        };
        merged.push(Merged { name: held.name.clone(), ty, left: Some(at), right: other });
    }
    for (at, held) in right.columns.iter().enumerate() {
        if left.columns.iter().any(|column| same_name(&column.name, &held.name)) {
            continue;
        }
        merged.push(Merged {
            name: held.name.clone(),
            ty: held.ty.clone(),
            left: None,
            right: Some(at),
        });
    }
    Ok(merged)
}

/// Refuses a side of a `UNION BY NAME` that wrote one name twice.
///
/// Matching by name needs the name to say which column, and a side that wrote `a` twice has no
/// answer to give. An ordinary union does not care, because there the position says which column.
/// The doubled quotes around the name are the reference binary's and not a mistake here.
fn named_once(scope: &Scope) -> Result<()> {
    for (at, held) in scope.columns.iter().enumerate() {
        if scope.columns[..at].iter().any(|column| same_name(&column.name, &held.name)) {
            return Err(Error::binder(format!(
                "UNION (ALL) BY NAME operation doesn't support duplicate names in the SELECT list - the name \"\"{}\"\" occurs multiple times",
                held.name
            )));
        }
    }
    Ok(())
}

/// The one type a column of a set operation comes out as, given what each side wrote.
fn meet(left: &LogicalType, right: &LogicalType) -> Result<LogicalType> {
    forced(left, right).ok_or_else(|| {
        Error::binder(format!(
            "Cannot combine a column of type {left} with a column of type {right} in a set operation"
        ))
    })
}

/// The type two columns of a set operation are brought to, which is the pin's `ForceMaxLogicalType`.
///
/// Two types with a type in common meet there. Two without one are forced to the one the pin ranks
/// higher, or the left one when they rank the same, and a row of the other side then fails its
/// cast. So `SELECT 1 UNION ALL SELECT 'a'` is a `VARCHAR`, `SELECT 1 UNION ALL SELECT DATE
/// '2020-01-01'` is a `DATE` whose first row fails to cast, and a side with no rows or only nulls
/// never notices. Lists, maps and structs are forced child by child, an enum is forced as the
/// string it reads as and `JSON` is kept whatever the other side is, all of which was measured on
/// every pair of types the pin has a value of.
fn forced(left: &LogicalType, right: &LogicalType) -> Option<LogicalType> {
    if let Some(met) = left.promote(right) {
        return Some(met);
    }
    Some(match (left, right) {
        (LogicalType::Json, _) | (_, LogicalType::Json) => LogicalType::Json,
        (LogicalType::Enum(_), other) => return forced(&LogicalType::Varchar, other),
        (other, LogicalType::Enum(_)) => return forced(other, &LogicalType::Varchar),
        (LogicalType::List(one), LogicalType::List(other)) => {
            LogicalType::list(forced(one, other)?)
        }
        (LogicalType::Array(one, size), LogicalType::Array(other, length)) => {
            LogicalType::array(forced(one, other)?, *size.max(length))
        }
        (LogicalType::Map(key, value), LogicalType::Map(other_key, other_value)) => {
            LogicalType::map(forced(key, other_key)?, forced(value, other_value)?)
        }
        (LogicalType::Struct(one), LogicalType::Struct(other)) => {
            forced_struct(one, other).map_or_else(|| left.clone(), LogicalType::Struct)
        }
        (LogicalType::Union(_) | LogicalType::AggregateState(_) | LogicalType::Type, _)
        | (_, LogicalType::Union(_) | LogicalType::AggregateState(_) | LogicalType::Type) => {
            return None;
        }
        _ => crate::bind::expr::forced_type(left, right),
    })
}

/// Two structs forced to one, field by field, the way [`LogicalType::promote`] meets them.
///
/// Named structs are matched by name and keep every field either has. An unnamed struct is matched
/// by position and takes the other side's names, and when the two are not the same size there is
/// no answer, which leaves the left side's type for the right side to fail its cast to, in the
/// pin's words.
fn forced_struct(left: &[Field], right: &[Field]) -> Option<Vec<Field>> {
    if Field::unnamed(left) || Field::unnamed(right) {
        if left.len() != right.len() {
            return None;
        }
        let named = if Field::unnamed(left) { right } else { left };
        let mut fields = Vec::with_capacity(left.len());
        for ((one, other), name) in left.iter().zip(right).zip(named) {
            fields.push(Field::new(name.name.clone(), forced(&one.ty, &other.ty)?));
        }
        return Some(fields);
    }
    let mut fields = left.to_vec();
    for field in right {
        match fields.iter_mut().find(|one| one.name.eq_ignore_ascii_case(&field.name)) {
            Some(one) => one.ty = forced(&one.ty, &field.ty)?,
            None => fields.push(field.clone()),
        }
    }
    Some(fields)
}

/// DuckDB's complaint about a named parameter that was given a null, which is a different sentence
/// for almost every parameter.
///
/// Three of them were measured on `v2.0.0-dev84237` and no two agree: `binary_as_string` is the
/// first, `all_varchar` is the second and `header` is the third. They read like three people each
/// writing the message in front of them, which is what they are, and a harness that compares error
/// text compares all of it. Anything not measured gets the first one, which is the most general of
/// the three.
fn null_parameter(function: TableFunction, parameter: &str) -> String {
    if function.json().is_some() {
        return format!("Cannot use NULL as argument to key \"{parameter}\"");
    }
    match parameter {
        "header" | "auto_detect" | "null_padding" | "ignore_errors" | "strict_mode"
        | "allow_quoted_nulls" | "parallel" => {
            format!("\"{parameter}\" expects a non-null boolean value (e.g. TRUE or 1)")
        }
        "force_not_null" => format!("Invalid value for '{parameter}' parameter"),
        "auto_type_candidates" => "read_csv auto_types requires a list as input".to_string(),
        "buffer_size" | "files_to_sniff" | "max_line_size" | "maximum_line_size"
        | "sample_size" | "skip" => {
            format!("\"{parameter}\" expects a non-null integer value")
        }
        "columns" => format!("{} columns requires a struct as input", function.name()),
        "types" | "dtypes" | "column_types" => {
            format!("{} \"{parameter}\" requires a struct or list as input", function.name())
        }
        "all_varchar" => format!("{} \"{parameter}\" cannot be NULL", function.name()),
        _ => format!("Cannot use NULL as argument to \"{parameter}\""),
    }
}

/// The complaint about a `REPLACE` entry that named a column the star did not stand for.
///
/// It reads like the complaint about any other name that is not there, down to the list of names
/// that are, because from the writer's side it is the same mistake.
pub(crate) fn missing_replacement(name: &str, input: &Scope) -> Error {
    Error::binder(format!(
        "Column \"{name}\" in REPLACE list not found in FROM clause{}",
        input.candidates()
    ))
}

/// Resolves the call written inside an `OVER`.
///
/// Every aggregate is also a window, which is why this goes through the same signature table the
/// aggregate path uses, and the ranking windows go through it too because they are rows in the same
/// table. Everything else is one of three refusals, and all three are the reference binary's: a name
/// it knows as a scalar and a name it does not know at all each get their own sentence there.
fn window_signature(name: &str, types: &[LogicalType]) -> Result<Resolved> {
    match kind_of(name) {
        Some(FunctionKind::Aggregate | FunctionKind::Window) => resolve(name, types),
        Some(FunctionKind::Scalar) => {
            Err(Error::catalog(format!("{name} is not an aggregate function")))
        }
        None => Err(Error::catalog(format!("Aggregate Function with name {name} does not exist!"))),
    }
}

/// The name the executor knows a call by, which is the name it was resolved to except for
/// `min(x, n)` and `max(x, n)`.
///
/// Those two are the pin's `arg_min(x, x, n)` and `arg_max(x, x, n)` with their own words for a bad
/// `n`, so the value goes in twice and the call goes to the executor under a name of its own,
/// because every path there that knows `max` knows it as one value over one argument.
fn top_values<'a>(name: &'a str, args: &mut Vec<ExprRef>) -> &'a str {
    let top = match name {
        "min" => "min_top",
        "max" => "max_top",
        _ => return name,
    };
    let &[value, n] = &args[..] else { return name };
    *args = vec![value, value, n];
    top
}

/// Whether a call is to one of the ordered-set aggregates, and whether it takes the value it reads
/// from its one `ORDER BY` key because it does not write one.
fn ordered_set(name: &str, written: usize, sorted: &[ast::OrderItem]) -> (bool, bool) {
    let name = name.to_ascii_lowercase();
    let wants = match name.as_str() {
        "quantile_cont" | "quantile_disc" | "quantile" => 1,
        "mode" => 0,
        _ => return (false, false),
    };
    (true, sorted.len() == 1 && written == wants)
}

/// A quantile fraction counted from the other end.
fn negated(value: &Value) -> Value {
    match *value {
        Value::Decimal { unscaled, width, scale } => {
            Value::Decimal { unscaled: -unscaled, width, scale }
        }
        Value::Double(share) => Value::Double(-share),
        Value::Float(share) => Value::Float(-share),
        ref whole => match share(whole) {
            Some(share) => Value::Double(-share),
            None => whole.clone(),
        },
    }
}

/// A numeric fraction as a double, or `None` for a value that is not a number.
#[expect(
    clippy::cast_precision_loss,
    reason = "a fraction is compared with -1 and 1, which a double holds exactly"
)]
fn share(value: &Value) -> Option<f64> {
    Some(match *value {
        Value::TinyInt(v) => f64::from(v),
        Value::SmallInt(v) => f64::from(v),
        Value::Integer(v) => f64::from(v),
        Value::BigInt(v) => v as f64,
        Value::HugeInt(v) => v as f64,
        Value::UTinyInt(v) => f64::from(v),
        Value::USmallInt(v) => f64::from(v),
        Value::UInteger(v) => f64::from(v),
        Value::UBigInt(v) => v as f64,
        Value::UHugeInt(v) => v as f64,
        Value::Float(v) => f64::from(v),
        Value::Double(v) => v,
        Value::Decimal { unscaled, scale, .. } => unscaled as f64 / 10f64.powi(i32::from(scale)),
        _ => return None,
    })
}

/// Whether a `GROUP BY` groups on every target that is not an aggregate, which `GROUP BY ALL` and
/// `GROUP BY *` on its own both ask for. A star with a list on it, or next to anything else, is
/// turned down the way the pin turns it down while it expands the stars.
fn groups_everything(ast: &Ast, select: &ast::Select) -> Result<bool> {
    let written = ast.expr_list(select.group_by);
    let alone = match *written {
        [only] => match ast.expr_as::<ast::StarExpr>(only) {
            Some(&ast::StarExpr { replacements, .. }) => {
                replacements.is_empty() && ast.star_lists(only) == ast::StarLists::default()
            }
            None => false,
        },
        _ => false,
    };
    if !alone && written.iter().any(|&item| crate::bind::columns::has_star(ast, item)) {
        return Err(Error::binder("STAR expression is not supported here"));
    }
    Ok(select.group_by_all || alone)
}

/// Whether anything under `node` calls a function that answers differently each time.
///
/// It looks at the expressions a side of a join is written with, which is a projection, a filter,
/// a grouping, a list of rows, a table function's arguments or a join's condition, and at
/// everything under those. See [`Binder::bind_held_side`].
fn volatile_node(plan: &Plan, node: NodeRef) -> bool {
    let any =
        |slice| plan.expr_list(slice).iter().any(|&expr| crate::bind::expr::volatile(plan, expr));
    let here = {
        let matched_relation = plan.node(node);

        if let Some(logical::Project { exprs, .. }) =
            matched_relation.downcast_ref::<logical::Project>().copied()
        {
            any(exprs)
        } else if let Some(logical::Filter { predicate, .. }) =
            matched_relation.downcast_ref::<logical::Filter>().copied()
        {
            crate::bind::expr::volatile(plan, predicate)
        } else if let Some(logical::Aggregate { groups, aggregates, .. }) =
            matched_relation.downcast_ref::<logical::Aggregate>().copied()
        {
            any(groups) || any(aggregates)
        } else if let Some(logical::Values { rows, .. }) =
            matched_relation.downcast_ref::<logical::Values>().copied()
        {
            plan.row_list(rows).iter().any(|&row| any(row))
        } else if let Some(logical::TableFunction { args, .. }) =
            matched_relation.downcast_ref::<logical::TableFunction>().copied()
        {
            any(args)
        } else if let Some((conditions,)) = matched_relation
            .downcast_ref::<logical::Join>()
            .copied()
            .map(|logical::Join { conditions, .. }| (conditions,))
            .or_else(|| {
                matched_relation
                    .downcast_ref::<logical::DependentJoin>()
                    .copied()
                    .map(|logical::DependentJoin { conditions, .. }| (conditions,))
            })
        {
            any(conditions)
        } else {
            false
        }
    };
    here || plan.node(node).inputs().any(|child| volatile_node(plan, child))
}

/// What a `JOIN BY (TYPE MARK)` whose condition a mark join cannot answer says, in the corpus's
/// words.
fn unsupported_mark() -> Error {
    Error::not_implemented("Unsupported explicit MARK join conditions".to_string())
}
