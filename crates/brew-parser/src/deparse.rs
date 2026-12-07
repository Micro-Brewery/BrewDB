//! An [`Ast`] written back out as SQL, the way DuckDB writes one.
//!
//! `duckdb_views().sql` is a deparse of the body rather than the text somebody typed, which was
//! measured: a view created with odd spacing, lower case type names and a comment in the middle
//! comes back normalised and without the comment. So the column needs a writer, and the writer has
//! to agree with the pin character for character or the column is a divergence on every view a
//! harness looks at.
//!
//! # This is not a pretty printer and it is not the printer in `transform`'s tests
//!
//! Two things are going on in the pin's output and only one of them is printing. `count(*)` comes
//! back as `count_star()`, `x IS TRUE` as `(CAST(x AS BOOLEAN) IS NOT DISTINCT FROM true)`,
//! `s LIKE 'a'` as `(s ~~ 'a')`, `[1, 2]` as `list_value(1, 2)`, `x IN (SELECT ...)` as
//! `(x = ANY(SELECT ...))` and a simple `CASE x WHEN 1` as a searched `CASE` with an `ELSE NULL`
//! nobody wrote. Those are rewrites DuckDB's transformer does on the way in, and what gets printed
//! is the rewritten tree. brew's AST keeps the written form, deliberately, because an error message
//! should say what was written. So the rewrites happen here, at the point of printing, and every one
//! of them is a line in this file with the measurement it came from next to it.
//!
//! `transform`'s tests have a printer of their own and it stays. It answers a different question:
//! what shape did the transform produce. Printing `IS TRUE` as a cast and a distinct test would hide
//! exactly the bug those tests are there to catch.
//!
//! # The parentheses
//!
//! Every binary operation is parenthesised, whatever the precedence, so `x + y * 2 - 1` is
//! `((x + (y * 2)) - 1)`. Every unary one parenthesises its operand instead, so `-x` is `-(x)`. That
//! is upstream's rule and it is also the only rule that is safe without a precedence table, since a
//! printer that leaves parentheses out has to be right about precedence in both directions.
//!
//! A few of the quirks that follow from printing this way are upstream's rather than anybody's
//! design, and they are reproduced because the column is a comparison. `CASE` is followed by two
//! spaces, because the slot for the operand of a simple `CASE` is filled in unconditionally and a
//! searched one leaves it empty. A `FROM` list has a space before each comma. A chain of three set
//! operations loses the space before the second operator.
//!
//! # What does not agree yet
//!
//! Two things, and neither is a printing question. Each one is a place where brew's transform
//! throws away something the pin keeps, so the answer is in `transform` and not here, and each has
//! an issue of its own. Two hundred and sixty two view bodies were measured against the pin and
//! these are what was left over, after `^` and `**` became two operators here as they are there.
//!
//! `LIMIT ALL` is dropped by the transform, since it means no limit, and the pin writes it back as
//! `LIMIT NULL`.
//!
//! A subscript is rewritten by the transform into the call it stands for, so `[1, 2][1]` is
//! `array_extract(list_value(1, 2), 1)` here and `list_value(1, 2)[1]` there. The pin does the same
//! rewrite at bind time and prints the subscript, so this one is a matter of doing it later.
//!
//! # What the parser cannot reach yet
//!
//! A body the parser refuses never gets here, so none of the following is a divergence today. They
//! were measured anyway, at the same time as the rest, because the measurement is the expensive part
//! and whoever adds the syntax will need the answer. A
//! `FILTER` keeps its own parentheses and parenthesises the condition inside them. `EXISTS` is
//! written without a space before the parenthesis. `x IN (SELECT ...)` is `(x = ANY(SELECT ...))` and
//! `x > ALL (SELECT ...)` is `(NOT (x <= ANY(SELECT ...)))`. A `WITH` loses the space after the last
//! bracket, so it reads `WITH a AS (SELECT 1 AS n)SELECT n FROM a`, and a recursive one writes the
//! column list as ` (n)` with a space. `LATERAL` goes. `TABLESAMPLE 10 PERCENT` is `TABLESAMPLE
//! System(10.0 PERCENT)`. `CUBE (x, y)` and `ROLLUP (x, y)` are both written out as the
//! `GROUPING SETS` they stand for. `{'a': 1}` is `struct_pack(a := 1)` and `MAP {'a': 1}` is
//! `"map"(list_value('a'), list_value(1))`. A list comprehension is expanded into the three nested
//! lambdas it is made of.

use crate::ast::{
    Ast, BinaryOp, CaseArm, ConflictAction, CreateViewRef, Distinct, Expr, ExprRef, InsertRef,
    JoinKind, LiteralKind, NONE, Nulls, Order, OrderItem, Quantifier, QueryBody, QueryRef,
    SelectRef, SetOp, Slice, Source, SourceRef, Statement, StrRef, Target, UnaryOp, WindowBound,
    WindowExclude, WindowRef, WindowUnit,
};
use crate::identifier::quoted;

/// A `CREATE VIEW` written back out, which is what `duckdb_views()` reports as `sql`, for a view
/// that went into `schema`.
///
/// The name loses its database and keeps its schema unless that is `main`, which was measured:
/// `CREATE VIEW main.v AS ...` and `CREATE VIEW db2.v AS ...` both come back as `CREATE VIEW v AS
/// ...`, and `CREATE VIEW s.v AS ...` comes back as it was. `OR REPLACE` and `IF NOT EXISTS` go
/// too, since what the column answers is what this view is and not what the statement that made
/// it asked for.
#[must_use]
pub fn create_view(ast: &Ast, index: CreateViewRef, schema: &str) -> String {
    let written = ast.create_view(index);
    let name = ast.name(written.name).last().unwrap_or_default();
    let temporary = if written.temporary { "TEMP " } else { "" };
    let mut out = format!("CREATE {temporary}VIEW ");
    if schema != "main" {
        out += &format!("{}.", quoted(schema));
    }
    out += &quoted(name);
    if !written.columns.is_empty() {
        // A space before the parenthesis, where `CREATE TABLE t(x INTEGER)` has none. Both were
        // measured and they really do differ.
        out += &format!(" ({})", names(ast, written.columns));
    }
    out + &format!(" AS {};", query(ast, written.query))
}

/// The statement `PREPARE` held as `written`, as `duckdb_prepared_statements()` reports it.
///
/// A query and an `INSERT` are written back out the way the pin writes them, which was measured:
/// `insert into t values (1)` comes back as `INSERT INTO t (VALUES (1))`, a conflict clause with
/// no key as `ON CONFLICT  DO NOTHING` with two spaces, and a key as `ON CONFLICT (b ) DO
/// NOTHING`. Anything else, which is an `UPDATE`, a `DELETE`, a `COPY` or an `ON CONFLICT DO
/// UPDATE`, is the text as it was written without the space around it and the semicolon.
#[must_use]
pub fn prepared(ast: &Ast, written: &str) -> String {
    match ast.statements.as_slice() {
        [Statement::Query(index)] => return query(ast, *index),
        [Statement::Insert(index)] => {
            if let Some(out) = insert(ast, *index) {
                return out;
            }
        }
        _ => {}
    }
    written.trim().trim_end_matches(';').trim_end().to_string()
}

/// One `INSERT` written back out, or `None` for one this does not write the pin's way yet.
fn insert(ast: &Ast, index: InsertRef) -> Option<String> {
    let held = ast.insert(index);
    if held.copy {
        return None;
    }
    let mut out = "INSERT ".to_string();
    let conflict = match held.conflict.map(|conflict| conflict.action) {
        None => "",
        Some(ConflictAction::Replace) => {
            out += "OR REPLACE ";
            ""
        }
        Some(ConflictAction::Nothing) => " ON CONFLICT ",
        Some(ConflictAction::Update { .. }) => return None,
    };
    out += &format!("INTO {}", parts(ast, held.name));
    if !held.columns.is_empty() {
        out += &format!(" ({})", names(ast, held.columns));
    }
    if held.source == NONE {
        out += " DEFAULT VALUES";
    } else if let QueryBody::Values(rows) = ast.query(held.source).body {
        out += &format!(" ({})", values(ast, rows));
    } else {
        out += &format!(" {}", query(ast, held.source));
    }
    if !conflict.is_empty() {
        out += conflict;
        let target = held.conflict.map(|conflict| conflict.target).unwrap_or_default();
        // The key is followed by a space inside its parentheses, which is the pin's.
        if target.is_empty() {
            out += " DO NOTHING";
        } else {
            out += &format!("({} ) DO NOTHING", names(ast, target));
        }
    }
    if let Some(returning) = held.returning {
        let QueryBody::Select(select) = ast.query(returning).body else { return None };
        let targets: Vec<String> = ast
            .target_list(ast.select(select).targets)
            .iter()
            .map(|target| aliased(ast, target))
            .collect();
        out += &format!(" RETURNING {}", targets.join(", "));
    }
    Some(out)
}

/// One query written back out.
#[must_use]
pub fn query(ast: &Ast, index: QueryRef) -> String {
    let held = ast.query(index);
    let mut out = with(ast, held.ctes);
    out += &match held.body {
        QueryBody::Select(select) => selection(ast, select),
        QueryBody::SetOp { op, quantifier, by_name, left, right } => {
            setop(ast, op, quantifier, by_name, left, right)
        }
        // A `VALUES` on its own becomes a select over it, named the way upstream names it. The name
        // is not a choice here: `CREATE VIEW v AS VALUES (1)` comes back with `AS valueslist` on it.
        QueryBody::Values(rows) => format!("SELECT * FROM ({}) AS valueslist", values(ast, rows)),
        QueryBody::Describe(inner) => format!("DESCRIBE ({})", query(ast, inner)),
        QueryBody::Show { name, .. } => format!("SHOW {}", ast.name_text(name)),
    };
    if held.order_by_all {
        // `ORDER BY ALL` is a star over the columns by the time it is printed.
        out += " ORDER BY COLUMNS(*)";
    } else if !held.order_by.is_empty() {
        let items: Vec<String> =
            ast.order_list(held.order_by).iter().map(|item| order(ast, item)).collect();
        out += &format!(" ORDER BY {}", items.join(", "));
    }
    if held.limit != NONE {
        // `LIMIT 10 PERCENT` comes back as `LIMIT (10) %`, which is upstream writing the percent
        // sign into the slot an operator goes in and getting the spacing wrong. Reproduced.
        if held.limit_percent {
            out += &format!(" LIMIT ({}) %", expr(ast, held.limit));
        } else {
            out += &format!(" LIMIT {}", expr(ast, held.limit));
        }
    }
    if held.offset != NONE {
        out += &format!(" OFFSET {}", expr(ast, held.offset));
    }
    out
}

/// The materialised `WITH` definitions in front of a query, or nothing when there are none.
///
/// The last bracket is not followed by a space, which is upstream's spacing and was measured: a
/// view defined with one comes back as `WITH c AS MATERIALIZED (SELECT 1 AS x)SELECT * FROM c`. A
/// column list is written with a space in front of it for the same reason.
fn with(ast: &Ast, ctes: Slice) -> String {
    if ctes.is_empty() {
        return String::new();
    }
    let written: Vec<String> = ast
        .cte_list(ctes)
        .iter()
        .map(|&index| {
            let held = ast.cte(index);
            let columns = if held.columns.is_empty() {
                String::new()
            } else {
                format!(" ({})", names(ast, held.columns))
            };
            if held.recursive {
                // A key is followed by two spaces, which is the pin's spacing. Measured.
                let key = if held.key.is_empty() {
                    String::new()
                } else {
                    let written: Vec<String> =
                        ast.target_list(held.key).iter().map(|key| aliased(ast, key)).collect();
                    format!(" USING KEY ({}) ", written.join(", "))
                };
                return format!(
                    "{}{columns}{key} AS ({})",
                    quoted(ast.string(held.name)),
                    recursive(ast, held.query)
                );
            }
            format!(
                "{}{columns} AS MATERIALIZED ({})",
                quoted(ast.string(held.name)),
                query(ast, held.query)
            )
        })
        .collect();
    let recursive = ast.cte_list(ctes).iter().any(|&index| ast.cte(index).recursive);
    format!("WITH {}{}", if recursive { "RECURSIVE " } else { "" }, written.join(", "))
}

/// The query of a definition that reads itself, which upstream prints with a spacing of its own:
/// `(SELECT 1) UNION  ALL (SELECT ...)`, with two spaces in front of `ALL`. Measured.
fn recursive(ast: &Ast, held: QueryRef) -> String {
    let QueryBody::SetOp { quantifier, left, right, .. } = ast.query(held).body else {
        return query(ast, held);
    };
    let all = if quantifier == Quantifier::All { " ALL " } else { "" };
    format!("({}) UNION {all}({})", query(ast, left), query(ast, right))
}

/// A set operation, with the spacing bug upstream has in it.
///
/// Each side is wrapped in parentheses unless it is itself a set operation, in which case it is
/// written bare. The bare case also loses the space that would follow it, which is why
/// `a UNION b UNION c` comes back as `(a) UNION (b)UNION (c)` and not with a space there. That is
/// the pin's output and it is a comparison, so it is what this writes.
fn setop(
    ast: &Ast,
    op: SetOp,
    quantifier: Quantifier,
    by_name: bool,
    left: QueryRef,
    right: QueryRef,
) -> String {
    let word = match op {
        SetOp::Union => "UNION",
        SetOp::Except => "EXCEPT",
        SetOp::Intersect => "INTERSECT",
    };
    // `UNION DISTINCT` comes back as `UNION`, since distinct is what the operator does anyway.
    let all = if matches!(quantifier, Quantifier::All) { " ALL" } else { "" };
    let named = if by_name { " BY NAME" } else { "" };
    format!("{}{word}{all}{named} {}", branch(ast, left, true), branch(ast, right, false))
}

/// One side of a set operation, parenthesised unless it is a set operation itself.
fn branch(ast: &Ast, index: QueryRef, left: bool) -> String {
    let text = query(ast, index);
    if matches!(ast.query(index).body, QueryBody::SetOp { .. }) {
        return text;
    }
    if left { format!("({text}) ") } else { format!("({text})") }
}

/// One select block, without the modifiers that hang off the query around it.
fn selection(ast: &Ast, index: SelectRef) -> String {
    let held = ast.select(index);
    let mut out = "SELECT".to_string();
    match held.distinct {
        Distinct::No => {}
        Distinct::Yes => out += " DISTINCT",
        Distinct::On(list) => out += &format!(" DISTINCT ON ({})", exprs(ast, list)),
    }
    let targets: Vec<String> =
        ast.target_list(held.targets).iter().map(|target| aliased(ast, target)).collect();
    out += &format!(" {}", targets.join(", "));
    if !held.from.is_empty() {
        // A space before the comma, which is upstream's and was measured on `FROM t t1, t t2`.
        let sources: Vec<String> =
            ast.source_list(held.from).iter().map(|&index| source(ast, index)).collect();
        out += &format!(" FROM {}", sources.join(" , "));
    }
    if held.filter != NONE {
        out += &format!(" WHERE {}", expr(ast, held.filter));
    }
    if held.group_by_all {
        out += " GROUP BY ALL";
    } else if !held.group_by.is_empty() {
        out += &format!(" GROUP BY {}", exprs(ast, held.group_by));
    }
    if held.having != NONE {
        out += &format!(" HAVING {}", expr(ast, held.having));
    }
    if held.qualify != NONE {
        out += &format!(" QUALIFY {}", expr(ast, held.qualify));
    }
    out
}

/// One entry of a target list, with its alias if it was given one.
fn aliased(ast: &Ast, target: &Target) -> String {
    let written = expr(ast, target.expr);
    if target.alias == NONE {
        return written;
    }
    format!("{written} AS {}", quoted(ast.string(target.alias)))
}

/// One entry of an order by list.
fn order(ast: &Ast, item: &OrderItem) -> String {
    let mut out = expr(ast, item.expr);
    match item.order {
        Order::Unstated => {}
        Order::Ascending => out += " ASC",
        Order::Descending => out += " DESC",
        Order::Using { operator, .. } => {
            out += " USING ";
            out += ast.string(operator);
        }
    }
    match item.nulls {
        Nulls::Unstated => {}
        Nulls::First => out += " NULLS FIRST",
        Nulls::Last => out += " NULLS LAST",
    }
    out
}

/// One entry of a `FROM` clause.
fn source(ast: &Ast, index: SourceRef) -> String {
    match ast.source(index) {
        Source::Table { name, alias, columns } => label(ast, parts(ast, name), alias, columns),
        // The name it was written with, since the definition is somewhere else in the tree and a
        // reference to it is a name where a table goes.
        Source::Cte { cte, alias, columns, recurring } => {
            let name = quoted(ast.string(ast.cte(cte).name));
            let name = if recurring { format!("recurring.{name}") } else { name };
            label(ast, name, alias, columns)
        }
        Source::Subquery { query: inner, alias, columns } => {
            label(ast, format!("({})", query(ast, inner)), alias, columns)
        }
        Source::Function { name, args, alias, columns, .. } => {
            let written: Vec<String> =
                ast.target_list(args).iter().map(|arg| argument(ast, arg)).collect();
            let call = format!("{}({})", parts(ast, name), written.join(", "));
            label(ast, call, alias, columns)
        }
        Source::Calls { calls, alias, columns } => {
            let written: Vec<String> =
                ast.expr_list(calls).iter().map(|&call| expr(ast, call)).collect();
            label(ast, format!("ROWS FROM ({})", written.join(", ")), alias, columns)
        }
        // A `VALUES` in a `FROM` clause is wrapped in a select of its own, named `valueslist`, and
        // then given whatever alias was written. Measured, including the name.
        Source::Values { rows, alias, columns } => {
            let inner = format!("(SELECT * FROM ({}) AS valueslist)", values(ast, rows));
            label(ast, inner, alias, columns)
        }
        Source::Join { left, right, kind, natural, on, using } => {
            let word = match kind {
                JoinKind::Inner => "INNER",
                JoinKind::Left => "LEFT",
                JoinKind::Right => "RIGHT",
                // `FULL OUTER JOIN` loses the `OUTER`, and a `NATURAL JOIN` gains an `INNER`.
                JoinKind::Full => "FULL",
                JoinKind::Semi => "SEMI",
                JoinKind::Anti => "ANTI",
                JoinKind::Cross => "CROSS",
                JoinKind::Positional => "POSITIONAL",
                JoinKind::Mark => "MARK",
                JoinKind::Single => "SINGLE",
                JoinKind::RightSemi => "RIGHT_SEMI",
                JoinKind::RightAnti => "RIGHT_ANTI",
            };
            let natural = if natural { "NATURAL " } else { "" };
            // The kinds only `JOIN BY` can write come back out as `JOIN BY`. Measured.
            let by = matches!(
                kind,
                JoinKind::Mark | JoinKind::Single | JoinKind::RightSemi | JoinKind::RightAnti
            );
            let mut out = if by {
                format!("({} JOIN BY (TYPE {word}) {}", source(ast, left), source(ast, right))
            } else {
                format!("({} {natural}{word} JOIN {}", source(ast, left), source(ast, right))
            };
            if on != NONE {
                // A second pair of parentheses around a condition that has its own, so an equality
                // comes out as `ON ((a.x = b.y))`.
                out += &format!(" ON ({})", expr(ast, on));
            }
            if !using.is_empty() {
                out += &format!(" USING ({})", names(ast, using));
            }
            out + ")"
        }
        Source::Pivot { pivot } => pivot_source(ast, pivot),
    }
}

/// A `PIVOT` or an `UNPIVOT`, the way the pin's `PivotRef::ToString` writes one.
///
/// A bare name in a pivot's `IN` list is the string it spells, so it is written as one.
fn pivot_source(ast: &Ast, index: u32) -> String {
    let pivot = ast.pivot(index);
    let group = |list: Slice| {
        if list.len == 1 { names(ast, list) } else { format!("({})", names(ast, list)) }
    };
    let mut out = source(ast, pivot.source);
    if pivot.unpivot {
        out += " UNPIVOT ";
        if pivot.include_nulls {
            out += "INCLUDE NULLS ";
        }
        out += &format!("({}", group(pivot.values));
    } else {
        let written: Vec<String> =
            ast.target_list(pivot.aggregates).iter().map(|target| aliased(ast, target)).collect();
        out += &format!(" PIVOT ({}", written.join(", "));
    }
    out += " FOR";
    for column in ast.pivot_column_list(pivot.columns) {
        if pivot.unpivot {
            out += &format!(" {} IN ", group(column.names));
        } else {
            out += &format!(" ({}) IN ", exprs(ast, column.exprs));
        }
        if column.enum_name != NONE {
            out += &quoted(ast.string(column.enum_name));
            continue;
        }
        let entries: Vec<String> = ast
            .target_list(column.entries)
            .iter()
            .map(|entry| {
                let written = match ast.expr(entry.expr) {
                    Expr::Column { name } if !pivot.unpivot && name.len == 1 => {
                        string(&ast.name_text(name))
                    }
                    _ => expr(ast, entry.expr),
                };
                if entry.alias == NONE {
                    written
                } else {
                    format!("{written} AS {}", quoted(ast.string(entry.alias)))
                }
            })
            .collect();
        out += &format!("({})", entries.join(", "));
    }
    if !pivot.groups.is_empty() {
        out += &format!(" GROUP BY {}", names(ast, pivot.groups));
    }
    out += ")";
    if pivot.alias != NONE {
        out += &format!(" AS {}", quoted(ast.string(pivot.alias)));
        if !pivot.columns_alias.is_empty() {
            out += &format!("({})", names(ast, pivot.columns_alias));
        }
    }
    out
}

/// One argument of a table function, which is an expression or a name and an expression.
///
/// A named one is parenthesised and written with `=`, so `read_csv(f, header = true)` comes back as
/// `read_csv(f, ("header" = true))`. The name goes through the quoting rule like any other
/// identifier, which is why `header` gains quotes there.
fn argument(ast: &Ast, arg: &Target) -> String {
    if arg.alias == NONE {
        return expr(ast, arg.expr);
    }
    format!("({} = {})", quoted(ast.string(arg.alias)), expr(ast, arg.expr))
}

/// A from item with its alias and column list, if it was given either.
fn label(ast: &Ast, written: String, alias: StrRef, columns: Slice) -> String {
    let mut out = written;
    if alias != NONE {
        out += &format!(" AS {}", quoted(ast.string(alias)));
    }
    if !columns.is_empty() {
        out += &format!("({})", names(ast, columns));
    }
    out
}

/// The rows of a `VALUES`, with the keyword in front of them.
fn values(ast: &Ast, rows: Slice) -> String {
    let written: Vec<String> =
        ast.rows(rows).iter().map(|&row| format!("({})", exprs(ast, row))).collect();
    format!("VALUES {}", written.join(", "))
}

/// One expression, written back out.
///
/// Public because the binder names an unaliased target after the text that produced it, and for a
/// window call that text is this one: `SELECT sum(x) OVER (ORDER BY x)` has a column called
/// `sum(x) OVER (ORDER BY x)` and getting there any other way would be a second deparser.
pub fn expression(ast: &Ast, index: ExprRef) -> String {
    expr(ast, index)
}

/// One expression.
fn expr(ast: &Ast, index: ExprRef) -> String {
    match ast.expr(index) {
        Expr::Star { qualifier, replacements } => star(ast, index, qualifier, replacements),
        Expr::Columns { inner, unpacked } => {
            format!("{}COLUMNS({})", if unpacked { "*" } else { "" }, expr(ast, inner))
        }
        Expr::Fields { record } => format!("({}).*", expr(ast, record)),
        Expr::Column { name } => parts(ast, name),
        Expr::Positional { index } => format!("#{index}"),
        Expr::Literal { kind, text } => literal(ast, kind, text),
        Expr::Unary { op, operand } => unary(ast, op, operand),
        Expr::Binary { op, left, right } => binary(ast, op, left, right),
        Expr::Function { name, args, distinct, filter } => {
            let sorted = ast.aggregate_order(index);
            let (list, named) = ast.written_args(index, args);
            let written = call(ast, name, list, distinct, filter, named, sorted);
            if ast.exports_state(index) { written + " EXPORT_STATE" } else { written }
        }
        held @ Expr::Window { .. } => window(ast, index, held),
        Expr::Cast { operand, ty, try_cast } => {
            let word = if try_cast { "TRY_CAST" } else { "CAST" };
            format!("{word}({} AS {})", expr(ast, operand), typename(ast.string(ty)))
        }
        Expr::Case { operand, arms, otherwise } => case(ast, operand, arms, otherwise),
        Expr::Between { operand, low, high, negated } => {
            let written = format!(
                "({} BETWEEN {} AND {})",
                expr(ast, operand),
                expr(ast, low),
                expr(ast, high)
            );
            if negated { format!("(NOT {written})") } else { written }
        }
        Expr::In { operand, list, negated } => {
            let written = format!("({} IN ({}))", expr(ast, operand), exprs(ast, list));
            if negated { format!("(NOT {written})") } else { written }
        }
        Expr::InSubquery { operand, query: inner, negated } => {
            let any = format!("({} = ANY({}))", expr(ast, operand), query(ast, inner));
            if negated { format!("(NOT {any})") } else { any }
        }
        Expr::QuantifiedSubquery { operand, op, query: inner, all } => {
            let (op, negate) = if all { (negated_comparison(op), true) } else { (op, false) };
            let word = comparison_word(op);
            let any = format!("({} {word} ANY({}))", expr(ast, operand), query(ast, inner));
            if negate { format!("(NOT {any})") } else { any }
        }
        Expr::QuantifiedArray { operand, op, array, all } => {
            let quantifier = if all { "ALL" } else { "ANY" };
            let word = operator_word(ast, op);
            format!("({} {word} {quantifier}({}))", expr(ast, operand), expr(ast, array))
        }
        Expr::Parameter { name } => format!("${}", ast.string(name)),
        Expr::Default => "DEFAULT".to_string(),
        // A bracketed list is a call to `list_value`, including when it is empty.
        Expr::List { items } => format!("list_value({})", exprs(ast, items)),
        // And a parenthesised list is a call to `row`, which needs its quotes because it is a
        // keyword.
        Expr::Row { items } => format!("\"row\"({})", exprs(ast, items)),
        // A braced struct is a call to `struct_pack` with every field passed by name.
        Expr::Struct { names, values } => {
            let fields: Vec<String> = ast
                .name(names)
                .zip(ast.expr_list(values))
                .map(|(name, &value)| format!("{} := {}", quoted(name), expr(ast, value)))
                .collect();
            format!("struct_pack({})", fields.join(", "))
        }
        // Upstream brackets a lambda whole, and names the parameters the way it names columns.
        Expr::Lambda { params, body } => {
            let params: Vec<String> = ast.name(params).map(quoted).collect();
            format!("(lambda {}: {})", params.join(", "), expr(ast, body))
        }
        Expr::Subquery { query: inner, array: false } => format!("({})", query(ast, inner)),
        Expr::Subquery { query: inner, array: true } => format!("ARRAY({})", query(ast, inner)),
        Expr::Exists { query: inner, negated } => {
            let exists = format!("EXISTS({})", query(ast, inner));
            if negated { format!("(NOT {exists})") } else { exists }
        }
        Expr::MultiAssign { source, .. } => expr(ast, source),
        Expr::Extension(ext) => crate::expression::deparse_extension(ast, index, ext),
    }
}

fn comparison_word(op: BinaryOp) -> &'static str {
    match op {
        BinaryOp::Eq => "=",
        BinaryOp::NotEq => "!=",
        BinaryOp::Lt => "<",
        BinaryOp::Gt => ">",
        BinaryOp::LtEq => "<=",
        BinaryOp::GtEq => ">=",
        _ => unreachable!("the grammar permits only a comparison before ANY or ALL"),
    }
}

fn negated_comparison(op: BinaryOp) -> BinaryOp {
    match op {
        BinaryOp::Eq => BinaryOp::NotEq,
        BinaryOp::NotEq => BinaryOp::Eq,
        BinaryOp::Lt => BinaryOp::GtEq,
        BinaryOp::Gt => BinaryOp::LtEq,
        BinaryOp::LtEq => BinaryOp::Gt,
        BinaryOp::GtEq => BinaryOp::Lt,
        _ => unreachable!("the grammar permits only a comparison before ANY or ALL"),
    }
}

/// A star, with the qualifier and the replace list it may have been written with.
fn star(ast: &Ast, index: ExprRef, qualifier: Slice, replacements: Slice) -> String {
    let mut out =
        if qualifier.is_empty() { "*".to_string() } else { format!("{}.*", parts(ast, qualifier)) };
    let lists = ast.star_lists(index);
    if !lists.exclude.is_empty() {
        let written: Vec<String> =
            ast.name_list(lists.exclude).iter().map(|&name| parts(ast, name)).collect();
        out += &format!(" EXCLUDE ({})", written.join(", "));
    }
    if !replacements.is_empty() {
        let written: Vec<String> =
            ast.target_list(replacements).iter().map(|target| aliased(ast, target)).collect();
        out += &format!(" REPLACE ({})", written.join(", "));
    }
    if !lists.renames.is_empty() {
        let written: Vec<String> =
            ast.target_list(lists.renames).iter().map(|target| aliased(ast, target)).collect();
        out += &format!(" RENAME ({})", written.join(", "));
    }
    out
}

/// One literal.
fn literal(ast: &Ast, kind: LiteralKind, text: StrRef) -> String {
    match kind {
        // `true` and `false` in lower case, which is the pin's spelling whichever way they were
        // written.
        LiteralKind::Null => "NULL".to_string(),
        LiteralKind::True => "true".to_string(),
        LiteralKind::False => "false".to_string(),
        LiteralKind::Number => number(ast.string(text)),
        LiteralKind::String => string(ast.string(text)),
        // A blob prints as a string of its escaped form cast to `BLOB`, so `X'ab'` comes back as
        // `'\xAB'::BLOB`.
        LiteralKind::Blob => format!("{}::BLOB", string(ast.string(text))),
    }
}

/// A numeric literal, written back as the value it was read as rather than as the text.
///
/// The value is what upstream prints, so the shape of the literal decides the shape of the answer.
/// A literal with an exponent in it is a DOUBLE and comes back in whatever form a double prints in.
/// One with a point in it is a DECIMAL of the width and scale that were written, so the digits after
/// the point survive exactly, trailing zeros and all, and only the digits in front of it are tidied.
/// One with neither is an integer. The underscores a long number can be written with are a way of
/// writing it and not part of it, so `1_000` is `1000` in all three.
fn number(written: &str) -> String {
    let text = written.replace('_', "");
    if text.contains(['e', 'E']) {
        return double(&text);
    }
    let Some((whole, fraction)) = text.split_once('.') else {
        return leading(&text).to_string();
    };
    // `1.` is a decimal of scale zero, which prints without the point, and `.5` keeps the empty
    // side it was written with rather than growing a zero. Both were measured.
    if fraction.is_empty() {
        return leading(whole).to_string();
    }
    format!("{}.{fraction}", if whole.is_empty() { "" } else { leading(whole) })
}

/// A run of digits with the zeros in front of it dropped, down to one digit.
fn leading(digits: &str) -> &str {
    let trimmed = digits.trim_start_matches('0');
    if trimmed.is_empty() { &digits[digits.len().saturating_sub(1)..] } else { trimmed }
}

/// A double, in the form the formatting library upstream uses prints one in.
///
/// Plain digits while the decimal exponent is between minus four and fifteen, and the exponent form
/// outside that, with at least two digits of exponent and a sign that is written even when it is a
/// plus. So `1e3` is `1000.0`, `1e15` is `1000000000000000.0`, `1e16` is `1e+16`, `5e-4` is `0.0005`
/// and `5e-5` is `5e-05`. A plain one always has a point in it, which is what tells a double from an
/// integer when it is read back.
fn double(text: &str) -> String {
    let Ok(value) = text.parse::<f64>() else {
        return text.to_string();
    };
    // The shortest digits that read back as this value, which is what `{:e}` is, and the exponent
    // that goes with them. Rust writes that form as `2.5e-5`, so the exponent is the tail.
    let shortest = format!("{value:e}");
    let (mantissa, exponent) = shortest.split_once('e').unwrap_or((shortest.as_str(), "0"));
    let exponent: i32 = exponent.parse().unwrap_or(0);
    if (-4..=15).contains(&exponent) {
        let plain = format!("{value}");
        return if plain.contains('.') { plain } else { plain + ".0" };
    }
    let sign = if exponent < 0 { '-' } else { '+' };
    format!("{mantissa}e{sign}{:02}", exponent.abs())
}

/// A string literal, with the one character that has to be escaped escaped.
///
/// Only the quote. A newline written as `e'\n'` comes back as a real newline inside the quotes,
/// which was measured, so everything else goes out as the byte it is.
fn string(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// A prefix or postfix operator.
fn unary(ast: &Ast, op: UnaryOp, operand: ExprRef) -> String {
    // `-1` is a number and not a negation of one, so a minus in front of a numeric constant folds
    // into it and `- -3` folds twice and comes back as `3`. A plus does not fold, which is why
    // `+3` comes back as `+(3)`.
    if matches!(op, UnaryOp::Negate)
        && let Some(number) = negated(ast, operand)
    {
        return number;
    }
    let written = expr(ast, operand);
    match op {
        UnaryOp::Not => format!("(NOT {written})"),
        UnaryOp::Negate => format!("-({written})"),
        UnaryOp::Plus => format!("+({written})"),
        UnaryOp::BitNot => format!("~({written})"),
        // `x!` is a call to `factorial` by the time it is printed.
        UnaryOp::Factorial => format!("factorial({written})"),
        UnaryOp::Named(symbol) => format!("{}({written})", ast.string(symbol)),
        UnaryOp::IsNull => format!("({written} IS NULL)"),
        UnaryOp::IsNotNull => format!("({written} IS NOT NULL)"),
        // `IS UNKNOWN` is `IS NULL` and nothing else, so it prints as the thing it means.
        UnaryOp::IsUnknown => format!("({written} IS NULL)"),
        UnaryOp::IsNotUnknown => format!("({written} IS NOT NULL)"),
        // And the four tests against a boolean are a cast and a distinct test, which is what they
        // are defined to be: `x IS TRUE` is false rather than null for a null `x`, and a plain
        // `x = true` would not be.
        UnaryOp::IsTrue => distinct(&written, "true", true),
        UnaryOp::IsNotTrue => distinct(&written, "true", false),
        UnaryOp::IsFalse => distinct(&written, "false", true),
        UnaryOp::IsNotFalse => distinct(&written, "false", false),
    }
}

/// What `IS TRUE` and its three relatives are written as.
fn distinct(operand: &str, against: &str, same: bool) -> String {
    let word = if same { "IS NOT DISTINCT FROM" } else { "IS DISTINCT FROM" };
    format!("(CAST({operand} AS BOOLEAN) {word} {against})")
}

/// The text of a numeric constant with a minus applied to it, and `None` for anything else.
///
/// Recursive, because the fold happens on the way in and applies again to what it produced. A minus
/// in front of a minus in front of `3` is the constant `3`.
fn negated(ast: &Ast, index: ExprRef) -> Option<String> {
    match ast.expr(index) {
        Expr::Literal { kind: LiteralKind::Number, text } => {
            Some(format!("-{}", number(ast.string(text))))
        }
        Expr::Unary { op: UnaryOp::Negate, operand } => {
            let inner = negated(ast, operand)?;
            Some(inner.strip_prefix('-').unwrap_or(&inner).to_string())
        }
        _ => None,
    }
}

/// An infix operator, parenthesised.
fn binary(ast: &Ast, op: BinaryOp, left: ExprRef, right: ExprRef) -> String {
    let (left, right) = (expr(ast, left), expr(ast, right));
    // The three that are not written as an operator at all.
    match op {
        BinaryOp::SimilarTo => return format!("regexp_full_match({left}, {right})"),
        BinaryOp::NotSimilarTo => return format!("(NOT regexp_full_match({left}, {right}))"),
        // The arguments swap, so `ts AT TIME ZONE 'UTC'` is `timezone('UTC', ts)`.
        BinaryOp::AtTimeZone => return format!("timezone({right}, {left})"),
        // And the one that is written as an operator and is not parenthesised.
        BinaryOp::Collate => return format!("{left} COLLATE {right}"),
        _ => {}
    }
    format!("({left} {} {right})", operator_word(ast, op))
}

/// How an infix operator is written back out.
fn operator_word(ast: &Ast, op: BinaryOp) -> &str {
    match op {
        BinaryOp::Or => "OR",
        BinaryOp::And => "AND",
        BinaryOp::Eq => "=",
        BinaryOp::NotEq => "!=",
        BinaryOp::Lt => "<",
        BinaryOp::Gt => ">",
        BinaryOp::LtEq => "<=",
        BinaryOp::GtEq => ">=",
        BinaryOp::IsDistinctFrom => "IS DISTINCT FROM",
        BinaryOp::IsNotDistinctFrom => "IS NOT DISTINCT FROM",
        BinaryOp::Add => "+",
        BinaryOp::Subtract => "-",
        BinaryOp::Multiply => "*",
        BinaryOp::Divide => "/",
        BinaryOp::IntegerDivide => "//",
        BinaryOp::Modulo => "%",
        // Whichever of `^` and `**` was written is what the pin prints, and both arrive here as one
        // operator, so one spelling has to stand for both. See the module doc.
        BinaryOp::Power => "**",
        BinaryOp::Caret => "^",
        BinaryOp::BitAnd => "&",
        BinaryOp::BitOr => "|",
        BinaryOp::ShiftLeft => "<<",
        BinaryOp::ShiftRight => ">>",
        BinaryOp::Concat => "||",
        // The four pattern operators have a word spelling and a symbol spelling, and the symbol is
        // what comes back whichever was written.
        BinaryOp::Like => "~~",
        BinaryOp::NotLike => "!~~",
        BinaryOp::ILike => "~~*",
        BinaryOp::NotILike => "!~~*",
        BinaryOp::Glob => "~~~",
        BinaryOp::Regex => "~",
        BinaryOp::NotRegex => "!~",
        BinaryOp::RegexInsensitive => "~*",
        BinaryOp::NotRegexInsensitive => "!~*",
        BinaryOp::Arrow => "->",
        BinaryOp::LongArrow => "->>",
        BinaryOp::Contains => "@>",
        BinaryOp::ContainedBy => "<@",
        BinaryOp::Overlaps => "&&",
        BinaryOp::StartsWith => "^@",
        BinaryOp::InetContainedByOrEq => "<<=",
        BinaryOp::InetContainsOrEq => ">>=",
        BinaryOp::Named(name) => ast.string(name),
        BinaryOp::SimilarTo | BinaryOp::NotSimilarTo | BinaryOp::AtTimeZone | BinaryOp::Collate => {
            unreachable!("the four that return above")
        }
    }
}

/// A function call.
fn call(
    ast: &Ast,
    name: Slice,
    list: &[ExprRef],
    distinct: bool,
    filter: ExprRef,
    named: &[Target],
    sorted: &[OrderItem],
) -> String {
    let written = parts(ast, name);
    // `count(*)` is a different function from `count`, and the star is how it is spelled rather than
    // an argument it takes, so it prints under the name it really has. `count()` with nothing in it
    // is the third spelling of the same function and prints under that name too.
    if written.eq_ignore_ascii_case("count") {
        let starred = list.len() == 1
            && matches!(ast.expr(list[0]), Expr::Star { qualifier, replacements }
                if qualifier.is_empty() && replacements.is_empty());
        if starred || list.is_empty() {
            return format!("count_star(){}", filtered(ast, filter));
        }
    }
    let word = if distinct { "DISTINCT " } else { "" };
    let mut listed = argument_list(ast, list, named);
    if !sorted.is_empty() {
        let items: Vec<String> = sorted.iter().map(|item| order(ast, item)).collect();
        listed.push_str(&format!(" ORDER BY {}", items.join(", ")));
    }
    format!("{}({word}{listed}){}", operator(ast, name, &written), filtered(ast, filter))
}

/// The arguments of a call, with the named ones after the positional ones, the way they had to be
/// written.
fn argument_list(ast: &Ast, list: &[ExprRef], named: &[Target]) -> String {
    let mut listed: Vec<String> = list.iter().map(|&item| expr(ast, item)).collect();
    for target in named {
        listed.push(format!("{} := {}", quoted(ast.string(target.alias)), expr(ast, target.expr)));
    }
    listed.join(", ")
}

/// The `FILTER` a call was written with, or nothing at all when it was written without one.
///
/// The word `WHERE` is always printed even when it was not written, because upstream prints it: a
/// view defined with `FILTER (x > 1)` comes back with `FILTER (WHERE (x > 1))`.
#[must_use]
pub fn filtered(ast: &Ast, filter: ExprRef) -> String {
    if filter == NONE { String::new() } else { format!(" FILTER (WHERE {})", expr(ast, filter)) }
}

/// A call with its window, which is the form a window target with no alias is named after.
///
/// The frame is printed only when it is not the default one, which is what upstream does and which
/// is why `sum(x) OVER (ORDER BY x RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)` comes back
/// as `sum(x) OVER (ORDER BY x)`. A single bound is printed as the pair it stands for, so
/// `ROWS UNBOUNDED PRECEDING` comes back as `ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`.
///
/// The whole expression is taken rather than its parts, because there are eight of them now and a
/// call with eight arguments is one the reader has to count along to read.
fn window(ast: &Ast, index: ExprRef, held: Expr) -> String {
    let Expr::Window { name, args, distinct, filter, ignore_nulls, order: sorted, spec } = held
    else {
        return String::new();
    };
    let word = if distinct { "DISTINCT " } else { "" };
    // The `ORDER BY` inside the brackets goes back where it was written, after the arguments and
    // before `IGNORE NULLS`, which is the order the grammar has them in.
    let sorted = if sorted.is_empty() {
        String::new()
    } else {
        let items: Vec<String> =
            ast.order_list(sorted).iter().map(|item| order(ast, item)).collect();
        format!(" ORDER BY {}", items.join(", "))
    };
    // `RESPECT NULLS` is the default and upstream drops it, so only the other one is written.
    let nulls = if ignore_nulls { " IGNORE NULLS" } else { "" };
    let written = parts(ast, name);
    // `count(*) OVER ()` comes back as `count() OVER ()`, where the same call without a window
    // comes back as `count_star()`. The star goes and the name stays, which is upstream's answer
    // and not the one the ordinary call path gives.
    let (list, named) = ast.written_args(index, args);
    let bare = list.len() == 1
        && matches!(ast.expr(list[0]), Expr::Star { qualifier, replacements }
            if qualifier.is_empty() && replacements.is_empty());
    let inner = if bare { String::new() } else { argument_list(ast, list, named) };
    format!(
        "{}({word}{inner}{sorted}{nulls}){} {}",
        operator(ast, name, &written),
        filtered(ast, filter),
        over(ast, spec)
    )
}

/// The `OVER (...)` of a window call, which the expansion of a macro written with one puts after
/// the aggregate in its body.
#[must_use]
pub fn over(ast: &Ast, spec: WindowRef) -> String {
    let held = ast.window(spec);
    let mut inside: Vec<String> = Vec::new();
    if !held.partition.is_empty() {
        inside.push(format!("PARTITION BY {}", exprs(ast, held.partition)));
    }
    if !held.order.is_empty() {
        let items: Vec<String> =
            ast.order_list(held.order).iter().map(|item| order(ast, item)).collect();
        inside.push(format!("ORDER BY {}", items.join(", ")));
    }
    if !held.frame_is_default() {
        let unit = match held.unit {
            WindowUnit::Rows => "ROWS",
            WindowUnit::Range => "RANGE",
            WindowUnit::Groups => "GROUPS",
        };
        let mut frame =
            format!("{unit} BETWEEN {} AND {}", bound(ast, held.start), bound(ast, held.end));
        frame += match held.exclude {
            WindowExclude::NoOthers => "",
            WindowExclude::CurrentRow => " EXCLUDE CURRENT ROW",
            WindowExclude::Group => " EXCLUDE GROUP",
            WindowExclude::Ties => " EXCLUDE TIES",
        };
        inside.push(frame);
    }
    format!("OVER ({})", inside.join(" "))
}

/// One end of a window frame.
fn bound(ast: &Ast, end: WindowBound) -> String {
    match end {
        WindowBound::UnboundedPreceding => "UNBOUNDED PRECEDING".to_string(),
        WindowBound::Preceding(offset) => format!("{} PRECEDING", expr(ast, offset)),
        WindowBound::CurrentRow => "CURRENT ROW".to_string(),
        WindowBound::Following(offset) => format!("{} FOLLOWING", expr(ast, offset)),
        WindowBound::UnboundedFollowing => "UNBOUNDED FOLLOWING".to_string(),
    }
}

/// The name a call is written back under, which is the name it was written with for all but two.
///
/// `coalesce` and `ifnull` are grammar rules rather than function names, so they come back as the
/// one thing the rule stands for, upper case and unquoted. That holds for the one argument form as
/// well: `coalesce(x)` is `COALESCE(x)` and not `x`. No other name does this, which was measured,
/// and `nullif` is the one to check against because it looks like it should and does not.
fn operator(ast: &Ast, name: Slice, written: &str) -> String {
    let one = ast.name(name).next().unwrap_or_default();
    let alone = ast.name(name).count() == 1;
    if alone && (one.eq_ignore_ascii_case("coalesce") || one.eq_ignore_ascii_case("ifnull")) {
        return "COALESCE".to_string();
    }
    if alone && one.eq_ignore_ascii_case("try") {
        return "TRY".to_string();
    }
    written.to_string()
}

/// A `CASE`, always searched and always with an `ELSE`.
///
/// A simple `CASE x WHEN 1 THEN 'a'` is rewritten into `CASE WHEN x = 1 THEN 'a' ELSE NULL END` on
/// the way in, so both forms print the same way. The two spaces after `CASE` are upstream leaving
/// the operand slot empty and writing the space around it anyway.
fn case(ast: &Ast, operand: ExprRef, arms: Slice, otherwise: ExprRef) -> String {
    let mut out = "CASE ".to_string();
    for arm in ast.arm_list(arms) {
        let when = when(ast, operand, arm);
        out += &format!(" WHEN ({when}) THEN ({})", expr(ast, arm.then));
    }
    let last = if otherwise == NONE { "NULL".to_string() } else { expr(ast, otherwise) };
    out + &format!(" ELSE {last} END")
}

/// The condition of one arm, which is the arm's own for a searched `CASE` and an equality for a
/// simple one.
fn when(ast: &Ast, operand: ExprRef, arm: &CaseArm) -> String {
    if operand == NONE {
        return expr(ast, arm.when);
    }
    format!("({} = {})", expr(ast, operand), expr(ast, arm.when))
}

/// A type as upstream writes one, which is two rules and not one.
///
/// A name the SQL standard spells is resolved and written back under the one name its type has, so
/// `int` is `INTEGER`, `numeric(5)` is `DECIMAL(5)`, `character varying` is `VARCHAR` and `real` is
/// `FLOAT`. Every other name is written back exactly as somebody typed it, case and all and without
/// quotes, so `text` stays `text`, `TEXT` stays `TEXT` and `int4` stays `int4`. All of that was
/// measured a name at a time, and the split is not arbitrary: the standard names are the ones the
/// grammar has rules for, and everything else is a name the parser hands to the catalog to look up
/// later, so the text is all it has.
///
/// This walks the text rather than going through the type system, because the type system throws
/// away what has to survive here. `DECIMAL(5)` and `DECIMAL` both become a width and a scale, and
/// `VARCHAR(10)` becomes `VARCHAR`, but upstream prints back the length that was written.
#[must_use]
pub fn typename(text: &str) -> String {
    let text = text.trim();
    // A trailing `[]` or `[3]` is a list or an array of whatever is in front of it, and the element
    // is resolved the same way: `int[]` is `INTEGER[]` while `int4[]` stays `int4[]`.
    if let Some(open) = suffix(text) {
        return typename(&text[..open]) + &text[open..];
    }
    let (base, arguments) = arguments(text);
    // `enum('a','b')` is written back with a space after each comma, whatever it was written with,
    // and with the word in the case it was written in.
    if let (true, Some(inside)) = (base.eq_ignore_ascii_case("enum"), arguments) {
        return format!("{base}({})", pieces(inside).join(", "));
    }
    let Some(name) = standard(base) else {
        let base = unquote(base);
        return match arguments {
            Some(arguments) => format!("{}({arguments})", catalogued(&base)),
            None => catalogued(&base),
        };
    };
    match (name, arguments) {
        // `STRUCT(a bool)` and `UNION(a int)` are a name and a type each, and the name keeps the
        // case it was written in while the type goes round again.
        ("STRUCT" | "UNION", Some(inside)) => {
            let written: Vec<String> = pieces(inside).iter().map(|piece| field(piece)).collect();
            format!("{name}({})", written.join(", "))
        }
        ("MAP", Some(inside)) => {
            let written: Vec<String> = pieces(inside).iter().map(|piece| typename(piece)).collect();
            format!("{name}({})", written.join(", "))
        }
        // The width and the scale of a decimal and the length of a string survive, because upstream
        // prints the modifiers it was given rather than the ones the type ended up with.
        ("DECIMAL" | "VARCHAR", Some(inside)) => {
            format!("{name}({})", pieces(inside).join(", "))
        }
        // And everything else drops them, because they chose the type rather than sitting on it.
        // `float(10)` is a `FLOAT` and there is nothing left of the ten.
        _ => name.to_string(),
    }
}

/// A type name the grammar has no rule for, which is a name for the catalog to look up later.
///
/// Written back as it stands, with the case it was written in and with no quotes, because all the
/// parser has is the text. `bool`, `TEXT`, `int4`, `timestamptz` and `Mixed` all come back exactly
/// as they went in, which was measured a name at a time.
///
/// `json` is the one exception in the whole list and it comes back quoted. That is not a rule about
/// json, it is what happens to a name the parser resolves on its own rather than leaving for the
/// catalog: the type it lands on carries the written name as its label, and a label is written back
/// through the identifier rule, which quotes a keyword. `json` is the only name that is both a
/// keyword and one of those, so it is the only one where the difference shows. The case that was
/// written survives it, so `JSON` is `"JSON"` and `json` is `"json"`.
fn catalogued(base: &str) -> String {
    if base.eq_ignore_ascii_case("json") { quoted(base) } else { base.to_string() }
}

/// A name with its quotes taken off, if it had any.
fn unquote(base: &str) -> String {
    match base.strip_prefix('"').and_then(|rest| rest.strip_suffix('"')) {
        Some(inside) => inside.replace("\"\"", "\""),
        None => base.to_string(),
    }
}

/// Where the trailing `[]` or `[3]` of a list or an array type starts, if there is one.
fn suffix(text: &str) -> Option<usize> {
    let rest = text.strip_suffix(']')?;
    let open = rest.rfind('[')?;
    rest[open + 1..].bytes().all(|byte| byte.is_ascii_digit()).then_some(open)
}

/// A type split into the name and whatever was in the parentheses after it.
fn arguments(text: &str) -> (&str, Option<&str>) {
    let Some(rest) = text.strip_suffix(')') else {
        return (text, None);
    };
    let mut depth = 0usize;
    for (at, byte) in rest.bytes().enumerate() {
        match byte {
            b'(' if depth == 0 => depth = 1,
            b'(' => depth += 1,
            b')' => depth -= 1,
            _ => continue,
        }
        if depth == 1 && byte == b'(' {
            return (rest[..at].trim(), Some(rest[at + 1..].trim()));
        }
    }
    (text, None)
}

/// The entries of an argument list, split on the commas that are not inside anything.
fn pieces(inside: &str) -> Vec<&str> {
    let mut found = Vec::new();
    let (mut depth, mut quoted, mut text, mut start) = (0usize, false, false, 0usize);
    for (at, byte) in inside.bytes().enumerate() {
        match byte {
            b'"' if !text => quoted = !quoted,
            // An enum label is a string, and a comma inside one is part of the label.
            b'\'' if !quoted => text = !text,
            _ if quoted || text => {}
            b'(' | b'[' => depth += 1,
            b')' | b']' => depth = depth.saturating_sub(1),
            b',' if depth == 0 => {
                found.push(inside[start..at].trim());
                start = at + 1;
            }
            _ => {}
        }
    }
    found.push(inside[start..].trim());
    found
}

/// One field of a `STRUCT` or a `UNION`, which is a name and then a type.
fn field(piece: &str) -> String {
    let mut quoting = false;
    for (at, byte) in piece.bytes().enumerate() {
        match byte {
            b'"' => quoting = !quoting,
            byte if byte.is_ascii_whitespace() && !quoting => {
                let name = piece[..at].trim();
                let name =
                    if name.starts_with('"') { quoted(&unquote(name)) } else { name.to_string() };
                return format!("{name} {}", typename(&piece[at + 1..]));
            }
            _ => {}
        }
    }
    piece.to_string()
}

/// The one name a type the SQL standard spells is written back under, and nothing for any other.
///
/// Several words for the ones the standard writes with several. The list is short because it is the
/// standard's list and not DuckDB's: `HUGEINT`, `TEXT`, `BLOB` and the rest of the names DuckDB adds
/// are not in here, and they are the ones that come back exactly as they were written.
fn standard(base: &str) -> Option<&'static str> {
    const NAMES: &[(&str, &str)] = &[
        ("BOOLEAN", "BOOLEAN"),
        ("INT", "INTEGER"),
        ("INTEGER", "INTEGER"),
        ("SMALLINT", "SMALLINT"),
        ("BIGINT", "BIGINT"),
        ("DEC", "DECIMAL"),
        ("DECIMAL", "DECIMAL"),
        ("NUMERIC", "DECIMAL"),
        ("REAL", "FLOAT"),
        ("FLOAT", "FLOAT"),
        ("DOUBLE PRECISION", "DOUBLE"),
        ("CHAR", "VARCHAR"),
        ("CHARACTER", "VARCHAR"),
        ("CHARACTER VARYING", "VARCHAR"),
        ("NATIONAL CHARACTER", "VARCHAR"),
        ("NATIONAL CHARACTER VARYING", "VARCHAR"),
        ("VARCHAR", "VARCHAR"),
        ("BIT", "BIT"),
        ("TIME", "TIME"),
        ("TIME WITH TIME ZONE", "TIME WITH TIME ZONE"),
        ("TIME WITHOUT TIME ZONE", "TIME"),
        ("TIMESTAMP", "TIMESTAMP"),
        ("TIMESTAMP WITH TIME ZONE", "TIMESTAMP WITH TIME ZONE"),
        ("TIMESTAMP WITHOUT TIME ZONE", "TIMESTAMP"),
        ("INTERVAL", "INTERVAL"),
        ("STRUCT", "STRUCT"),
        ("UNION", "UNION"),
        ("MAP", "MAP"),
    ];
    let written: Vec<&str> = base.split_whitespace().collect();
    let written = written.join(" ");
    NAMES
        .iter()
        .find(|(spelling, _)| spelling.eq_ignore_ascii_case(&written))
        .map(|(_, name)| *name)
}

/// A run of expressions, comma separated.
fn exprs(ast: &Ast, list: Slice) -> String {
    let written: Vec<String> = ast.expr_list(list).iter().map(|&item| expr(ast, item)).collect();
    written.join(", ")
}

/// A run of identifiers, comma separated, each quoted if it has to be.
fn names(ast: &Ast, list: Slice) -> String {
    ast.name(list).map(quoted).collect::<Vec<_>>().join(", ")
}

/// A dotted name, each part quoted if it has to be.
fn parts(ast: &Ast, list: Slice) -> String {
    ast.name(list).map(quoted).collect::<Vec<_>>().join(".")
}

