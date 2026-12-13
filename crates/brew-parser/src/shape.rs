//! An [`Ast`] written out as text with every field, so that a test can compare two trees.
//!
//! Two transforms build an [`Ast`]: the one in `brew_parser_duckdb::transform`, from the parse tree of the
//! vendored DuckDB grammar, and the one in `brew-pgparser`, from the raw parse tree of PostgreSQL.
//! For a statement that both dialects read the same way, the two trees must be the same. The
//! arenas of the two can hold the nodes in a different order, so `==` on two [`Ast`] values does
//! not tell. This module writes each node with its indexes followed, and two trees are the same
//! when their text is the same.
//!
//! This is not the printer of [`crate::deparse`], which writes SQL the way DuckDB writes it, and
//! it is not the printer of the tests of `brew_parser_duckdb::transform`, which leaves fields out on purpose.
//! This one leaves nothing out of a query or an expression. The source ranges are not written,
//! because the two grammars do not end a node at the same byte.
//!
//! The statements other than a query, `EXPLAIN` and the written statements are written with their
//! `Debug` text, with the indexes in them not followed. The transform of `brew-pgparser` does not
//! build them yet, and each one gets a writer when it does.

use std::fmt::Write as _;

use crate::ast::{
    Ast, CaseExpr, ConflictAction, Distinct, ExprRef, FunctionExpr, Insert, NONE, Order, OrderItem,
    QueryBody, QueryRef, Slice, Source, SourceRef, StarExpr, Statement, StrRef, Target,
    WindowBound, WindowExpr, WindowRef,
};

/// Every statement of the script, one on each line.
#[must_use]
pub fn script(ast: &Ast) -> String {
    ast.statements.iter().map(|&statement| self::statement(ast, statement) + "\n").collect()
}

/// One statement.
#[must_use]
pub fn statement(ast: &Ast, statement: Statement) -> String {
    let shape = Shape { ast };
    match statement {
        Statement::Query(query) => shape.query(query),
        Statement::Explain { query, analyze, statistics, codegen, .. } => {
            format!(
                "explain{{analyze: {analyze}, statistics: {statistics}, codegen: {codegen}, {}}}",
                shape.query(query)
            )
        }
        Statement::Insert(index) => shape.insert("insert", ast.insert(index)),
        Statement::Update(index) => shape.insert("update", ast.insert(index)),
        Statement::Delete(index) => shape.insert("delete", ast.insert(index)),
        other => format!("{other:?}"),
    }
}

/// One expression.
#[must_use]
pub fn expression(ast: &Ast, expr: ExprRef) -> String {
    Shape { ast }.expr(expr)
}

/// One query.
#[must_use]
pub fn query(ast: &Ast, query: QueryRef) -> String {
    Shape { ast }.query(query)
}

pub(crate) fn shape_string(ast: &Ast, index: StrRef) -> String {
    Shape { ast }.string(index)
}

pub(crate) fn shape_names(ast: &Ast, slice: Slice) -> String {
    Shape { ast }.names(slice)
}

pub(crate) fn shape_exprs(ast: &Ast, slice: Slice) -> String {
    Shape { ast }.exprs(slice)
}

pub(crate) fn shape_star(ast: &Ast, expr: ExprRef, star: StarExpr) -> String {
    let shape = Shape { ast };
    let lists = ast.star_lists(expr);
    let renames = shape.targets(lists.renames);
    let excluded: Vec<String> =
        ast.name_list(lists.exclude).iter().map(|&name| shape.names(name)).collect();
    format!(
        "star{{{}, replace: {}, exclude: [{}], rename: {renames}}}",
        shape.names(star.qualifier),
        shape.targets(star.replacements),
        excluded.join(", ")
    )
}

pub(crate) fn shape_function(ast: &Ast, expr: ExprRef, func: FunctionExpr) -> String {
    let shape = Shape { ast };
    let mut out = format!(
        "call{{{}, {}, distinct: {}, filter: {}",
        shape.names(func.name),
        shape.exprs(func.args),
        func.distinct,
        shape.expr(func.filter)
    );
    shape.call_extras(expr, &mut out);
    out + "}"
}

pub(crate) fn shape_window(ast: &Ast, expr: ExprRef, win: WindowExpr) -> String {
    let shape = Shape { ast };
    let mut out = format!(
        "over{{{}, {}, distinct: {}, filter: {}, ignore_nulls: {}, order: {}, {}",
        shape.names(win.name),
        shape.exprs(win.args),
        win.distinct,
        shape.expr(win.filter),
        win.ignore_nulls,
        shape.order(ast.order_list(win.order)),
        shape.window(win.spec)
    );
    shape.call_extras(expr, &mut out);
    out + "}"
}

pub(crate) fn shape_case(ast: &Ast, case: CaseExpr) -> String {
    let shape = Shape { ast };
    let arms: Vec<String> = ast
        .arm_list(case.arms)
        .iter()
        .map(|arm| format!("{} => {}", shape.expr(arm.when), shape.expr(arm.then)))
        .collect();
    format!(
        "case{{{}, [{}], else {}}}",
        shape.expr(case.operand),
        arms.join(", "),
        shape.expr(case.otherwise)
    )
}

struct Shape<'a> {
    ast: &'a Ast,
}

impl Shape<'_> {
    /// A string in single quotes, or `-` for `NONE`.
    fn string(&self, index: StrRef) -> String {
        if index == NONE { "-".to_string() } else { format!("'{}'", self.ast.string(index)) }
    }

    /// A run of strings.
    fn names(&self, slice: Slice) -> String {
        let names: Vec<String> =
            self.ast.parts[slice.range()].iter().map(|&part| self.string(part)).collect();
        format!("[{}]", names.join(", "))
    }

    /// A run of expressions.
    fn exprs(&self, slice: Slice) -> String {
        let items: Vec<String> =
            self.ast.expr_list(slice).iter().map(|&item| self.expr(item)).collect();
        format!("[{}]", items.join(", "))
    }

    /// A run of targets.
    fn targets(&self, slice: Slice) -> String {
        self.target_list(self.ast.target_list(slice))
    }

    fn target_list(&self, targets: &[Target]) -> String {
        let items: Vec<String> = targets
            .iter()
            .map(|target| format!("{} as {}", self.expr(target.expr), self.string(target.alias)))
            .collect();
        format!("[{}]", items.join(", "))
    }

    /// A run of sort keys.
    fn order(&self, items: &[OrderItem]) -> String {
        let items: Vec<String> = items
            .iter()
            .map(|item| {
                let order = match item.order {
                    Order::Using { operator, .. } => {
                        format!("Using({})", self.ast.string(operator))
                    }
                    order => format!("{order:?}"),
                };
                format!("{} {order} {:?}", self.expr(item.expr), item.nulls)
            })
            .collect();
        format!("[{}]", items.join(", "))
    }

    /// The rows of a `VALUES`.
    fn rows(&self, slice: Slice) -> String {
        let rows: Vec<String> = self.ast.rows(slice).iter().map(|&row| self.exprs(row)).collect();
        format!("[{}]", rows.join(", "))
    }

    fn window(&self, spec: WindowRef) -> String {
        let held = self.ast.window(spec);
        let bound = |bound: WindowBound| match bound {
            WindowBound::Preceding(offset) => format!("preceding {}", self.expr(offset)),
            WindowBound::Following(offset) => format!("following {}", self.expr(offset)),
            other => format!("{other:?}"),
        };
        format!(
            "window{{partition: {}, order: {}, {:?} {} {} {:?}}}",
            self.exprs(held.partition),
            self.order(self.ast.order_list(held.order)),
            held.unit,
            bound(held.start),
            bound(held.end),
            held.exclude
        )
    }

    /// The side tables of a call, which most calls do not have.
    fn call_extras(&self, call: ExprRef, out: &mut String) {
        let named = self.ast.named_args(call);
        if !named.is_empty() {
            let _ = write!(out, ", named: {}", self.target_list(named));
        }
        if let Some(&(_, positional, written)) =
            self.ast.named_written.iter().find(|(held, _, _)| *held == call)
        {
            let _ = write!(out, ", written: {positional} {}", self.targets(written));
        }
        if let Some((message, said)) = self.ast.misnamed(call) {
            let _ = write!(out, ", misnamed: {message:?} {said:?}");
        }
        let order = self.ast.aggregate_order(call);
        if !order.is_empty() {
            let _ = write!(out, ", order: {}", self.order(order));
        }
        if self.ast.exports_state(call) {
            out.push_str(", export_state");
        }
    }

    fn expr(&self, expr: ExprRef) -> String {
        if expr == NONE {
            return "-".to_string();
        }
        let mut out = String::new();
        let _ = self.ast.expression(expr).shape(self.ast, expr, &mut out);
        out
    }

    fn source(&self, source: SourceRef) -> String {
        let ast = self.ast;
        match ast.source(source) {
            Source::Table { name, alias, columns } => format!(
                "table{{{}, alias: {}, columns: {}}}",
                self.names(name),
                self.string(alias),
                self.names(columns)
            ),
            Source::Cte { cte, alias, columns, recurring } => format!(
                "cte{{{}, alias: {}, columns: {}, recurring: {recurring}}}",
                self.string(ast.cte(cte).name),
                self.string(alias),
                self.names(columns)
            ),
            Source::Subquery { query, alias, columns } => format!(
                "subquery{{{}, alias: {}, columns: {}}}",
                self.query(query),
                self.string(alias),
                self.names(columns)
            ),
            Source::Function { name, args, alias, columns, pragma } => format!(
                "function{{{}, {}, alias: {}, columns: {}, pragma: {pragma}}}",
                self.names(name),
                self.targets(args),
                self.string(alias),
                self.names(columns)
            ),
            Source::Calls { calls, alias, columns } => format!(
                "calls{{{}, alias: {}, columns: {}}}",
                self.exprs(calls),
                self.string(alias),
                self.names(columns)
            ),
            Source::Values { rows, alias, columns } => format!(
                "values{{{}, alias: {}, columns: {}}}",
                self.rows(rows),
                self.string(alias),
                self.names(columns)
            ),
            Source::Join { left, right, kind, natural, on, using } => format!(
                "join{{{kind:?}, natural: {natural}, {}, {}, on: {}, using: {}}}",
                self.source(left),
                self.source(right),
                self.expr(on),
                self.names(using)
            ),
            Source::Pivot { pivot } => format!("{:?}", ast.pivot(pivot)),
        }
    }

    fn groupings(&self, items: Slice) -> String {
        use crate::ast::GroupingItem;
        let list = self
            .ast
            .grouping_list(items)
            .iter()
            .map(|&item| match self.ast.grouping(item) {
                GroupingItem::Expression(expression) => self.expr(expression),
                GroupingItem::Empty => "empty".to_string(),
                GroupingItem::Tuple(children) => format!("tuple{}", self.groupings(children)),
                GroupingItem::Rollup(children) => format!("rollup{}", self.groupings(children)),
                GroupingItem::Cube(children) => format!("cube{}", self.groupings(children)),
                GroupingItem::Sets(children) => format!("sets{}", self.groupings(children)),
            })
            .collect::<Vec<_>>();
        format!("[{}]", list.join(", "))
    }

    fn query(&self, index: QueryRef) -> String {
        if index == NONE {
            return "-".to_string();
        }
        let ast = self.ast;
        let query = ast.query(index);
        let mut out = String::from("query{");
        for &cte in ast.cte_list(query.ctes) {
            let held = ast.cte(cte);
            let _ = write!(
                out,
                "with {}{} recursive: {}, key: {}, dml: {} as {}, ",
                self.string(held.name),
                self.names(held.columns),
                held.recursive,
                self.targets(held.key),
                held.dml.map_or_else(|| "-".to_string(), |dml| statement(ast, dml)),
                self.query(held.query)
            );
        }
        out += &match query.body {
            QueryBody::Select(select) => {
                let select = ast.select(select);
                let distinct = match select.distinct {
                    Distinct::No => "no".to_string(),
                    Distinct::Yes => "yes".to_string(),
                    Distinct::On(on) => format!("on {}", self.exprs(on)),
                };
                let from: Vec<String> =
                    ast.source_list(select.from).iter().map(|&from| self.source(from)).collect();
                format!(
                    "select{{distinct: {distinct}, {}, from: [{}], where: {}, group: {}, group_all: {}, having: {}, qualify: {}}}",
                    self.targets(select.targets),
                    from.join(", "),
                    self.expr(select.filter),
                    if select.groupings.is_empty() {
                        self.exprs(select.group_by)
                    } else {
                        self.groupings(select.groupings)
                    },
                    select.group_by_all,
                    self.expr(select.having),
                    self.expr(select.qualify)
                )
            }
            QueryBody::SetOp { op, quantifier, by_name, left, right } => format!(
                "{op:?}{{{quantifier:?}, by_name: {by_name}, {}, {}}}",
                self.query(left),
                self.query(right)
            ),
            QueryBody::Values(rows) => format!("values{}", self.rows(rows)),
            QueryBody::Describe(inner) => format!("describe{{{}}}", self.query(inner)),
            QueryBody::Show { name, relation } => {
                format!("show{{{}, {}}}", self.names(name), self.query(relation))
            }
        };
        let _ = write!(
            out,
            ", order: {}, order_all: {}, limit: {}, percent: {}, offset: {}}}",
            self.order(ast.order_list(query.order_by)),
            query.order_by_all,
            self.expr(query.limit),
            query.limit_percent,
            self.expr(query.offset)
        );
        if query.with_ties {
            out.insert_str(out.len() - 1, ", with ties");
        }
        out
    }

    fn insert(&self, word: &str, insert: Insert) -> String {
        let conflict = match insert.conflict {
            None => "-".to_string(),
            Some(conflict) => {
                let action = match conflict.action {
                    ConflictAction::Update { columns, query } => {
                        format!("update {} {}", self.names(columns), self.query(query))
                    }
                    other => format!("{other:?}"),
                };
                format!("{} {action}", self.names(conflict.target))
            }
        };
        format!(
            "{word}{{{}, columns: {}, {}, returning: {}, conflict: {conflict}, copy: {}, overriding: {:?}, truncate: {:?}}}",
            self.names(insert.name),
            self.names(insert.columns),
            self.query(insert.source),
            insert.returning.map_or_else(|| "-".to_string(), |query| self.query(query)),
            insert.copy_format.map_or_else(|| "false".to_string(), |key| self.string(key)),
            insert.overriding,
            insert.truncate
        )
    }
}
