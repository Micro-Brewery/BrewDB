//! AST shape recognition for statements that can execute directly without full binding or
//! pipeline planning.
//!
//! Prepared statements and single-statement text queries that match a known keyed shape — trickle
//! inserts, point lookups, bounded single-key range scans, composite index/key prefix scans,
//! single-row keyed updates/deletes, and single-row upserts — are recognized once from their
//! parsed AST into [`Short`]. Downstream physical/engine execution validates catalog metadata and
//! either executes directly against storage or falls back to the general bound plan.

use std::sync::{Arc, Mutex, PoisonError};

use brew_catalog::{NameStamp, QualifiedName};
use brew_common::{IdentifierCompare, LogicalType, Origin, Value};
use brew_parser::ast::{self, Ast};
use brew_parser::statement::{
    DeleteStatement, InsertStatement, SelectStatement, SqlStatement, UpdateStatement,
};

use crate::bind::Parameters;

/// An `INSERT INTO t [(columns)] VALUES (row), ...` whose items are parameters or `NULL`, with
/// no `ON CONFLICT` after the rows and a `RETURNING` of columns at most.
///
/// This is the trickle insert, one row or a few per statement, and binding it builds a plan of a
/// projection over a `VALUES` only for the executor to walk it back down to the rows. So the shape
/// is read once here, and an execution that finds a plain table under the name puts the row
/// straight in. A column the statement leaves out gets its default here when the default is a
/// constant, a `nextval` or the time of the transaction. Anything else the shape does not settle
/// by itself, a constraint, another default or a value that needs more than a widening to fit its
/// column, goes the long way, so the errors and the answers are the ones the plan gives. A
/// `RETURNING` of the table's columns gives them from the rows as they went in.
#[derive(Debug, Clone)]
pub struct Direct {
    /// The table's name, as it was written.
    pub name: Vec<String>,
    /// The column list, empty when the statement did not write one.
    pub columns: Vec<String>,
    /// The rows, each one item for each column the statement names.
    pub rows: Vec<Vec<Item>>,
    /// The `RETURNING` list, read as a [`Lookup`] that sets nothing equal.
    pub returning: Option<Lookup>,
    /// How the session that read the statement compares a column name with a name of the table.
    pub compare: IdentifierCompare,
    /// What the last execution worked out about the table, kept while the catalog stays as it was.
    pub found: Found,
}

/// A direct insert target depends on the catalog generation and search path revision.
///
/// Resolving the name and matching the column list cost more than putting the row in, and neither
/// changes until the catalog does. The insert itself moves the generation on, so it is the
/// generation after the insert that is kept.
#[derive(Debug, Default)]
pub struct Found(Mutex<Option<CachedInsert>>);

#[derive(Debug)]
struct CachedInsert {
    stamp: NameStamp,
    name: QualifiedName,
    targets: Targets,
}

impl Found {
    /// The name and targets found at `stamp`, taken out so the caller can hand them back.
    pub fn take(&self, stamp: NameStamp) -> Option<(QualifiedName, Targets)> {
        let mut found = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        match found.take() {
            Some(entry) if entry.stamp == stamp => Some((entry.name, entry.targets)),
            _ => None,
        }
    }

    /// Keeps `name` and `targets` as what the catalog holds at `stamp`.
    pub fn keep(&self, stamp: NameStamp, name: QualifiedName, targets: Targets) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) =
            Some(CachedInsert { stamp, name, targets });
    }
}

/// Where the items of a [`Direct`] row land, and what goes into the columns the row leaves out.
#[derive(Debug, Clone)]
pub struct Targets {
    /// The column of each item, in the order of the items.
    pub at: Vec<usize>,
    /// Each column the row leaves out that has a default, with the default.
    pub fills: Vec<(usize, Fill)>,
    /// The columns the `RETURNING` list gives, with their names and types.
    pub returning: Option<Arc<Target>>,
}

/// A column default that a [`Direct`] insert can supply with no plan.
#[derive(Debug, Clone)]
pub enum Fill {
    /// A constant, already of the column's type.
    Value(Value),
    /// `nextval('name')`, retaining the already resolved sequence counter.
    Next(Arc<brew_common::sequence::Counter>),
    /// `now()` or `current_timestamp`, the start of the transaction.
    Now,
}

impl Clone for Found {
    /// A copy starts over, since nothing it would keep is worth sharing.
    fn clone(&self) -> Self {
        Self::default()
    }
}

/// A `SELECT` of columns of one table whose `WHERE` sets every column of one of its keys equal to
/// a parameter, and nothing else: no join, no grouping, no order, no limit.
///
/// That is the point read of `13-the-point-path.md`, and the plan for it binds the statement,
/// optimizes it and builds a pipeline sized for thousands of rows to read one. So the shape is
/// read once here, and an execution whose names still resolve the way they did finds the row by
/// its key. What the shape cannot settle by itself goes the long way: a name that is not a table
/// of the table's columns, columns that are not a key, or a value that is not already its
/// column's type.
#[derive(Debug, Clone)]
pub struct Lookup {
    /// The table's name, as it was written.
    pub name: Vec<String>,
    /// The alias the table was given, if any, which is then the only qualifier a column takes.
    pub alias: Option<String>,
    /// What the select list asks for, in order.
    pub picks: Vec<Pick>,
    /// Each column the `WHERE` names, as written, with the item it is set equal to.
    pub equal: Vec<(Vec<String>, Item)>,
    /// How the session that read the statement compares a column name with a name of the table.
    pub compare: IdentifierCompare,
    /// What the last execution worked out from the names, kept while they resolve the same.
    pub found: Resolved,
}

/// The equalities of a `WHERE` that is `column = parameter` joined by `AND` and nothing else, as
/// the column written and the parameter's item.
fn equalities(ast: &Ast, filter: ast::ExprRef) -> Option<Vec<(Vec<String>, Item)>> {
    let words = |slice| ast.name(slice).map(str::to_owned).collect::<Vec<_>>();
    let mut equal = Vec::new();
    let mut pending = vec![filter];
    while let Some(expr) = pending.pop() {
        let &ast::BinaryExpr { op, left, right } = ast.expr_as::<ast::BinaryExpr>(expr)?;
        match op {
            ast::BinaryOp::And => pending.extend([right, left]),
            ast::BinaryOp::Eq => {
                let (column, other) =
                    if let Some(&ast::ColumnExpr { name }) = ast.expr_as::<ast::ColumnExpr>(left) {
                        (name, right)
                    } else if let Some(&ast::ColumnExpr { name }) =
                        ast.expr_as::<ast::ColumnExpr>(right)
                    {
                        (name, left)
                    } else {
                        return None;
                    };
                // A key is never equal to a `NULL`, which the plan answers with no rows.
                match item(ast, other)? {
                    Item::Null => return None,
                    found => equal.push((words(column), found)),
                }
            }
            _ => return None,
        }
    }
    Some(equal)
}

/// An `UPDATE` of one table whose `WHERE` is a [`Lookup`]'s, and whose `SET` gives each column
/// a parameter, a `NULL` or the column itself plus or minus a parameter, with no `FROM` and no
/// `RETURNING`.
///
/// That is the write by key of `13-the-point-path.md` section 13.4, and the plan for it reads every
/// row of the table to change one. An execution that finds a plain table and the row by its key
/// writes the row where it is. Anything the shape cannot settle by itself, a column in a key, a
/// constraint to check or a value that is not already its column's type, goes the long way.
///
/// A `DELETE` with the same `WHERE` is one too, with nothing to set, and takes the row out where it
/// is, see `Table::remove_rows`, unless a foreign key points into the table.
#[derive(Debug, Clone)]
pub struct PointWrite {
    /// The table and the key, as a [`Lookup`] of every column.
    pub lookup: Lookup,
    /// Each column the `SET` names, as written, with what it is set to.
    pub sets: Vec<(String, Set)>,
    /// Whether this is a `DELETE`, which sets nothing.
    pub delete: bool,
}

/// What one column of a [`PointWrite`] is set to.
#[derive(Debug, Clone)]
pub enum Set {
    /// An item as it is.
    To(Item),
    /// The column as it was plus the item, or minus it when this says so.
    Add(Item, bool),
}

/// An `INSERT` of one row of a [`Direct`]'s shape that says what becomes of a row whose key the
/// table holds: `ON CONFLICT [(key)] DO NOTHING`, `ON CONFLICT [(key)] DO UPDATE SET` with no
/// `WHERE`, `INSERT OR IGNORE` or `INSERT OR REPLACE`.
///
/// That is the upsert of `13-the-point-path.md` section 13.4, and the plan for it reads every row
/// of the table to find the one the key names and writes the whole table back. An execution that
/// finds a plain table with the one key looks the key up: a row that is not there goes in as a
/// [`Direct`] row does, and one that is takes its new values where it is, as a [`PointWrite`] row
/// does. Anything else goes the long way.
#[derive(Debug, Clone)]
pub struct Upsert {
    /// The row, as an insert of its own.
    pub insert: Direct,
    /// The columns of the key the statement named, empty when it named none.
    pub key: Vec<String>,
    /// What becomes of a row whose key the table holds.
    pub action: Action,
}

/// What an [`Upsert`] does with a row whose key the table holds.
#[derive(Debug, Clone)]
pub enum Action {
    /// Nothing: the row is dropped.
    Nothing,
    /// The held row takes the new row's values in the columns the statement wrote.
    Replace,
    /// The held row takes these values, each column as written with what it is set to.
    Update(Vec<(String, Change)>),
}

/// What one column of an [`Action::Update`] is set to.
#[derive(Debug, Clone)]
pub enum Change {
    /// A value as it is.
    To(Source),
    /// The column as it was plus the value, or minus it when this says so.
    Add(Source, bool),
}

/// Where a value of an [`Action::Update`] comes from.
#[derive(Debug, Clone)]
pub enum Source {
    /// A parameter or a `NULL`.
    Given(Item),
    /// `excluded.column`, the new row's value, by the column as written.
    Excluded(String),
}

/// One entry of a [`Lookup`] select list.
#[derive(Debug, Clone)]
pub enum Pick {
    /// `*`, or `t.*` with the qualifier.
    All(Vec<String>),
    /// A column as written, with the alias it was given.
    Column(Vec<String>, Option<String>),
}

/// What a [`Lookup`] resolves to: the table, the key's columns in the order of the `WHERE`, the
/// columns to read, and the names and types of the result.
#[derive(Debug)]
pub struct Target {
    /// The resolved table name.
    pub name: QualifiedName,
    /// The key columns in the order of the `WHERE` predicate.
    pub key: Vec<usize>,
    /// The table columns projected into the output.
    pub columns: Vec<usize>,
    /// The output column names.
    pub names: Arc<[String]>,
    /// The output column logical types.
    pub types: Arc<[LogicalType]>,
    /// The table column of each column of the result, as the binder gives it to a client.
    pub origins: Arc<[Option<Origin>]>,
    /// Whether a column may hold a `TIMESTAMPTZ`, which is the one kind of value a result needs
    /// the session to write.
    pub zoned: bool,
    /// The columns a [`PointWrite`] sets, in the order of its `SET`, and nothing for a lookup.
    pub sets: Vec<usize>,
}

/// The [`Target`] a [`Lookup`] resolved to, with the [`naming`] stamp for its namespace.
///
/// [`naming`]: brew_catalog::NameResolver::naming
#[derive(Debug, Default)]
pub struct Resolved(Mutex<Option<(NameStamp, Arc<Target>)>>);

impl Resolved {
    /// The target resolved at `naming`, if that is what is held.
    pub fn get(&self, naming: NameStamp) -> Option<Arc<Target>> {
        match &*self.0.lock().unwrap_or_else(PoisonError::into_inner) {
            Some((at, target)) if *at == naming => Some(Arc::clone(target)),
            _ => None,
        }
    }

    /// Keeps `target` as what the names resolve to at `naming`.
    pub fn keep(&self, naming: NameStamp, target: Arc<Target>) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some((naming, target));
    }
}

impl Clone for Resolved {
    /// A copy starts over, like [`Found`].
    fn clone(&self) -> Self {
        Self::default()
    }
}

/// One item of a [`Direct`] row.
#[derive(Debug, Clone)]
pub enum Item {
    /// A parameter, by its identifier, and by its place among values given by position when the
    /// identifier is a number.
    Parameter(String, Option<usize>),
    /// A `NULL` written into the statement.
    Null,
    /// A value written into the statement: an integer, a string or a boolean. A statement given as
    /// text has these where a prepared one has parameters.
    Value(Value),
}

/// The item that `expr` is, when it is a parameter or a value written as it is.
///
/// A number is only an integer of up to 64 bits, with a minus sign or not, which is the value the
/// binder reads the same text as. A number with a point or an exponent is the plan's to type.
#[must_use]
pub fn item(ast: &Ast, expr: ast::ExprRef) -> Option<Item> {
    let integer = |text: &str, negative: bool| {
        if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
            return None;
        }
        let written = if negative { format!("-{text}") } else { text.to_owned() };
        match written.parse::<i32>() {
            Ok(value) => Some(Item::Value(Value::Integer(value))),
            Err(_) => written.parse::<i64>().ok().map(|value| Item::Value(Value::BigInt(value))),
        }
    };
    if let Some(&ast::ParameterExpr { name }) = ast.expr_as::<ast::ParameterExpr>(expr) {
        let name = ast.string(name);
        return Some(Item::Parameter(name.to_owned(), numbered(name)));
    }
    if let Some(&ast::LiteralExpr { kind, text }) = ast.expr_as::<ast::LiteralExpr>(expr) {
        return match kind {
            ast::LiteralKind::Null => Some(Item::Null),
            ast::LiteralKind::True => Some(Item::Value(Value::Boolean(true))),
            ast::LiteralKind::False => Some(Item::Value(Value::Boolean(false))),
            ast::LiteralKind::String => {
                Some(Item::Value(Value::Varchar(ast.string(text).to_owned())))
            }
            ast::LiteralKind::Number => integer(ast.string(text), false),
            ast::LiteralKind::Blob => None,
        };
    }
    if let Some(&ast::UnaryExpr { op: ast::UnaryOp::Negate, operand }) =
        ast.expr_as::<ast::UnaryExpr>(expr)
        && let Some(&ast::LiteralExpr { kind: ast::LiteralKind::Number, text }) =
            ast.expr_as::<ast::LiteralExpr>(operand)
    {
        return integer(ast.string(text), true);
    }
    None
}

/// The values an execution was given, as a [`Direct`] insert reads them.
#[derive(Debug, Clone, Copy)]
pub enum Given<'a> {
    /// Checked against the statement, by name.
    Named(&'a Parameters),
    /// By position, one for each of the parameters `1` to `n`.
    Positional(&'a [Value]),
}

impl Given<'_> {
    /// The value `item` stands for, or `None` for a parameter with no value.
    #[must_use]
    pub fn value(self, item: &Item) -> Option<Value> {
        match (item, self) {
            (Item::Null, _) => Some(Value::Null),
            (Item::Value(value), _) => Some(value.clone()),
            (Item::Parameter(name, _), Given::Named(parameters)) => parameters.get(name).cloned(),
            (Item::Parameter(_, at), Given::Positional(values)) => values.get((*at)?).cloned(),
        }
    }
}

/// The place of a parameter named by a number among values given by position, counting from zero.
///
/// Only a number written the way [`Parameters::positional`] writes one, so that `$01` is left to
/// the lookup by name, which does not take it for `1`.
#[must_use]
pub fn numbered(name: &str) -> Option<usize> {
    let number: usize = name.parse().ok()?;
    (number >= 1 && number.to_string() == name).then(|| number - 1)
}

/// Whether `names` are `1` to `n` in some order, each once.
#[must_use]
pub fn numbered_one_to_n(names: &[String]) -> bool {
    let mut seen = vec![false; names.len()];
    names.iter().all(|name| match numbered(name) {
        Some(at) if at < seen.len() && !seen[at] => {
            seen[at] = true;
            true
        }
        _ => false,
    })
}

impl Direct {
    /// The shape of `stmt`, if it is a direct insert statement.
    #[must_use]
    pub fn of(stmt: &dyn SqlStatement, compare: IdentifierCompare) -> Option<Self> {
        let insert_stmt = stmt.downcast_ref::<InsertStatement>()?;
        let ast = &insert_stmt.ast;
        let insert = ast.insert(insert_stmt.insert);
        if insert.explain.is_some() {
            return None;
        }
        if insert.conflict.is_some() {
            return None;
        }
        Self::reading(ast, insert, compare)
    }

    /// The rows of `insert` with what it says about a key it finds held left aside.
    fn reading(ast: &Ast, insert: ast::Insert, compare: IdentifierCompare) -> Option<Self> {
        if insert.copy_format.is_some()
            || insert.source == brew_parser::NONE
            || insert.overriding != ast::Overriding::None
        {
            return None;
        }
        let returning = match insert.returning {
            Some(at) => Some(Self::returning(ast, at, compare)?),
            None => None,
        };
        let query = ast.query(insert.source);
        let ast::QueryBody::Values(rows) = query.body else { return None };
        if query != ast::Query::bare(query.body) {
            return None;
        }
        let row = |row| {
            ast.expr_list(row).iter().map(|&expr| item(ast, expr)).collect::<Option<Vec<_>>>()
        };
        let rows = ast.rows(rows).iter().map(|&at| row(at)).collect::<Option<Vec<_>>>()?;
        // Rows of different widths are the plan's to refuse.
        let width = rows.first()?.len();
        if rows.iter().any(|row| row.len() != width) {
            return None;
        }
        Some(Self {
            name: ast.name(insert.name).map(str::to_owned).collect(),
            columns: ast.name(insert.columns).map(str::to_owned).collect(),
            rows,
            returning,
            compare,
            found: Found::default(),
        })
    }

    /// The `RETURNING` list held at `at`, if it is columns and stars of the table.
    fn returning(ast: &Ast, at: ast::QueryRef, compare: IdentifierCompare) -> Option<Lookup> {
        let query = ast.query(at);
        let ast::QueryBody::Select(select) = query.body else { return None };
        if query != ast::Query::bare(query.body) {
            return None;
        }
        let select = ast.select(select);
        if select.filter != brew_parser::NONE {
            return None;
        }
        // A table written as `excluded` is the binder's to refuse in a `RETURNING`, as on the pin.
        let excluded =
            ast.source_list(select.from).iter().any(|&source| match ast.source(source) {
                ast::Source::Table { name, alias, .. } => {
                    let label = if alias == brew_parser::NONE {
                        ast.name(name).last().unwrap_or_default()
                    } else {
                        ast.string(alias)
                    };
                    label.eq_ignore_ascii_case("excluded")
                }
                _ => false,
            });
        if excluded {
            return None;
        }
        Lookup::listing(ast, select, compare)
    }
}

impl Upsert {
    /// The shape of `stmt`, if it is a direct upsert statement.
    #[must_use]
    pub fn of(stmt: &dyn SqlStatement, compare: IdentifierCompare) -> Option<Self> {
        let insert_stmt = stmt.downcast_ref::<InsertStatement>()?;
        let ast = &insert_stmt.ast;
        let insert = ast.insert(insert_stmt.insert);
        if insert.explain.is_some() {
            return None;
        }
        let conflict = insert.conflict?;
        if insert.returning.is_some() {
            return None;
        }
        let direct = Direct::reading(ast, insert, compare)?;
        if direct.rows.len() != 1 {
            return None;
        }
        let key = ast.name(conflict.target).map(str::to_owned).collect();
        let action = match conflict.action {
            ast::ConflictAction::Nothing => Action::Nothing,
            ast::ConflictAction::Replace => Action::Replace,
            ast::ConflictAction::Update { columns, query } => {
                Action::Update(Self::changes(ast, columns, query, compare)?)
            }
        };
        Some(Self { insert: direct, key, action })
    }

    /// The `SET` of a `DO UPDATE`, held as `SELECT values..., condition FROM table [AS alias]
    /// POSITIONAL JOIN table AS excluded`, when there is no `WHERE` and each value is a parameter,
    /// a `NULL`, `excluded.column`, or the column itself plus or minus one of those.
    fn changes(
        ast: &Ast,
        columns: ast::Slice,
        query: ast::QueryRef,
        compare: IdentifierCompare,
    ) -> Option<Vec<(String, Change)>> {
        let query = ast.query(query);
        let ast::QueryBody::Select(select) = query.body else { return None };
        let select = ast.select(select);
        let [source] = ast.source_list(select.from) else { return None };
        let ast::Source::Join { left, .. } = ast.source(*source) else { return None };
        let ast::Source::Table { name, alias, .. } = ast.source(left) else { return None };
        // What the held row's columns are qualified by.
        let label = if alias == brew_parser::NONE {
            ast.name(name).last()?.to_owned()
        } else {
            ast.string(alias).to_owned()
        };
        if label.eq_ignore_ascii_case("excluded") {
            return None;
        }
        let [values @ .., condition] = ast.target_list(select.targets) else { return None };
        if !matches!(
            ast.expr_as::<ast::LiteralExpr>(condition.expr),
            Some(&ast::LiteralExpr { kind: ast::LiteralKind::True, .. })
        ) {
            return None;
        }
        let columns: Vec<String> = ast.name(columns).map(str::to_owned).collect();
        if columns.is_empty() || columns.len() != values.len() {
            return None;
        }
        let source = |expr| {
            if let Some(&ast::ColumnExpr { name }) = ast.expr_as::<ast::ColumnExpr>(expr) {
                match ast.name(name).collect::<Vec<_>>().as_slice() {
                    [table, column] if table.eq_ignore_ascii_case("excluded") => {
                        Some(Source::Excluded((*column).to_owned()))
                    }
                    _ => None,
                }
            } else {
                item(ast, expr).map(Source::Given)
            }
        };
        let mut changes = Vec::with_capacity(columns.len());
        for (column, value) in columns.into_iter().zip(values) {
            if changes.iter().any(|(held, _): &(String, Change)| compare.same(held, &column)) {
                return None;
            }
            // The held row's column itself, bare or by the table's label.
            let itself = |expr| {
                if let Some(&ast::ColumnExpr { name }) = ast.expr_as::<ast::ColumnExpr>(expr) {
                    match ast.name(name).collect::<Vec<_>>().as_slice() {
                        [bare] => compare.same(bare, &column),
                        [table, bare] => compare.same(table, &label) && compare.same(bare, &column),
                        _ => false,
                    }
                } else {
                    false
                }
            };
            let change = match ast.expr_as::<ast::BinaryExpr>(value.expr) {
                Some(&ast::BinaryExpr { op: ast::BinaryOp::Add, left, right }) if itself(left) => {
                    Change::Add(source(right)?, false)
                }
                Some(&ast::BinaryExpr { op: ast::BinaryOp::Add, left, right }) if itself(right) => {
                    Change::Add(source(left)?, false)
                }
                Some(&ast::BinaryExpr { op: ast::BinaryOp::Subtract, left, right })
                    if itself(left) =>
                {
                    Change::Add(source(right)?, true)
                }
                _ => Change::To(source(value.expr)?),
            };
            changes.push((column, change));
        }
        Some(changes)
    }
}

impl Lookup {
    /// The shape of `stmt`, if it is a point lookup query.
    #[must_use]
    pub fn of(stmt: &dyn SqlStatement, compare: IdentifierCompare) -> Option<Self> {
        let select_stmt = stmt.downcast_ref::<SelectStatement>()?;
        let ast = &select_stmt.ast;
        let query = ast.query(select_stmt.query);
        let ast::QueryBody::Select(select) = query.body else { return None };
        if query != ast::Query::bare(query.body) {
            return None;
        }
        let select = ast.select(select);
        let mut lookup = Self::reading(ast, select, compare)?;
        lookup.equal = equalities(ast, select.filter)?;
        Some(lookup)
    }

    /// The table and the select list of `select`, with no columns set equal yet, if it reads one
    /// table by name with a `WHERE` and nothing else.
    fn reading(ast: &Ast, select: ast::Select, compare: IdentifierCompare) -> Option<Self> {
        if select.filter == brew_parser::NONE {
            return None;
        }
        Self::listing(ast, select, compare)
    }

    /// The table and the select list of `select`, if it reads one table by name and the list is
    /// columns and stars. A `WHERE` is the caller's to read.
    fn listing(ast: &Ast, select: ast::Select, compare: IdentifierCompare) -> Option<Self> {
        if select.distinct != ast::Distinct::No
            || select.group_by.len != 0
            || select.group_by_all
            || select.having != brew_parser::NONE
            || select.qualify != brew_parser::NONE
        {
            return None;
        }
        let [source] = ast.source_list(select.from) else { return None };
        let ast::Source::Table { name, alias, columns } = ast.source(*source) else { return None };
        if columns.len != 0 {
            return None;
        }
        let words = |slice| ast.name(slice).map(str::to_owned).collect::<Vec<_>>();
        let alias = (alias != brew_parser::NONE).then(|| ast.string(alias).to_owned());
        let mut picks = Vec::new();
        for target in ast.target_list(select.targets) {
            let named = (target.alias != brew_parser::NONE).then(|| ast.string(target.alias));
            let pick = if let Some(&ast::StarExpr { qualifier, replacements }) =
                ast.expr_as::<ast::StarExpr>(target.expr)
                && replacements.len == 0
                && named.is_none()
                && ast.star_lists(target.expr) == ast::StarLists::default()
            {
                Pick::All(words(qualifier))
            } else if let Some(&ast::ColumnExpr { name }) =
                ast.expr_as::<ast::ColumnExpr>(target.expr)
            {
                Pick::Column(words(name), named.map(str::to_owned))
            } else {
                return None;
            };
            picks.push(pick);
        }
        Some(Self {
            name: words(name),
            alias,
            picks,
            equal: Vec::new(),
            compare,
            found: Resolved::default(),
        })
    }
}

/// A `SELECT ... FROM t WHERE key >= ? ORDER BY key LIMIT n`, or with `>`, `<=` or `<`, either
/// order and the limit a parameter, where the select list is a [`Lookup`]'s.
///
/// That is the short range read of YCSB workload E, and the plan for it reads every row of the
/// table and sorts the ones that pass to keep a few. An execution that finds the key's column to be
/// an integer key of the table reads the rows in key order from where the key is held.
#[derive(Debug, Clone)]
pub struct RangeRead {
    /// The table and the select list, with the key's column set equal to the bound.
    pub lookup: Lookup,
    /// The side of the bound the rows' keys are on.
    pub reach: brew_storage::Reach,
    /// The order the `ORDER BY` wrote, and `None` when it wrote none and the session's applies.
    pub descending: Option<bool>,
    /// How many rows at most.
    pub limit: Limit,
}

/// One of the shapes a prepared statement can take the short way with, for direct plan explanation.
#[derive(Debug, Clone, Copy)]
pub enum Shape<'a> {
    /// A direct trickle `INSERT ... VALUES`.
    Insert(&'a Direct),
    /// A point lookup by full key equality.
    Lookup(&'a Lookup),
    /// A keyed single-row `UPDATE` or `DELETE`.
    Write(&'a PointWrite),
    /// A bounded single-key range scan.
    Range(&'a RangeRead),
    /// A composite key/index prefix scan.
    Front(&'a FrontRead),
    /// A single-row keyed `INSERT ... ON CONFLICT` / `INSERT OR ...` upsert.
    Upsert(&'a Upsert),
}

/// The `LIMIT` of a [`RangeRead`].
#[derive(Debug, Clone)]
pub enum Limit {
    /// A number written into the statement.
    Rows(usize),
    /// A parameter.
    Given(Item),
}

/// The most rows a [`RangeRead`] reads one at a time. Past this the plan's scan is the better way.
pub const RANGE_ROWS: usize = 1_000;

impl RangeRead {
    /// The shape of `stmt`, if it is a range-read query.
    #[must_use]
    pub fn of(stmt: &dyn SqlStatement, compare: IdentifierCompare) -> Option<Self> {
        let select_stmt = stmt.downcast_ref::<SelectStatement>()?;
        let ast = &select_stmt.ast;
        let query = ast.query(select_stmt.query);
        let ast::QueryBody::Select(select) = query.body else { return None };
        let [order] = ast.order_list(query.order_by) else { return None };
        if query.ctes.len != 0
            || query.order_by_all
            || query.limit == brew_parser::NONE
            || query.limit_percent
            || query.with_ties
            || query.offset != brew_parser::NONE
        {
            return None;
        }
        let select = ast.select(select);
        let mut lookup = Lookup::reading(ast, select, compare)?;
        let words = |slice| ast.name(slice).map(str::to_owned).collect::<Vec<_>>();
        let &ast::BinaryExpr { op, left, right } = ast.expr_as::<ast::BinaryExpr>(select.filter)?;
        let (column, bound, flipped) =
            if let Some(&ast::ColumnExpr { name }) = ast.expr_as::<ast::ColumnExpr>(left) {
                (words(name), item(ast, right)?, false)
            } else if let Some(&ast::ColumnExpr { name }) = ast.expr_as::<ast::ColumnExpr>(right) {
                (words(name), item(ast, left)?, true)
            } else {
                return None;
            };
        if matches!(bound, Item::Null) {
            return None;
        }
        let reach = reach_of(op, flipped)?;
        // The order is by the same column written the same way, and by nothing the select list
        // names, since an `ORDER BY` takes an output name before a column of the table.
        let &ast::ColumnExpr { name } = ast.expr_as::<ast::ColumnExpr>(order.expr)?;
        let ordered = words(name);
        let last = ordered.last()?;
        let renamed = lookup.picks.iter().any(|pick| match pick {
            Pick::Column(_, Some(alias)) => compare.same(alias, last),
            _ => false,
        });
        let same = ordered.len() == column.len()
            && ordered.iter().zip(&column).all(|(a, b)| compare.same(a, b));
        if renamed || !same {
            return None;
        }
        let descending = match order.order {
            ast::Order::Unstated => None,
            ast::Order::Ascending => Some(false),
            ast::Order::Descending => Some(true),
            // The operator decides the direction, and only the binder knows the operator.
            ast::Order::Using { .. } => return None,
        };
        let limit = limit_of(ast, query)?;
        lookup.equal = vec![(column, bound)];
        Some(Self { lookup, reach, descending, limit })
    }
}

/// A `SELECT ... FROM t WHERE a = ? AND b = ?` over the first columns of a key or an index,
/// with at most one bound on the column after them, `ORDER BY` that column or nothing, and a
/// `LIMIT` or none, where the select list is a [`Lookup`]'s.
///
/// That is TPC-C's customer by last name and latest order of a customer, which read a few rows
/// through an index the table has for them, and the plan reads every row of the table to find
/// them. An execution that finds a key or a plain index whose first columns are the ones set
/// equal, and whose next is the one bounded or ordered by, reads the rows where it holds them, see
/// `Table::prefix`.
#[derive(Debug, Clone)]
pub struct FrontRead {
    /// The table and the select list, with the columns set equal to their values, then the column
    /// bounded or ordered by set to the bound, or to [`Item::Null`] when there is none.
    pub lookup: Lookup,
    /// How many of the lookup's columns are set equal.
    pub equal: usize,
    /// The side of the bound the rows are on, when there is one.
    pub reach: Option<brew_storage::Reach>,
    /// The order the `ORDER BY` wrote, when there is one, and `None` in it when it wrote none and
    /// the session's applies.
    pub order: Option<Option<bool>>,
    /// How many rows at most, when it says.
    pub limit: Option<Limit>,
}

/// The side of a bound `column op parameter` puts a column on, with `flipped` when the parameter
/// is written first.
fn reach_of(op: ast::BinaryOp, flipped: bool) -> Option<brew_storage::Reach> {
    use brew_storage::Reach;
    Some(match (op, flipped) {
        (ast::BinaryOp::GtEq, false) | (ast::BinaryOp::LtEq, true) => Reach::AtLeast,
        (ast::BinaryOp::Gt, false) | (ast::BinaryOp::Lt, true) => Reach::Above,
        (ast::BinaryOp::LtEq, false) | (ast::BinaryOp::GtEq, true) => Reach::AtMost,
        (ast::BinaryOp::Lt, false) | (ast::BinaryOp::Gt, true) => Reach::Below,
        _ => return None,
    })
}

/// The `LIMIT` of `query` when it is a number no more than [`RANGE_ROWS`] or a parameter.
fn limit_of(ast: &Ast, query: ast::Query) -> Option<Limit> {
    if let Some(&ast::LiteralExpr { kind: ast::LiteralKind::Number, text }) =
        ast.expr_as::<ast::LiteralExpr>(query.limit)
    {
        return Some(Limit::Rows(
            ast.string(text).parse().ok().filter(|&rows| rows <= RANGE_ROWS)?,
        ));
    }
    if let Some(&ast::ParameterExpr { name }) = ast.expr_as::<ast::ParameterExpr>(query.limit) {
        let name = ast.string(name);
        return Some(Limit::Given(Item::Parameter(name.to_owned(), numbered(name))));
    }
    None
}

impl FrontRead {
    /// The shape of `stmt`, if it is a front-read query.
    #[must_use]
    pub fn of(stmt: &dyn SqlStatement, compare: IdentifierCompare) -> Option<Self> {
        let select_stmt = stmt.downcast_ref::<SelectStatement>()?;
        let ast = &select_stmt.ast;
        let query = ast.query(select_stmt.query);
        let ast::QueryBody::Select(select) = query.body else { return None };
        if query.ctes.len != 0
            || query.order_by_all
            || query.limit_percent
            || query.with_ties
            || query.offset != brew_parser::NONE
        {
            return None;
        }
        let limit =
            if query.limit == brew_parser::NONE { None } else { Some(limit_of(ast, query)?) };
        let select = ast.select(select);
        let mut lookup = Lookup::reading(ast, select, compare)?;
        let words = |slice| ast.name(slice).map(str::to_owned).collect::<Vec<_>>();
        let parameter = |name| {
            let name = ast.string(name);
            Item::Parameter(name.to_owned(), numbered(name))
        };
        let mut equal = Vec::new();
        let mut bound = None;
        let mut pending = vec![select.filter];
        while let Some(expr) = pending.pop() {
            let &ast::BinaryExpr { op, left, right } = ast.expr_as::<ast::BinaryExpr>(expr)?;
            if op == ast::BinaryOp::And {
                pending.extend([right, left]);
                continue;
            }
            let (column, item, flipped) = if let Some(&ast::ColumnExpr { name }) =
                ast.expr_as::<ast::ColumnExpr>(left)
                && let Some(&ast::ParameterExpr { name: item }) =
                    ast.expr_as::<ast::ParameterExpr>(right)
            {
                (words(name), parameter(item), false)
            } else if let Some(&ast::ParameterExpr { name: item }) =
                ast.expr_as::<ast::ParameterExpr>(left)
                && let Some(&ast::ColumnExpr { name }) = ast.expr_as::<ast::ColumnExpr>(right)
            {
                (words(name), parameter(item), true)
            } else {
                return None;
            };
            if op == ast::BinaryOp::Eq {
                equal.push((column, item));
            } else if bound.is_none() {
                bound = Some((column, item, reach_of(op, flipped)?));
            } else {
                return None;
            }
        }
        if equal.is_empty() {
            return None;
        }
        let order = match ast.order_list(query.order_by) {
            [] => None,
            [order] => {
                // By a column written as it is, and by nothing the select list names, since an
                // `ORDER BY` takes an output name before a column of the table.
                let &ast::ColumnExpr { name } = ast.expr_as::<ast::ColumnExpr>(order.expr)?;
                let ordered = words(name);
                let last = ordered.last()?;
                let renamed = lookup.picks.iter().any(|pick| match pick {
                    Pick::Column(_, Some(alias)) => compare.same(alias, last),
                    _ => false,
                });
                if renamed {
                    return None;
                }
                let descending = match order.order {
                    ast::Order::Unstated => None,
                    ast::Order::Ascending => Some(false),
                    ast::Order::Descending => Some(true),
                    ast::Order::Using { .. } => return None,
                };
                Some((ordered, descending))
            }
            _ => return None,
        };
        let same = |a: &[String], b: &[String]| {
            a.len() == b.len() && a.iter().zip(b).all(|(a, b)| compare.same(a, b))
        };
        let count = equal.len();
        lookup.equal = equal;
        let reach = bound.as_ref().map(|(_, _, reach)| *reach);
        match (bound, &order) {
            (Some((bounded, _, _)), Some((ordered, _))) if !same(&bounded, ordered) => return None,
            (Some((column, item, _)), _) => lookup.equal.push((column, item)),
            (None, Some((ordered, _))) => lookup.equal.push((ordered.clone(), Item::Null)),
            (None, None) => {}
        }
        let order = order.map(|(_, descending)| descending);
        Some(Self { lookup, equal: count, reach, order, limit })
    }
}

impl PointWrite {
    /// The shape of `stmt`, if it is a point update or delete.
    ///
    /// The statement is held as `SELECT *, hit, values... FROM table`, see the parser's
    /// `changed_rows`, so that is the query looked for here.
    #[must_use]
    pub fn of(stmt: &dyn SqlStatement, compare: IdentifierCompare) -> Option<Self> {
        let (ast, at, delete) = if let Some(upd) = stmt.downcast_ref::<UpdateStatement>() {
            (&upd.ast, upd.update, false)
        } else {
            let del = stmt.downcast_ref::<DeleteStatement>()?;
            (&del.ast, del.delete, true)
        };
        let update = ast.insert(at);
        if update.returning.is_some()
            || update.conflict.is_some()
            || update.copy_format.is_some()
            || update.source == brew_parser::NONE
        {
            return None;
        }
        let query = ast.query(update.source);
        let ast::QueryBody::Select(select) = query.body else { return None };
        if query != ast::Query::bare(query.body) {
            return None;
        }
        let select = ast.select(select);
        if select.distinct != ast::Distinct::No
            || select.group_by.len != 0
            || select.group_by_all
            || select.having != brew_parser::NONE
            || select.qualify != brew_parser::NONE
            || select.filter != brew_parser::NONE
        {
            return None;
        }
        let [source] = ast.source_list(select.from) else { return None };
        let ast::Source::Table { name, alias, columns } = ast.source(*source) else { return None };
        if columns.len != 0 {
            return None;
        }
        let [star, hit, values @ ..] = ast.target_list(select.targets) else { return None };
        let bare_star = matches!(
            ast.expr_as::<ast::StarExpr>(star.expr),
            Some(&ast::StarExpr { qualifier, replacements })
                if qualifier.len == 0 && replacements.len == 0
        ) && ast.star_lists(star.expr) == ast::StarLists::default();
        if !bare_star || star.alias != brew_parser::NONE || hit.alias != brew_parser::NONE {
            return None;
        }
        let equal = equalities(ast, hit.expr)?;
        let columns: Vec<String> = ast.name(update.columns).map(str::to_owned).collect();
        if columns.is_empty() != delete || columns.len() != values.len() {
            return None;
        }
        let parameter = |expr| item(ast, expr).filter(|item| !matches!(item, Item::Null));
        let mut sets = Vec::with_capacity(columns.len());
        for (column, value) in columns.into_iter().zip(values) {
            if sets.iter().any(|(held, _): &(String, Set)| compare.same(held, &column)) {
                return None;
            }
            // The column itself, unqualified, which is the only way the shape reads it.
            let itself = |expr| {
                if let Some(&ast::ColumnExpr { name }) = ast.expr_as::<ast::ColumnExpr>(expr) {
                    let mut words = ast.name(name);
                    words.next().is_some_and(|word| compare.same(word, &column))
                        && words.next().is_none()
                } else {
                    false
                }
            };
            let set = match ast.expr_as::<ast::BinaryExpr>(value.expr) {
                Some(&ast::BinaryExpr { op: ast::BinaryOp::Add, left, right }) if itself(left) => {
                    Set::Add(parameter(right)?, false)
                }
                Some(&ast::BinaryExpr { op: ast::BinaryOp::Add, left, right }) if itself(right) => {
                    Set::Add(parameter(left)?, false)
                }
                Some(&ast::BinaryExpr { op: ast::BinaryOp::Subtract, left, right })
                    if itself(left) =>
                {
                    Set::Add(parameter(right)?, true)
                }
                _ => Set::To(item(ast, value.expr)?),
            };
            sets.push((column, set));
        }
        let words = |slice| ast.name(slice).map(str::to_owned).collect::<Vec<_>>();
        let alias = (alias != brew_parser::NONE).then(|| ast.string(alias).to_owned());
        let lookup = Lookup {
            name: words(name),
            alias,
            picks: vec![Pick::All(Vec::new())],
            equal,
            compare,
            found: Resolved::default(),
        };
        Some(Self { lookup, sets, delete })
    }
}

/// The shapes of a statement that can run without full binding and planning.
#[derive(Debug, Clone, Default)]
pub struct Short {
    /// A direct trickle `INSERT ... VALUES`, if recognized.
    pub direct: Option<Direct>,
    /// A point `SELECT` by key equality, if recognized.
    pub lookup: Option<Lookup>,
    /// A keyed `UPDATE` or `DELETE`, if recognized.
    pub write: Option<PointWrite>,
    /// A bounded single-key range `SELECT`, if recognized.
    pub range: Option<RangeRead>,
    /// A composite key/index prefix `SELECT`, if recognized.
    pub front: Option<FrontRead>,
    /// A single-row keyed `INSERT ... ON CONFLICT` / `INSERT OR ...` upsert, if recognized.
    pub upsert: Option<Upsert>,
}

impl Short {
    /// The shapes `stmts` has, with the names compared as `compare` says, which is the rule of the
    /// session that read the statement.
    #[must_use]
    pub fn of(stmts: &[Box<dyn SqlStatement>], compare: IdentifierCompare) -> Self {
        let [stmt] = stmts else {
            return Self::default();
        };
        let stmt = stmt.as_ref();
        Self {
            direct: Direct::of(stmt, compare),
            lookup: Lookup::of(stmt, compare),
            write: PointWrite::of(stmt, compare),
            range: RangeRead::of(stmt, compare),
            front: FrontRead::of(stmt, compare),
            upsert: Upsert::of(stmt, compare),
        }
    }

    /// The shapes of `stmts` when it has its values written in. An insert of more than one row is a
    /// load, which the plan streams into the file of a database, so only an insert of one row
    /// takes the short way.
    #[must_use]
    pub fn written(stmts: &[Box<dyn SqlStatement>], compare: IdentifierCompare) -> Self {
        let mut short = Self::of(stmts, compare);
        short.direct = short.direct.filter(|direct| direct.rows.len() == 1);
        short
    }

    /// All recognized shapes in precedence order for explanation and dispatch.
    #[must_use]
    pub fn shapes(&self) -> [Option<Shape<'_>>; 6] {
        [
            self.direct.as_ref().map(Shape::Insert),
            self.lookup.as_ref().map(Shape::Lookup),
            self.write.as_ref().map(Shape::Write),
            self.range.as_ref().map(Shape::Range),
            self.front.as_ref().map(Shape::Front),
            self.upsert.as_ref().map(Shape::Upsert),
        ]
    }

    /// The first recognized direct shape, if any.
    #[must_use]
    pub fn shape(&self) -> Option<Shape<'_>> {
        self.shapes().into_iter().flatten().next()
    }

    /// Whether any read-side direct shape (`Lookup`, `RangeRead`, or `FrontRead`) was recognized.
    #[must_use]
    pub fn is_read(&self) -> bool {
        self.lookup.is_some() || self.range.is_some() || self.front.is_some()
    }

    /// Whether any write-side direct shape (`Direct`, `PointWrite`, or `Upsert`) was recognized.
    #[must_use]
    pub fn is_write(&self) -> bool {
        self.direct.is_some() || self.write.is_some() || self.upsert.is_some()
    }

    /// Whether no direct shape was recognized.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        !self.is_read() && !self.is_write()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use brew_catalog::{NameStamp, QualifiedName};
    use brew_common::{IdentifierCompare, LogicalType, Value};
    use brew_parser::statement::{SqlStatement, from_ast};
    use brew_storage::Reach;

    use super::{
        Action, Change, Direct, Found, Given, Item, Limit, Pick, Resolved, Set, Shape, Short,
        Source, Target, Targets, numbered, numbered_one_to_n,
    };
    use crate::bind::Parameters;

    fn parse(sql: &str) -> Vec<Box<dyn SqlStatement>> {
        from_ast(brew_parser_duckdb::parse_ast(sql).expect("parses"))
    }

    fn recognize(sql: &str) -> Short {
        Short::of(&parse(sql), IdentifierCompare::default())
    }

    #[test]
    fn recognizes_direct_insert_and_rejects_non_direct() {
        let short = recognize("INSERT INTO t (id, name, qty) VALUES (?, 'a', NULL), (2, ?, -3)");
        assert!(short.is_write());
        assert!(!short.is_read());
        assert!(matches!(short.shape(), Some(Shape::Insert(_))));
        let direct = short.direct.as_ref().expect("direct insert");
        assert_eq!(direct.name, vec!["t"]);
        assert_eq!(direct.columns, vec!["id", "name", "qty"]);
        assert_eq!(direct.rows.len(), 2);
        assert!(matches!(direct.rows[0][0], Item::Parameter(ref n, Some(0)) if n == "1"));
        assert!(matches!(direct.rows[0][1], Item::Value(Value::Varchar(ref s)) if s == "a"));
        assert!(matches!(direct.rows[0][2], Item::Null));
        assert!(matches!(direct.rows[1][2], Item::Value(Value::Integer(-3))));
        assert!(direct.returning.is_none());

        // `Short::written` rejects multi-row inserts so bulk loads stream through the plan.
        let written_multi = Short::written(
            &parse("INSERT INTO t VALUES (1, 'a'), (2, 'b')"),
            IdentifierCompare::default(),
        );
        assert!(written_multi.direct.is_none());
        let written_one =
            Short::written(&parse("INSERT INTO t VALUES (1, 'a')"), IdentifierCompare::default());
        assert!(written_one.direct.is_some());

        // `RETURNING` of columns is accepted.
        let ret = recognize("INSERT INTO t VALUES (?, ?) RETURNING id, name AS label");
        let direct = ret.direct.as_ref().expect("direct insert with returning");
        let returning = direct.returning.as_ref().expect("returning lookup");
        assert_eq!(returning.picks.len(), 2);
        assert!(
            matches!(&returning.picks[1], Pick::Column(c, Some(a)) if c == &["name"] && a == "label")
        );

        for sql in [
            "INSERT INTO t VALUES (?, ?, ?, ?) RETURNING id + 1",
            "INSERT INTO t VALUES (?, ?, ?, ?) ON CONFLICT DO NOTHING RETURNING id",
            "INSERT INTO t SELECT ?, ?, ?, ?",
            "INSERT INTO t VALUES (?, ?, ?, 1 + ?)",
            "INSERT INTO t VALUES (1, 2), (3)",
        ] {
            assert!(recognize(sql).direct.is_none(), "{sql}");
        }
        let stmts = parse("SELECT ?");
        assert!(Direct::of(stmts[0].as_ref(), IdentifierCompare::default()).is_none());
    }

    #[test]
    fn recognizes_point_lookup_and_rejects_non_lookup() {
        let short = recognize("SELECT u.name AS n, u.* FROM t AS u WHERE u.id = ? AND u.k = 42");
        assert!(short.is_read());
        assert!(!short.is_write());
        assert!(matches!(short.shape(), Some(Shape::Lookup(_))));
        let lookup = short.lookup.as_ref().expect("lookup");
        assert_eq!(lookup.name, vec!["t"]);
        assert_eq!(lookup.alias.as_deref(), Some("u"));
        assert_eq!(lookup.picks.len(), 2);
        assert_eq!(lookup.equal.len(), 2);

        for sql in [
            "SELECT name FROM t WHERE id = ? LIMIT 1",
            "SELECT name FROM t WHERE id = ? OR id = ?",
            "SELECT name FROM t WHERE id = 1 + ?",
            "SELECT DISTINCT name FROM t WHERE id = ?",
            "SELECT upper(name) FROM t WHERE id = ?",
            "SELECT t.name FROM t, t AS u WHERE t.id = ?",
            "SELECT name FROM t",
            "SELECT name FROM t WHERE id = NULL",
        ] {
            assert!(recognize(sql).lookup.is_none(), "{sql}");
        }
    }

    #[test]
    fn recognizes_range_read_and_rejects_non_range() {
        let short = recognize("SELECT name FROM t WHERE id >= ? ORDER BY id LIMIT ?");
        assert!(short.is_read());
        assert!(matches!(short.shape(), Some(Shape::Range(_))));
        let range = short.range.as_ref().expect("range read");
        assert_eq!(range.reach, Reach::AtLeast);
        assert_eq!(range.descending, None);
        assert!(matches!(range.limit, Limit::Given(Item::Parameter(_, Some(1)))));

        let flipped = recognize("SELECT * FROM t WHERE ? < id ORDER BY id DESC LIMIT 10");
        let range = flipped.range.as_ref().expect("flipped range read");
        assert_eq!(range.reach, Reach::Above);
        assert_eq!(range.descending, Some(true));
        assert!(matches!(range.limit, Limit::Rows(10)));

        for sql in [
            "SELECT name FROM t WHERE id >= ? ORDER BY name LIMIT 1",
            "SELECT name FROM t WHERE id >= ? ORDER BY id",
            "SELECT name FROM t WHERE id >= ? ORDER BY id LIMIT 1 OFFSET 1",
            "SELECT name FROM t WHERE id >= ? ORDER BY id, name LIMIT 1",
            "SELECT name FROM t WHERE id >= ? AND id < ? ORDER BY id LIMIT 1",
            "SELECT name AS id FROM t WHERE id >= ? ORDER BY id LIMIT 1",
            "SELECT name FROM t WHERE id >= ? ORDER BY 1 LIMIT 1",
            "SELECT name FROM t WHERE id <> ? ORDER BY id LIMIT 1",
            "SELECT name FROM t WHERE id >= ? ORDER BY id LIMIT 5000",
        ] {
            assert!(recognize(sql).range.is_none(), "{sql}");
        }
    }

    #[test]
    fn recognizes_front_read_and_rejects_non_front() {
        let short =
            recognize("SELECT * FROM t WHERE a = ? AND b = ? AND c >= ? ORDER BY c DESC LIMIT ?");
        assert!(short.is_read());
        assert!(matches!(short.shape(), Some(Shape::Front(_))));
        let front = short.front.as_ref().expect("front read");
        assert_eq!(front.equal, 2);
        assert_eq!(front.reach, Some(Reach::AtLeast));
        assert_eq!(front.order, Some(Some(true)));
        assert!(matches!(front.limit, Some(Limit::Given(_))));
        assert_eq!(front.lookup.equal.len(), 3);

        // Equality-only matches both Lookup and FrontRead.
        let both = recognize("SELECT v FROM t WHERE a = ?");
        assert!(both.lookup.is_some());
        assert!(both.front.is_some());
        assert_eq!(both.shapes().into_iter().flatten().count(), 2);

        for sql in [
            "SELECT v FROM t WHERE a >= ? ORDER BY a LIMIT 1",
            "SELECT v FROM t WHERE a = ? AND c >= ? AND c < ?",
            "SELECT v FROM t WHERE a = ? AND b >= ? ORDER BY c",
            "SELECT v FROM t WHERE a = ? ORDER BY b, c",
            "SELECT v AS b FROM t WHERE a = ? ORDER BY b",
            "SELECT v FROM t WHERE a = ? ORDER BY 1",
            "SELECT v FROM t WHERE a = ? LIMIT 1 OFFSET 1",
            "SELECT v FROM t WHERE a = ? LIMIT 5000",
            "SELECT v FROM t WHERE a = ? OR b = ?",
            "SELECT v FROM t WHERE a <> ?",
        ] {
            assert!(recognize(sql).front.is_none(), "{sql}");
        }
    }

    #[test]
    fn recognizes_point_update_and_delete() {
        let short = recognize("UPDATE t SET name = ?, n = n + ?, m = m - ?, x = NULL WHERE id = ?");
        assert!(short.is_write());
        assert!(matches!(short.shape(), Some(Shape::Write(_))));
        let write = short.write.as_ref().expect("point update");
        assert!(!write.delete);
        assert_eq!(write.sets.len(), 4);
        assert!(matches!(write.sets[0].1, Set::To(Item::Parameter(_, Some(0)))));
        assert!(matches!(write.sets[1].1, Set::Add(Item::Parameter(_, Some(1)), false)));
        assert!(matches!(write.sets[2].1, Set::Add(Item::Parameter(_, Some(2)), true)));
        assert!(matches!(write.sets[3].1, Set::To(Item::Null)));

        let del = recognize("DELETE FROM t WHERE id = ?");
        assert!(del.is_write());
        let write = del.write.as_ref().expect("point delete");
        assert!(write.delete);
        assert!(write.sets.is_empty());
        assert_eq!(write.lookup.equal.len(), 1);

        for sql in [
            "UPDATE t SET name = ? WHERE id = ? RETURNING id",
            "UPDATE t SET name = ? WHERE id = ? OR id = ?",
            "UPDATE t SET name = upper(?) WHERE id = ?",
            "UPDATE t SET n = n * ? WHERE id = ?",
            "UPDATE t SET n = id + ? WHERE id = ?",
            "UPDATE t SET name = ? FROM t AS u WHERE t.id = ?",
            "UPDATE t SET name = ?",
            "DELETE FROM t",
            "DELETE FROM t WHERE id = ? RETURNING id",
        ] {
            assert!(recognize(sql).write.is_none(), "{sql}");
        }
    }

    #[test]
    fn recognizes_point_upsert_variants() {
        let nothing = recognize("INSERT INTO t VALUES (?, ?) ON CONFLICT (id) DO NOTHING");
        assert!(nothing.is_write());
        assert!(matches!(nothing.shape(), Some(Shape::Upsert(_))));
        let upsert = nothing.upsert.as_ref().expect("upsert do nothing");
        assert_eq!(upsert.key, vec!["id"]);
        assert!(matches!(upsert.action, Action::Nothing));

        let replace = recognize("INSERT OR REPLACE INTO t VALUES (?, ?)");
        let upsert = replace.upsert.as_ref().expect("insert or replace");
        assert!(upsert.key.is_empty());
        assert!(matches!(upsert.action, Action::Replace));

        let ignore = recognize("INSERT OR IGNORE INTO t VALUES (?, ?)");
        assert!(matches!(ignore.upsert.as_ref().map(|u| &u.action), Some(Action::Nothing)));

        let update = recognize(
            "INSERT INTO t (id, name, n) VALUES (?, ?, ?) \
             ON CONFLICT (id) DO UPDATE SET name = excluded.name, n = n + excluded.n",
        );
        let upsert = update.upsert.as_ref().expect("upsert do update");
        let Action::Update(changes) = &upsert.action else { panic!("expected update action") };
        assert_eq!(changes.len(), 2);
        assert!(
            matches!(&changes[0], (col, Change::To(Source::Excluded(src))) if col == "name" && src == "name")
        );
        assert!(
            matches!(&changes[1], (col, Change::Add(Source::Excluded(src), false)) if col == "n" && src == "n")
        );

        for sql in [
            "INSERT INTO t VALUES (1, 'a'), (2, 'b') ON CONFLICT DO NOTHING",
            "INSERT INTO t VALUES (?, ?) ON CONFLICT (id) DO UPDATE SET name = excluded.name WHERE id > 0",
            "INSERT INTO t VALUES (?, ?) ON CONFLICT DO NOTHING RETURNING id",
        ] {
            assert!(recognize(sql).upsert.is_none(), "{sql}");
        }
    }

    #[test]
    fn helpers_and_caches_work() {
        assert_eq!(numbered("1"), Some(0));
        assert_eq!(numbered("12"), Some(11));
        assert_eq!(numbered("0"), None);
        assert_eq!(numbered("01"), None);
        assert_eq!(numbered("name"), None);

        assert!(numbered_one_to_n(&["2".into(), "1".into(), "3".into()]));
        assert!(!numbered_one_to_n(&["1".into(), "1".into()]));
        assert!(!numbered_one_to_n(&["1".into(), "3".into()]));
        assert!(!numbered_one_to_n(&["a".into()]));

        let values = vec![Value::Integer(10), Value::Varchar("hi".into())];
        let pos = Given::Positional(&values);
        assert_eq!(pos.value(&Item::Null), Some(Value::Null));
        assert_eq!(pos.value(&Item::Value(Value::Boolean(true))), Some(Value::Boolean(true)));
        assert_eq!(
            pos.value(&Item::Parameter("2".into(), Some(1))),
            Some(Value::Varchar("hi".into()))
        );
        assert_eq!(pos.value(&Item::Parameter("3".into(), Some(2))), None);

        let named = Parameters::positional(values.clone());
        let by_name = Given::Named(&named);
        assert_eq!(by_name.value(&Item::Parameter("1".into(), Some(0))), Some(Value::Integer(10)));

        // Multi-statement input produces an empty `Short`.
        let multi = Short::of(&parse("SELECT 1; SELECT 2"), IdentifierCompare::default());
        assert!(multi.is_empty());

        // `Found` and `Resolved` caches drop entries on generation/naming mismatch and reset on clone.
        let stamp = |metadata, path| NameStamp { metadata, path };
        let found = Found::default();
        let qname = QualifiedName::new("memory", "main", "t");
        found.keep(
            stamp(7, 1),
            qname.clone(),
            Targets { at: vec![0], fills: vec![], returning: None },
        );
        assert!(found.clone().take(stamp(7, 1)).is_none());
        assert!(found.take(stamp(8, 1)).is_none());
        found.keep(
            stamp(7, 1),
            qname.clone(),
            Targets { at: vec![0], fills: vec![], returning: None },
        );
        assert!(found.take(stamp(7, 1)).is_some());

        let resolved = Resolved::default();
        let target = Arc::new(Target {
            name: qname,
            key: vec![0],
            columns: vec![1],
            names: Arc::from([String::from("v")]),
            types: Arc::from([LogicalType::Integer]),
            origins: Arc::from([None]),
            zoned: false,
            sets: vec![],
        });
        resolved.keep(stamp(3, 1), Arc::clone(&target));
        assert!(resolved.clone().get(stamp(3, 1)).is_none());
        assert!(resolved.get(stamp(3, 2)).is_none());
        assert!(resolved.get(stamp(3, 1)).is_some());
    }
}
