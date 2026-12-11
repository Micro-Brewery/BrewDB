//! Open [`ParsedExpression`] contract, concrete parsed AST expression nodes, and zero-allocation
//! heterogeneous [`ParsedExprPool`] storage.
//!
//! Mirrors [`crate::statement::SqlStatement`] and `brew_logical_planner::LogicalOperator`: there
//! is no closed `enum Expr` or parallel `ParsedExpressionClass` enum. Each of the 26 built-in SQL
//! expression shapes is a compact `Copy` struct implementing [`ParsedExpression`] and stored in
//! its own contiguous `Vec<T>` inside [`ParsedExprPool`] (zero `HashMap` lookup, zero per-node
//! heap allocation), while dialect or extension expressions implement [`ParsedExpression`] and
//! store in lazily allocated contiguous typed extension pools.

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::fmt::{self, Debug, Write as _};

use crate::ast::{Ast, BinaryOp, ExprRef, LiteralKind, NONE, QueryRef, Slice, StrRef, UnaryOp, WindowRef};

/// Object-safe cloning and owned pool insertion for [`ParsedExpression`] implementations.
#[doc(hidden)]
pub trait CloneParsedExpression {
    /// Borrows this concrete parsed expression as `&dyn ParsedExpression`.
    fn as_parsed_expression(&self) -> &dyn ParsedExpression;
    /// Clones this expression behind an owned trait object.
    fn clone_expression(&self) -> Box<dyn ParsedExpression>;
    /// Moves this owned trait object into `pool`'s concrete typed storage.
    fn insert_owned(self: Box<Self>, pool: &mut ParsedExprPool) -> ExprRef;
    /// Replaces the expression slot at `at` with this owned trait object.
    fn replace_owned(self: Box<Self>, pool: &mut ParsedExprPool, at: ExprRef);
}

impl<T: ParsedExpression + Clone> CloneParsedExpression for T {
    fn as_parsed_expression(&self) -> &dyn ParsedExpression {
        self
    }

    fn clone_expression(&self) -> Box<dyn ParsedExpression> {
        Box::new(self.clone())
    }

    fn insert_owned(self: Box<Self>, pool: &mut ParsedExprPool) -> ExprRef {
        pool.push(*self)
    }

    fn replace_owned(self: Box<Self>, pool: &mut ParsedExprPool, at: ExprRef) {
        pool.replace(at, *self);
    }
}

/// Open contract implemented by every parsed SQL AST expression (both built-in structs and custom
/// dialect/extension expressions).
pub trait ParsedExpression: Any + Debug + Send + Sync + CloneParsedExpression {
    /// Stable human-readable name for diagnostics and shape dumps.
    fn name(&self) -> &'static str;

    /// Structural equality check against another parsed expression.
    fn equals(&self, other: &dyn ParsedExpression) -> bool;

    /// Formats this expression back into canonical SQL text.
    ///
    /// # Errors
    /// Propagates any formatting error from `out`.
    fn deparse(&self, ast: &Ast, expr: ExprRef, out: &mut String) -> fmt::Result;

    /// Visits every direct child [`ExprRef`] owned by this expression (excluding subquery bodies).
    fn visit_children(&self, ast: &Ast, expr: ExprRef, visitor: &mut dyn FnMut(ExprRef));

    /// Writes the full structural shape representation used by cross-dialect AST comparison tests.
    ///
    /// # Errors
    /// Propagates any formatting error from `out`.
    fn shape(&self, ast: &Ast, expr: ExprRef, out: &mut String) -> fmt::Result {
        let mut deparsed = String::new();
        self.deparse(ast, expr, &mut deparsed)?;
        write!(out, "extension{{{}, {deparsed}}}", self.name())
    }

    /// Dispatches this parsed expression to a [`ParsedExprVisitor`] via static double dispatch.
    ///
    /// Built-in parsed expressions override this to call their typed `visit_*` method; custom
    /// out-of-crate parsed expressions automatically route to [`ParsedExprVisitor::visit_extension`].
    fn accept(&self, visitor: &mut dyn ParsedExprVisitor) {
        visitor.visit_extension(self.as_parsed_expression());
    }
}

/// Visitor over all 26 built-in [`ParsedExpression`] structs plus open extension expressions.
///
/// Gives expression binders, column-name describers, and AST analyses compile-time exhaustiveness
/// and zero-`HashMap` static double dispatch while keeping [`Self::visit_extension`] open for
/// custom dialect or plugin expressions.
pub trait ParsedExprVisitor {
    /// Visits a `*` or `t.*` star expression.
    fn visit_star(&mut self, expr: &StarExpr);
    /// Visits a `COLUMNS(...)` or `*COLUMNS(...)` expression.
    fn visit_columns(&mut self, expr: &ColumnsExpr);
    /// Visits a `(r).*` field expansion expression.
    fn visit_fields(&mut self, expr: &FieldsExpr);
    /// Visits a column reference expression.
    fn visit_column(&mut self, expr: &ColumnExpr);
    /// Visits a `#n` positional reference expression.
    fn visit_positional(&mut self, expr: &PositionalExpr);
    /// Visits a literal expression.
    fn visit_literal(&mut self, expr: &LiteralExpr);
    /// Visits a unary operator expression.
    fn visit_unary(&mut self, expr: &UnaryExpr);
    /// Visits a binary operator expression.
    fn visit_binary(&mut self, expr: &BinaryExpr);
    /// Visits a function call expression.
    fn visit_function(&mut self, expr: &FunctionExpr);
    /// Visits a window function expression.
    fn visit_window(&mut self, expr: &WindowExpr);
    /// Visits a `CAST` or `TRY_CAST` expression.
    fn visit_cast(&mut self, expr: &CastExpr);
    /// Visits a `CASE` expression.
    fn visit_case(&mut self, expr: &CaseExpr);
    /// Visits a `BETWEEN` expression.
    fn visit_between(&mut self, expr: &BetweenExpr);
    /// Visits an `IN (list)` expression.
    fn visit_in(&mut self, expr: &InExpr);
    /// Visits an `IN (subquery)` expression.
    fn visit_in_subquery(&mut self, expr: &InSubqueryExpr);
    /// Visits a quantified subquery (`op ANY/ALL (subquery)`) expression.
    fn visit_quantified_subquery(&mut self, expr: &QuantifiedSubqueryExpr);
    /// Visits a quantified array (`op ANY/ALL (array)`) expression.
    fn visit_quantified_array(&mut self, expr: &QuantifiedArrayExpr);
    /// Visits a `DEFAULT` expression.
    fn visit_default(&mut self, expr: &DefaultExpr);
    /// Visits a query parameter (`$1`, `?`, `$name`) expression.
    fn visit_parameter(&mut self, expr: &ParameterExpr);
    /// Visits a list/array literal (`[...]`) expression.
    fn visit_list(&mut self, expr: &ListExpr);
    /// Visits a lambda (`x -> body`) expression.
    fn visit_lambda(&mut self, expr: &LambdaExpr);
    /// Visits a struct literal (`{a: 1}`) expression.
    fn visit_struct(&mut self, expr: &StructExpr);
    /// Visits a tuple / `ROW(...)` expression.
    fn visit_row(&mut self, expr: &RowExpr);
    /// Visits a scalar or `ARRAY(...)` subquery expression.
    fn visit_subquery(&mut self, expr: &SubqueryExpr);
    /// Visits an `EXISTS (...)` subquery expression.
    fn visit_exists(&mut self, expr: &ExistsExpr);
    /// Visits a multi-column assignment expression.
    fn visit_multi_assign(&mut self, expr: &MultiAssignExpr);
    /// Visits a custom out-of-crate [`ParsedExpression`] extension.
    fn visit_extension(&mut self, expr: &dyn ParsedExpression);
}

impl dyn ParsedExpression {
    /// Returns `true` if this expression has concrete type `T`.
    #[must_use]
    pub fn is<T: ParsedExpression>(&self) -> bool {
        (self as &dyn Any).is::<T>()
    }

    /// Downcasts this expression to concrete type `T`.
    #[must_use]
    pub fn downcast_ref<T: ParsedExpression>(&self) -> Option<&T> {
        (self as &dyn Any).downcast_ref::<T>()
    }
}

impl Clone for Box<dyn ParsedExpression> {
    fn clone(&self) -> Self {
        (**self).clone_expression()
    }
}

impl PartialEq for Box<dyn ParsedExpression> {
    fn eq(&self, other: &Self) -> bool {
        self.equals(other.as_ref())
    }
}

impl Eq for Box<dyn ParsedExpression> {}

/// Input accepted by [`Ast::push_expr`] and [`Ast::replace_expr`].
#[doc(hidden)]
pub trait InsertParsedExpression {
    /// Appends this expression to `pool`.
    fn insert(self, pool: &mut ParsedExprPool) -> ExprRef;
    /// Replaces slot `at` in `pool` with this expression.
    fn replace(self, pool: &mut ParsedExprPool, at: ExprRef);
}

impl<T: ParsedExpression + Clone> InsertParsedExpression for T {
    fn insert(self, pool: &mut ParsedExprPool) -> ExprRef {
        pool.push(self)
    }

    fn replace(self, pool: &mut ParsedExprPool, at: ExprRef) {
        pool.replace(at, self);
    }
}

impl InsertParsedExpression for Box<dyn ParsedExpression> {
    fn insert(self, pool: &mut ParsedExprPool) -> ExprRef {
        self.insert_owned(pool)
    }

    fn replace(self, pool: &mut ParsedExprPool, at: ExprRef) {
        self.replace_owned(pool, at);
    }
}

// ---------------------------------------------------------------------------
// 26 concrete built-in parsed AST expression structs
// ---------------------------------------------------------------------------

/// `*`, or `t.*` with a qualifier and optional `REPLACE (...)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StarExpr {
    /// The qualifier, as a run of [`StrRef`], empty for a bare star.
    pub qualifier: Slice,
    /// `REPLACE (expression AS column)`, as a run of [`crate::ast::Target`].
    pub replacements: Slice,
}

/// `COLUMNS(...)` or `*COLUMNS(...)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColumnsExpr {
    /// A star, a regex, a list of names or a lambda over the names.
    pub inner: ExprRef,
    /// Whether it was written with the star in front.
    pub unpacked: bool,
}

/// `(r).*`, expanding every field of a composite value as its own column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FieldsExpr {
    /// The composite value.
    pub record: ExprRef,
}

/// A column reference, qualified or not (`a`, `t.a`, `s.t.a`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColumnExpr {
    /// The name, as a run of [`StrRef`], outermost first.
    pub name: Slice,
}

/// `#2`, a 1-based positional column reference.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PositionalExpr {
    /// The 1-based positional index.
    pub index: u32,
}

/// A literal, kept as the text that was written.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LiteralExpr {
    /// Which literal kind.
    pub kind: LiteralKind,
    /// The text, or `NONE` for keyword literals like `NULL`.
    pub text: StrRef,
}

/// A prefix or postfix unary operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnaryExpr {
    /// Which unary operator.
    pub op: UnaryOp,
    /// What it applies to.
    pub operand: ExprRef,
}

/// An infix binary operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BinaryExpr {
    /// Which binary operator.
    pub op: BinaryOp,
    /// Left operand.
    pub left: ExprRef,
    /// Right operand.
    pub right: ExprRef,
}

/// A scalar or aggregate function call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FunctionExpr {
    /// The name, as a run of [`StrRef`].
    pub name: Slice,
    /// The arguments, as a run of [`ExprRef`].
    pub args: Slice,
    /// Whether `DISTINCT` was written.
    pub distinct: bool,
    /// The `FILTER (WHERE ...)` predicate, or `NONE`.
    pub filter: ExprRef,
}

/// A function call with an `OVER (...)` window specification.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WindowExpr {
    /// The name, as a run of [`StrRef`].
    pub name: Slice,
    /// The arguments, as a run of [`ExprRef`].
    pub args: Slice,
    /// Whether `DISTINCT` was written.
    pub distinct: bool,
    /// The `FILTER (WHERE ...)` predicate, or `NONE`.
    pub filter: ExprRef,
    /// Whether `IGNORE NULLS` was written.
    pub ignore_nulls: bool,
    /// The in-call `ORDER BY`, as a run of [`crate::ast::OrderItem`].
    pub order: Slice,
    /// The window specification into `Ast::windows`.
    pub spec: WindowRef,
}

/// `CAST(x AS t)` or `TRY_CAST(x AS t)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CastExpr {
    /// What is being cast.
    pub operand: ExprRef,
    /// Target type text as written.
    pub ty: StrRef,
    /// Whether failures yield `NULL`.
    pub try_cast: bool,
}

/// `CASE`, searched or simple.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CaseExpr {
    /// Operand of a simple `CASE x WHEN`, or `NONE` for searched `CASE`.
    pub operand: ExprRef,
    /// Arms, as a run of [`crate::ast::CaseArm`].
    pub arms: Slice,
    /// `ELSE` expression, or `NONE`.
    pub otherwise: ExprRef,
}

/// `x [NOT] BETWEEN a AND b`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BetweenExpr {
    /// Tested expression.
    pub operand: ExprRef,
    /// Lower bound.
    pub low: ExprRef,
    /// Upper bound.
    pub high: ExprRef,
    /// Whether `NOT BETWEEN` was written.
    pub negated: bool,
}

/// `x [NOT] IN (a, b, c)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InExpr {
    /// Tested expression.
    pub operand: ExprRef,
    /// Candidate list, as a run of [`ExprRef`].
    pub list: Slice,
    /// Whether `NOT IN` was written.
    pub negated: bool,
}

/// `x [NOT] IN (SELECT ...)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InSubqueryExpr {
    /// Tested expression.
    pub operand: ExprRef,
    /// Candidate query.
    pub query: QueryRef,
    /// Whether `NOT IN` was written.
    pub negated: bool,
}

/// `x op ANY/ALL (SELECT ...)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuantifiedSubqueryExpr {
    /// Left operand.
    pub operand: ExprRef,
    /// Comparison operator.
    pub op: BinaryOp,
    /// Candidate query.
    pub query: QueryRef,
    /// `true` for `ALL`, `false` for `ANY`.
    pub all: bool,
}

/// `x op ANY/ALL (array)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuantifiedArrayExpr {
    /// Left operand.
    pub operand: ExprRef,
    /// Comparison operator.
    pub op: BinaryOp,
    /// Array expression.
    pub array: ExprRef,
    /// `true` for `ALL`, `false` for `ANY`.
    pub all: bool,
}

/// `DEFAULT` placeholder expression.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DefaultExpr;

/// A prepared statement parameter (`?`, `?1`, `$1`, `$name`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParameterExpr {
    /// Identifier text.
    pub name: StrRef,
}

/// A bracketed list literal `[a, b, c]` or `ARRAY[a, b, c]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ListExpr {
    /// Items, as a run of [`ExprRef`].
    pub items: Slice,
}

/// Inline lambda expression (`LAMBDA x, i: body` / `x -> body`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LambdaExpr {
    /// Parameter names, as a run of [`StrRef`].
    pub params: Slice,
    /// Body expression.
    pub body: ExprRef,
}

/// Struct literal `{'a': 1, b: 2}`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StructExpr {
    /// Field names, as a run of [`StrRef`].
    pub names: Slice,
    /// Field values, as a run of [`ExprRef`].
    pub values: Slice,
}

/// Parenthesised row / tuple literal `(a, b)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowExpr {
    /// Items, as a run of [`ExprRef`].
    pub items: Slice,
}

/// Scalar or `ARRAY(...)` subquery expression.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SubqueryExpr {
    /// Subquery.
    pub query: QueryRef,
    /// Whether written as `ARRAY(SELECT ...)`.
    pub array: bool,
}

/// `[NOT] EXISTS (SELECT ...)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ExistsExpr {
    /// Subquery.
    pub query: QueryRef,
    /// Whether `NOT EXISTS` was written.
    pub negated: bool,
}

/// Multi-column assignment target projection (`SET (a, b) = (SELECT ...)`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MultiAssignExpr {
    /// Source subquery or row expression.
    pub source: ExprRef,
    /// 0-based column index.
    pub column: u32,
    /// Total number of columns in the target list.
    pub columns: u32,
}

// ---------------------------------------------------------------------------
// ParsedExpression implementations for all 26 built-in structs
// ---------------------------------------------------------------------------

impl ParsedExpression for StarExpr {
    fn name(&self) -> &'static str {
        "Star"
    }
    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self == rhs)
    }
    fn deparse(&self, ast: &Ast, expr: ExprRef, out: &mut String) -> fmt::Result {
        out.push_str(&crate::deparse::deparse_star(ast, expr, self.qualifier, self.replacements));
        Ok(())
    }
    fn visit_children(&self, _ast: &Ast, _expr: ExprRef, _visitor: &mut dyn FnMut(ExprRef)) {}
    fn shape(&self, ast: &Ast, expr: ExprRef, out: &mut String) -> fmt::Result {
        out.push_str(&crate::shape::shape_star(ast, expr, *self));
        Ok(())
    }
    fn accept(&self, visitor: &mut dyn ParsedExprVisitor) {
        visitor.visit_star(self);
    }
}

impl ParsedExpression for ColumnsExpr {
    fn name(&self) -> &'static str {
        "Columns"
    }
    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self == rhs)
    }
    fn deparse(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        write!(
            out,
            "{}COLUMNS({})",
            if self.unpacked { "*" } else { "" },
            crate::deparse::expression(ast, self.inner)
        )
    }
    fn visit_children(&self, _ast: &Ast, _expr: ExprRef, visitor: &mut dyn FnMut(ExprRef)) {
        visitor(self.inner);
    }
    fn shape(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        write!(
            out,
            "columns{{{}, unpacked: {}}}",
            crate::shape::expression(ast, self.inner),
            self.unpacked
        )
    }
    fn accept(&self, visitor: &mut dyn ParsedExprVisitor) {
        visitor.visit_columns(self);
    }
}

impl ParsedExpression for FieldsExpr {
    fn name(&self) -> &'static str {
        "Fields"
    }
    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self == rhs)
    }
    fn deparse(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        write!(out, "({}).*", crate::deparse::expression(ast, self.record))
    }
    fn visit_children(&self, _ast: &Ast, _expr: ExprRef, visitor: &mut dyn FnMut(ExprRef)) {
        visitor(self.record);
    }
    fn shape(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        write!(out, "fields{{{}}}", crate::shape::expression(ast, self.record))
    }
    fn accept(&self, visitor: &mut dyn ParsedExprVisitor) {
        visitor.visit_fields(self);
    }
}

impl ParsedExpression for ColumnExpr {
    fn name(&self) -> &'static str {
        "Column"
    }
    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self == rhs)
    }
    fn deparse(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        out.push_str(&crate::deparse::deparse_parts(ast, self.name));
        Ok(())
    }
    fn visit_children(&self, _ast: &Ast, _expr: ExprRef, _visitor: &mut dyn FnMut(ExprRef)) {}
    fn shape(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        write!(out, "column{}", crate::shape::shape_names(ast, self.name))
    }
    fn accept(&self, visitor: &mut dyn ParsedExprVisitor) {
        visitor.visit_column(self);
    }
}

impl ParsedExpression for PositionalExpr {
    fn name(&self) -> &'static str {
        "Positional"
    }
    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self == rhs)
    }
    fn deparse(&self, _ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        write!(out, "#{}", self.index)
    }
    fn visit_children(&self, _ast: &Ast, _expr: ExprRef, _visitor: &mut dyn FnMut(ExprRef)) {}
    fn shape(&self, _ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        write!(out, "#{}", self.index)
    }
    fn accept(&self, visitor: &mut dyn ParsedExprVisitor) {
        visitor.visit_positional(self);
    }
}

impl ParsedExpression for LiteralExpr {
    fn name(&self) -> &'static str {
        "Literal"
    }
    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self == rhs)
    }
    fn deparse(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        out.push_str(&crate::deparse::deparse_literal(ast, self.kind, self.text));
        Ok(())
    }
    fn visit_children(&self, _ast: &Ast, _expr: ExprRef, _visitor: &mut dyn FnMut(ExprRef)) {}
    fn shape(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        match self.kind {
            LiteralKind::Null | LiteralKind::True | LiteralKind::False => {
                out.push_str(&format!("{:?}", self.kind).to_lowercase());
            }
            _ => {
                let _ = write!(
                    out,
                    "{}{{{}}}",
                    format!("{:?}", self.kind).to_lowercase(),
                    crate::shape::shape_string(ast, self.text)
                );
            }
        }
        Ok(())
    }
    fn accept(&self, visitor: &mut dyn ParsedExprVisitor) {
        visitor.visit_literal(self);
    }
}

impl ParsedExpression for UnaryExpr {
    fn name(&self) -> &'static str {
        "Unary"
    }
    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self == rhs)
    }
    fn deparse(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        out.push_str(&crate::deparse::deparse_unary(ast, self.op, self.operand));
        Ok(())
    }
    fn visit_children(&self, _ast: &Ast, _expr: ExprRef, visitor: &mut dyn FnMut(ExprRef)) {
        visitor(self.operand);
    }
    fn shape(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        write!(out, "{:?}({})", self.op, crate::shape::expression(ast, self.operand))
    }
    fn accept(&self, visitor: &mut dyn ParsedExprVisitor) {
        visitor.visit_unary(self);
    }
}

impl ParsedExpression for BinaryExpr {
    fn name(&self) -> &'static str {
        "Binary"
    }
    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self == rhs)
    }
    fn deparse(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        out.push_str(&crate::deparse::deparse_binary(ast, self.op, self.left, self.right));
        Ok(())
    }
    fn visit_children(&self, _ast: &Ast, _expr: ExprRef, visitor: &mut dyn FnMut(ExprRef)) {
        visitor(self.left);
        visitor(self.right);
    }
    fn shape(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        let op = match self.op {
            BinaryOp::Named(name) => crate::shape::shape_string(ast, name),
            other => format!("{other:?}"),
        };
        write!(
            out,
            "({} {op} {})",
            crate::shape::expression(ast, self.left),
            crate::shape::expression(ast, self.right)
        )
    }
    fn accept(&self, visitor: &mut dyn ParsedExprVisitor) {
        visitor.visit_binary(self);
    }
}

impl ParsedExpression for FunctionExpr {
    fn name(&self) -> &'static str {
        "Function"
    }
    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self == rhs)
    }
    fn deparse(&self, ast: &Ast, expr: ExprRef, out: &mut String) -> fmt::Result {
        out.push_str(&crate::deparse::deparse_function(ast, expr, *self));
        Ok(())
    }
    fn visit_children(&self, ast: &Ast, expr: ExprRef, visitor: &mut dyn FnMut(ExprRef)) {
        for &arg in ast.expr_list(self.args) {
            visitor(arg);
        }
        if self.filter != NONE {
            visitor(self.filter);
        }
        for target in ast.named_args(expr) {
            visitor(target.expr);
        }
        for item in ast.aggregate_order(expr) {
            visitor(item.expr);
        }
    }
    fn shape(&self, ast: &Ast, expr: ExprRef, out: &mut String) -> fmt::Result {
        out.push_str(&crate::shape::shape_function(ast, expr, *self));
        Ok(())
    }
    fn accept(&self, visitor: &mut dyn ParsedExprVisitor) {
        visitor.visit_function(self);
    }
}

impl ParsedExpression for WindowExpr {
    fn name(&self) -> &'static str {
        "Window"
    }
    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self == rhs)
    }
    fn deparse(&self, ast: &Ast, expr: ExprRef, out: &mut String) -> fmt::Result {
        out.push_str(&crate::deparse::deparse_window(ast, expr, *self));
        Ok(())
    }
    fn visit_children(&self, ast: &Ast, _expr: ExprRef, visitor: &mut dyn FnMut(ExprRef)) {
        let held = ast.window(self.spec);
        for &arg in ast.expr_list(self.args) {
            visitor(arg);
        }
        if self.filter != NONE {
            visitor(self.filter);
        }
        for item in ast.order_list(self.order) {
            visitor(item.expr);
        }
        for &part in ast.expr_list(held.partition) {
            visitor(part);
        }
        for item in ast.order_list(held.order) {
            visitor(item.expr);
        }
    }
    fn shape(&self, ast: &Ast, expr: ExprRef, out: &mut String) -> fmt::Result {
        out.push_str(&crate::shape::shape_window(ast, expr, *self));
        Ok(())
    }
    fn accept(&self, visitor: &mut dyn ParsedExprVisitor) {
        visitor.visit_window(self);
    }
}

impl ParsedExpression for CastExpr {
    fn name(&self) -> &'static str {
        "Cast"
    }
    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self == rhs)
    }
    fn deparse(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        out.push_str(&crate::deparse::deparse_cast(ast, *self));
        Ok(())
    }
    fn visit_children(&self, _ast: &Ast, _expr: ExprRef, visitor: &mut dyn FnMut(ExprRef)) {
        visitor(self.operand);
    }
    fn shape(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        let word = if self.try_cast { "try_cast" } else { "cast" };
        write!(
            out,
            "{word}{{{}, {}}}",
            crate::shape::expression(ast, self.operand),
            crate::shape::shape_string(ast, self.ty)
        )
    }
    fn accept(&self, visitor: &mut dyn ParsedExprVisitor) {
        visitor.visit_cast(self);
    }
}

impl ParsedExpression for CaseExpr {
    fn name(&self) -> &'static str {
        "Case"
    }
    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self == rhs)
    }
    fn deparse(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        out.push_str(&crate::deparse::deparse_case(ast, self.operand, self.arms, self.otherwise));
        Ok(())
    }
    fn visit_children(&self, ast: &Ast, _expr: ExprRef, visitor: &mut dyn FnMut(ExprRef)) {
        if self.operand != NONE {
            visitor(self.operand);
        }
        if self.otherwise != NONE {
            visitor(self.otherwise);
        }
        for arm in ast.arm_list(self.arms) {
            visitor(arm.when);
            visitor(arm.then);
        }
    }
    fn shape(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        out.push_str(&crate::shape::shape_case(ast, *self));
        Ok(())
    }
    fn accept(&self, visitor: &mut dyn ParsedExprVisitor) {
        visitor.visit_case(self);
    }
}

impl ParsedExpression for BetweenExpr {
    fn name(&self) -> &'static str {
        "Between"
    }
    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self == rhs)
    }
    fn deparse(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        let written = format!(
            "({} BETWEEN {} AND {})",
            crate::deparse::expression(ast, self.operand),
            crate::deparse::expression(ast, self.low),
            crate::deparse::expression(ast, self.high)
        );
        if self.negated {
            write!(out, "(NOT {written})")
        } else {
            out.push_str(&written);
            Ok(())
        }
    }
    fn visit_children(&self, _ast: &Ast, _expr: ExprRef, visitor: &mut dyn FnMut(ExprRef)) {
        visitor(self.operand);
        visitor(self.low);
        visitor(self.high);
    }
    fn shape(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        write!(
            out,
            "between{{{}, {}, {}, negated: {}}}",
            crate::shape::expression(ast, self.operand),
            crate::shape::expression(ast, self.low),
            crate::shape::expression(ast, self.high),
            self.negated
        )
    }
    fn accept(&self, visitor: &mut dyn ParsedExprVisitor) {
        visitor.visit_between(self);
    }
}

impl ParsedExpression for InExpr {
    fn name(&self) -> &'static str {
        "In"
    }
    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self == rhs)
    }
    fn deparse(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        let written = format!(
            "({} IN ({}))",
            crate::deparse::expression(ast, self.operand),
            crate::deparse::deparse_exprs(ast, self.list)
        );
        if self.negated {
            write!(out, "(NOT {written})")
        } else {
            out.push_str(&written);
            Ok(())
        }
    }
    fn visit_children(&self, ast: &Ast, _expr: ExprRef, visitor: &mut dyn FnMut(ExprRef)) {
        visitor(self.operand);
        for &item in ast.expr_list(self.list) {
            visitor(item);
        }
    }
    fn shape(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        write!(
            out,
            "in{{{}, {}, negated: {}}}",
            crate::shape::expression(ast, self.operand),
            crate::shape::shape_exprs(ast, self.list),
            self.negated
        )
    }
    fn accept(&self, visitor: &mut dyn ParsedExprVisitor) {
        visitor.visit_in(self);
    }
}

impl ParsedExpression for InSubqueryExpr {
    fn name(&self) -> &'static str {
        "InSubquery"
    }
    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self == rhs)
    }
    fn deparse(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        let any = format!(
            "({} = ANY({}))",
            crate::deparse::expression(ast, self.operand),
            crate::deparse::query(ast, self.query)
        );
        if self.negated {
            write!(out, "(NOT {any})")
        } else {
            out.push_str(&any);
            Ok(())
        }
    }
    fn visit_children(&self, _ast: &Ast, _expr: ExprRef, visitor: &mut dyn FnMut(ExprRef)) {
        visitor(self.operand);
    }
    fn shape(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        write!(
            out,
            "in_query{{{}, {}, negated: {}}}",
            crate::shape::expression(ast, self.operand),
            crate::shape::query(ast, self.query),
            self.negated
        )
    }
    fn accept(&self, visitor: &mut dyn ParsedExprVisitor) {
        visitor.visit_in_subquery(self);
    }
}

impl ParsedExpression for QuantifiedSubqueryExpr {
    fn name(&self) -> &'static str {
        "QuantifiedSubquery"
    }
    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self == rhs)
    }
    fn deparse(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        out.push_str(&crate::deparse::deparse_quantified_subquery(ast, *self));
        Ok(())
    }
    fn visit_children(&self, _ast: &Ast, _expr: ExprRef, visitor: &mut dyn FnMut(ExprRef)) {
        visitor(self.operand);
    }
    fn shape(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        write!(
            out,
            "quantified_query{{{}, {:?}, all: {}, {}}}",
            crate::shape::expression(ast, self.operand),
            self.op,
            self.all,
            crate::shape::query(ast, self.query)
        )
    }
    fn accept(&self, visitor: &mut dyn ParsedExprVisitor) {
        visitor.visit_quantified_subquery(self);
    }
}

impl ParsedExpression for QuantifiedArrayExpr {
    fn name(&self) -> &'static str {
        "QuantifiedArray"
    }
    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self == rhs)
    }
    fn deparse(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        out.push_str(&crate::deparse::deparse_quantified_array(ast, *self));
        Ok(())
    }
    fn visit_children(&self, _ast: &Ast, _expr: ExprRef, visitor: &mut dyn FnMut(ExprRef)) {
        visitor(self.operand);
        visitor(self.array);
    }
    fn shape(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        write!(
            out,
            "quantified_array{{{}, {:?}, all: {}, {}}}",
            crate::shape::expression(ast, self.operand),
            self.op,
            self.all,
            crate::shape::expression(ast, self.array)
        )
    }
    fn accept(&self, visitor: &mut dyn ParsedExprVisitor) {
        visitor.visit_quantified_array(self);
    }
}

impl ParsedExpression for DefaultExpr {
    fn name(&self) -> &'static str {
        "Default"
    }
    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>().is_some()
    }
    fn deparse(&self, _ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        out.push_str("DEFAULT");
        Ok(())
    }
    fn visit_children(&self, _ast: &Ast, _expr: ExprRef, _visitor: &mut dyn FnMut(ExprRef)) {}
    fn shape(&self, _ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        out.push_str("default");
        Ok(())
    }
    fn accept(&self, visitor: &mut dyn ParsedExprVisitor) {
        visitor.visit_default(self);
    }
}

impl ParsedExpression for ParameterExpr {
    fn name(&self) -> &'static str {
        "Parameter"
    }
    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self == rhs)
    }
    fn deparse(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        write!(out, "${}", ast.string(self.name))
    }
    fn visit_children(&self, _ast: &Ast, _expr: ExprRef, _visitor: &mut dyn FnMut(ExprRef)) {}
    fn shape(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        write!(out, "${}", ast.string(self.name))
    }
    fn accept(&self, visitor: &mut dyn ParsedExprVisitor) {
        visitor.visit_parameter(self);
    }
}

impl ParsedExpression for ListExpr {
    fn name(&self) -> &'static str {
        "List"
    }
    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self == rhs)
    }
    fn deparse(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        write!(out, "list_value({})", crate::deparse::deparse_exprs(ast, self.items))
    }
    fn visit_children(&self, ast: &Ast, _expr: ExprRef, visitor: &mut dyn FnMut(ExprRef)) {
        for &item in ast.expr_list(self.items) {
            visitor(item);
        }
    }
    fn shape(&self, ast: &Ast, expr: ExprRef, out: &mut String) -> fmt::Result {
        let array = if ast.written_as_array(expr) { "array" } else { "list" };
        write!(out, "{array}{}", crate::shape::shape_exprs(ast, self.items))
    }
    fn accept(&self, visitor: &mut dyn ParsedExprVisitor) {
        visitor.visit_list(self);
    }
}

impl ParsedExpression for LambdaExpr {
    fn name(&self) -> &'static str {
        "Lambda"
    }
    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self == rhs)
    }
    fn deparse(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        let params: Vec<String> = ast.name(self.params).map(crate::quoted).collect();
        write!(out, "(lambda {}: {})", params.join(", "), crate::deparse::expression(ast, self.body))
    }
    fn visit_children(&self, _ast: &Ast, _expr: ExprRef, visitor: &mut dyn FnMut(ExprRef)) {
        visitor(self.body);
    }
    fn shape(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        write!(
            out,
            "lambda{{{}, {}}}",
            crate::shape::shape_names(ast, self.params),
            crate::shape::expression(ast, self.body)
        )
    }
    fn accept(&self, visitor: &mut dyn ParsedExprVisitor) {
        visitor.visit_lambda(self);
    }
}

impl ParsedExpression for StructExpr {
    fn name(&self) -> &'static str {
        "Struct"
    }
    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self == rhs)
    }
    fn deparse(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        let fields: Vec<String> = ast
            .name(self.names)
            .zip(ast.expr_list(self.values))
            .map(|(name, &value)| {
                format!("{} := {}", crate::quoted(name), crate::deparse::expression(ast, value))
            })
            .collect();
        write!(out, "struct_pack({})", fields.join(", "))
    }
    fn visit_children(&self, ast: &Ast, _expr: ExprRef, visitor: &mut dyn FnMut(ExprRef)) {
        for &value in ast.expr_list(self.values) {
            visitor(value);
        }
    }
    fn shape(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        write!(
            out,
            "struct{{{}, {}}}",
            crate::shape::shape_names(ast, self.names),
            crate::shape::shape_exprs(ast, self.values)
        )
    }
    fn accept(&self, visitor: &mut dyn ParsedExprVisitor) {
        visitor.visit_struct(self);
    }
}

impl ParsedExpression for RowExpr {
    fn name(&self) -> &'static str {
        "Row"
    }
    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self == rhs)
    }
    fn deparse(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        write!(out, "\"row\"({})", crate::deparse::deparse_exprs(ast, self.items))
    }
    fn visit_children(&self, ast: &Ast, _expr: ExprRef, visitor: &mut dyn FnMut(ExprRef)) {
        for &item in ast.expr_list(self.items) {
            visitor(item);
        }
    }
    fn shape(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        write!(out, "row{}", crate::shape::shape_exprs(ast, self.items))
    }
    fn accept(&self, visitor: &mut dyn ParsedExprVisitor) {
        visitor.visit_row(self);
    }
}

impl ParsedExpression for SubqueryExpr {
    fn name(&self) -> &'static str {
        "Subquery"
    }
    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self == rhs)
    }
    fn deparse(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        if self.array {
            write!(out, "ARRAY({})", crate::deparse::query(ast, self.query))
        } else {
            write!(out, "({})", crate::deparse::query(ast, self.query))
        }
    }
    fn visit_children(&self, _ast: &Ast, _expr: ExprRef, _visitor: &mut dyn FnMut(ExprRef)) {}
    fn shape(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        write!(out, "subquery{{{}, array: {}}}", crate::shape::query(ast, self.query), self.array)
    }
    fn accept(&self, visitor: &mut dyn ParsedExprVisitor) {
        visitor.visit_subquery(self);
    }
}

impl ParsedExpression for ExistsExpr {
    fn name(&self) -> &'static str {
        "Exists"
    }
    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self == rhs)
    }
    fn deparse(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        let exists = format!("EXISTS({})", crate::deparse::query(ast, self.query));
        if self.negated {
            write!(out, "(NOT {exists})")
        } else {
            out.push_str(&exists);
            Ok(())
        }
    }
    fn visit_children(&self, _ast: &Ast, _expr: ExprRef, _visitor: &mut dyn FnMut(ExprRef)) {}
    fn shape(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        write!(
            out,
            "exists{{{}, negated: {}}}",
            crate::shape::query(ast, self.query),
            self.negated
        )
    }
    fn accept(&self, visitor: &mut dyn ParsedExprVisitor) {
        visitor.visit_exists(self);
    }
}

impl ParsedExpression for MultiAssignExpr {
    fn name(&self) -> &'static str {
        "MultiAssign"
    }
    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self == rhs)
    }
    fn deparse(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        out.push_str(&crate::deparse::expression(ast, self.source));
        Ok(())
    }
    fn visit_children(&self, _ast: &Ast, _expr: ExprRef, visitor: &mut dyn FnMut(ExprRef)) {
        visitor(self.source);
    }
    fn shape(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
        write!(
            out,
            "multiassign{{{}, {} of {}}}",
            crate::shape::expression(ast, self.source),
            self.column,
            self.columns
        )
    }
    fn accept(&self, visitor: &mut dyn ParsedExprVisitor) {
        visitor.visit_multi_assign(self);
    }
}

// ---------------------------------------------------------------------------
// Heterogeneous contiguous ParsedExprPool
// ---------------------------------------------------------------------------

const BUILTIN_POOL_COUNT: u16 = 26;

#[derive(Debug, Clone, Copy)]
struct ExprSlot {
    pool: u16,
    at: u32,
}

trait ExtPool: Debug + Send + Sync {
    fn clone_pool(&self) -> Box<dyn ExtPool>;
    fn as_any_mut(&mut self) -> &mut dyn Any;
    fn get(&self, at: usize) -> &dyn ParsedExpression;
}

#[derive(Debug, Clone)]
struct TypedExtPool<T> {
    values: Vec<T>,
}

impl<T: ParsedExpression + Clone> ExtPool for TypedExtPool<T> {
    fn clone_pool(&self) -> Box<dyn ExtPool> {
        Box::new(self.clone())
    }
    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
    fn get(&self, at: usize) -> &dyn ParsedExpression {
        &self.values[at]
    }
}

#[derive(Debug, Default)]
struct ExtExprPools {
    pools: Vec<Box<dyn ExtPool>>,
    types: HashMap<TypeId, u16>,
}

impl Clone for ExtExprPools {
    fn clone(&self) -> Self {
        Self {
            pools: self.pools.iter().map(|pool| pool.clone_pool()).collect(),
            types: self.types.clone(),
        }
    }
}

/// Heterogeneous contiguous expression pool owned by [`Ast`].
///
/// Built-in parsed expression structs live in direct typed `Vec<T>` fields with zero `HashMap`
/// lookups and zero per-node heap allocations. External custom [`ParsedExpression`] types live in
/// lazily allocated contiguous `TypedExtPool<T>` vectors.
#[derive(Debug, Clone, Default)]
pub struct ParsedExprPool {
    nodes: Vec<ExprSlot>,
    stars: Vec<StarExpr>,
    columns_exprs: Vec<ColumnsExpr>,
    fields: Vec<FieldsExpr>,
    columns: Vec<ColumnExpr>,
    positionals: Vec<PositionalExpr>,
    literals: Vec<LiteralExpr>,
    unaries: Vec<UnaryExpr>,
    binaries: Vec<BinaryExpr>,
    functions: Vec<FunctionExpr>,
    windows: Vec<WindowExpr>,
    casts: Vec<CastExpr>,
    cases: Vec<CaseExpr>,
    betweens: Vec<BetweenExpr>,
    ins: Vec<InExpr>,
    in_subqueries: Vec<InSubqueryExpr>,
    quantified_subqueries: Vec<QuantifiedSubqueryExpr>,
    quantified_arrays: Vec<QuantifiedArrayExpr>,
    defaults: Vec<DefaultExpr>,
    parameters: Vec<ParameterExpr>,
    lists: Vec<ListExpr>,
    lambdas: Vec<LambdaExpr>,
    structs: Vec<StructExpr>,
    rows: Vec<RowExpr>,
    subqueries: Vec<SubqueryExpr>,
    exists: Vec<ExistsExpr>,
    multi_assigns: Vec<MultiAssignExpr>,
    ext: Option<Box<ExtExprPools>>,
}

impl PartialEq for ParsedExprPool {
    fn eq(&self, other: &Self) -> bool {
        self.nodes.len() == other.nodes.len()
            && (0..self.nodes.len())
                .all(|idx| self.get(idx as ExprRef).equals(other.get(idx as ExprRef)))
    }
}

impl Eq for ParsedExprPool {}

macro_rules! push_builtin_slot {
    ($pool:expr, $slot_opt:expr, $tag:expr, $field:ident, $ty:ty) => {
        if TypeId::of::<T>() == TypeId::of::<$ty>() {
            let value = (&mut $slot_opt as &mut dyn Any)
                .downcast_mut::<Option<$ty>>()
                .expect("checked built-in parsed expression type")
                .take()
                .expect("expression present");
            let at = $pool.$field.len() as u32;
            $pool.$field.push(value);
            return ExprSlot { pool: $tag, at };
        }
    };
}

impl ParsedExprPool {
    /// Total number of parsed expressions stored in this pool.
    #[must_use]
    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    /// Whether no parsed expressions have been added yet.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    /// Direct slice of all parameter expressions in written order.
    #[must_use]
    pub(crate) fn parameters(&self) -> &[ParameterExpr] {
        &self.parameters
    }

    fn store<T: ParsedExpression + Clone>(&mut self, value: T) -> ExprSlot {
        let mut opt = Some(value);
        push_builtin_slot!(self, opt, 0, stars, StarExpr);
        push_builtin_slot!(self, opt, 1, columns_exprs, ColumnsExpr);
        push_builtin_slot!(self, opt, 2, fields, FieldsExpr);
        push_builtin_slot!(self, opt, 3, columns, ColumnExpr);
        push_builtin_slot!(self, opt, 4, positionals, PositionalExpr);
        push_builtin_slot!(self, opt, 5, literals, LiteralExpr);
        push_builtin_slot!(self, opt, 6, unaries, UnaryExpr);
        push_builtin_slot!(self, opt, 7, binaries, BinaryExpr);
        push_builtin_slot!(self, opt, 8, functions, FunctionExpr);
        push_builtin_slot!(self, opt, 9, windows, WindowExpr);
        push_builtin_slot!(self, opt, 10, casts, CastExpr);
        push_builtin_slot!(self, opt, 11, cases, CaseExpr);
        push_builtin_slot!(self, opt, 12, betweens, BetweenExpr);
        push_builtin_slot!(self, opt, 13, ins, InExpr);
        push_builtin_slot!(self, opt, 14, in_subqueries, InSubqueryExpr);
        push_builtin_slot!(self, opt, 15, quantified_subqueries, QuantifiedSubqueryExpr);
        push_builtin_slot!(self, opt, 16, quantified_arrays, QuantifiedArrayExpr);
        push_builtin_slot!(self, opt, 17, defaults, DefaultExpr);
        push_builtin_slot!(self, opt, 18, parameters, ParameterExpr);
        push_builtin_slot!(self, opt, 19, lists, ListExpr);
        push_builtin_slot!(self, opt, 20, lambdas, LambdaExpr);
        push_builtin_slot!(self, opt, 21, structs, StructExpr);
        push_builtin_slot!(self, opt, 22, rows, RowExpr);
        push_builtin_slot!(self, opt, 23, subqueries, SubqueryExpr);
        push_builtin_slot!(self, opt, 24, exists, ExistsExpr);
        push_builtin_slot!(self, opt, 25, multi_assigns, MultiAssignExpr);

        let value = opt.expect("custom expression present");
        let ext = self.ext.get_or_insert_with(Box::default);
        let pool_idx = *ext.types.entry(TypeId::of::<T>()).or_insert_with(|| {
            let id = ext.pools.len();
            ext.pools.push(Box::new(TypedExtPool::<T> { values: Vec::new() }));
            BUILTIN_POOL_COUNT + u16::try_from(id).expect("extension pool count fits u16")
        });
        let typed = ext.pools[(pool_idx - BUILTIN_POOL_COUNT) as usize]
            .as_any_mut()
            .downcast_mut::<TypedExtPool<T>>()
            .expect("type-indexed extension pool");
        let at = typed.values.len() as u32;
        typed.values.push(value);
        ExprSlot { pool: pool_idx, at }
    }

    /// Appends a concrete [`ParsedExpression`] into its typed pool.
    pub fn push<T: ParsedExpression + Clone>(&mut self, value: T) -> ExprRef {
        let slot = self.store(value);
        let id = self.nodes.len() as ExprRef;
        self.nodes.push(slot);
        id
    }

    /// Replaces the expression at `at` with `value`, keeping its [`ExprRef`] stable.
    pub fn replace<T: ParsedExpression + Clone>(&mut self, at: ExprRef, value: T) {
        let slot = self.store(value);
        self.nodes[at as usize] = slot;
    }

    /// Borrows the [`ParsedExpression`] trait object at `index`.
    ///
    /// # Panics
    ///
    /// Panics if the reference does not identify an expression in this arena.
    #[must_use]
    pub fn get(&self, index: ExprRef) -> &dyn ParsedExpression {
        let slot = self.nodes[index as usize];
        let at = slot.at as usize;
        match slot.pool {
            0 => &self.stars[at],
            1 => &self.columns_exprs[at],
            2 => &self.fields[at],
            3 => &self.columns[at],
            4 => &self.positionals[at],
            5 => &self.literals[at],
            6 => &self.unaries[at],
            7 => &self.binaries[at],
            8 => &self.functions[at],
            9 => &self.windows[at],
            10 => &self.casts[at],
            11 => &self.cases[at],
            12 => &self.betweens[at],
            13 => &self.ins[at],
            14 => &self.in_subqueries[at],
            15 => &self.quantified_subqueries[at],
            16 => &self.quantified_arrays[at],
            17 => &self.defaults[at],
            18 => &self.parameters[at],
            19 => &self.lists[at],
            20 => &self.lambdas[at],
            21 => &self.structs[at],
            22 => &self.rows[at],
            23 => &self.subqueries[at],
            24 => &self.exists[at],
            25 => &self.multi_assigns[at],
            ext_pool => self
                .ext
                .as_ref()
                .expect("extension pool exists")
                .pools[(ext_pool - BUILTIN_POOL_COUNT) as usize]
                .get(at),
        }
    }
}

#[cfg(test)]
mod tests {
    use brew_common::Span;

    use super::*;

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct CustomRangeExpr {
        tag: &'static str,
        target: ExprRef,
    }

    impl ParsedExpression for CustomRangeExpr {
        fn name(&self) -> &'static str {
            self.tag
        }

        fn equals(&self, other: &dyn ParsedExpression) -> bool {
            other.downcast_ref::<Self>().is_some_and(|rhs| self == rhs)
        }

        fn deparse(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
            out.push_str(self.tag);
            out.push('(');
            out.push_str(&crate::deparse::expression(ast, self.target));
            out.push(')');
            Ok(())
        }

        fn visit_children(&self, _ast: &Ast, _expr: ExprRef, visitor: &mut dyn FnMut(ExprRef)) {
            visitor(self.target);
        }
    }

    #[test]
    fn custom_parsed_expression_lives_directly_in_ast_pool() {
        let mut ast = Ast::default();
        let text = ast.strings.len() as StrRef;
        ast.strings.push("42".to_string());
        let lit = ast.push_expr(
            LiteralExpr { kind: LiteralKind::Number, text },
            Span::new(0, 2),
        );
        let ext = ast.push_expr(
            CustomRangeExpr { tag: "custom_op", target: lit },
            Span::new(0, 12),
        );
        let boxed = ast.push_expr(
            Box::new(CustomRangeExpr { tag: "custom_op", target: lit })
                as Box<dyn ParsedExpression>,
            Span::new(0, 12),
        );

        assert!(ast.expr_as::<LiteralExpr>(lit).is_some());
        assert_eq!(ast.expression(ext).name(), "custom_op");
        assert!(ast.expression(ext).is::<CustomRangeExpr>());
        assert!(ast.expression(ext).equals(ast.expression(boxed)));
        assert_eq!(ast.children(ext), vec![lit]);
        assert_eq!(crate::deparse::expression(&ast, ext), "custom_op(42)");
        assert_eq!(crate::shape::expression(&ast, ext), "extension{custom_op, custom_op(42)}");

        let cloned = ast.clone();
        assert_eq!(cloned, ast);
        assert!(cloned.expr_as::<CustomRangeExpr>(ext).is_some());
    }
}
