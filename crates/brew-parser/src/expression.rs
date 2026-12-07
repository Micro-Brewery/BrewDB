//! Open [`ParsedExpression`] contract for parsed SQL AST expressions.
//!
//! Mirrors [`crate::statement::SqlStatement`]: built-in SQL expressions stay in [`Ast::exprs`] as
//! compact 24-byte `Copy` [`Expr`] values with zero per-node heap allocation, while dialect or
//! extension expressions implement [`ParsedExpression`] and attach via
//! [`Ast::add_extension_expr`] / [`Expr::Extension`]. Every built-in [`Expr`] also implements
//! [`ParsedExpression`], so generic AST consumers can inspect any expression through
//! [`Ast::parsed_expr`].

use std::any::Any;
use std::fmt::{self, Debug};

use crate::ast::{Ast, Expr, ExprRef, ExtExprRef};

/// High-level parsed expression taxonomy (aligned with DuckDB's `ExpressionClass`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ParsedExpressionClass {
    /// `*` or `t.*`.
    Star,
    /// `COLUMNS(...)` or `*COLUMNS(...)`.
    Columns,
    /// `(r).*`.
    Fields,
    /// Column reference (`a`, `t.a`, `s.t.a`).
    Column,
    /// Positional column (`#2`).
    Positional,
    /// Constant literal (`1`, `'abc'`, `NULL`, `TRUE`).
    Literal,
    /// Prefix or postfix unary operator.
    Unary,
    /// Infix binary operator.
    Binary,
    /// Scalar/aggregate function call.
    Function,
    /// Window function call (`OVER (...)`).
    Window,
    /// `CAST` or `TRY_CAST`.
    Cast,
    /// `CASE WHEN ... THEN ... ELSE ... END`.
    Case,
    /// `BETWEEN` / `NOT BETWEEN`.
    Between,
    /// `IN (...)` / `NOT IN (...)`.
    In,
    /// `IN (SELECT ...)` / `NOT IN (SELECT ...)`.
    InSubquery,
    /// `op ANY/ALL (SELECT ...)`.
    QuantifiedSubquery,
    /// `op ANY/ALL (array)`.
    QuantifiedArray,
    /// `DEFAULT` placeholder.
    Default,
    /// Bound/prepared parameter (`?`, `$1`, `$name`).
    Parameter,
    /// List / array literal `[...]`.
    List,
    /// Inline lambda `x -> body`.
    Lambda,
    /// Struct literal `{a: 1}`.
    Struct,
    /// Row / tuple literal `(a, b)`.
    Row,
    /// Scalar or `ARRAY(...)` subquery.
    Subquery,
    /// `EXISTS (SELECT ...)`.
    Exists,
    /// Multi-column assignment target projection.
    MultiAssign,
    /// Dialect or extension parsed expression stored in [`Ast::extension_exprs`].
    Extension,
}

/// Open contract implemented by every parsed AST expression (both built-in [`Expr`] values and
/// custom extension expressions stored behind [`Expr::Extension`]).
pub trait ParsedExpression: Any + Debug + Send + Sync {
    /// Expression taxonomy class.
    fn class(&self) -> ParsedExpressionClass;

    /// Stable human-readable name for diagnostics and shape dumps.
    fn name(&self) -> &'static str;

    /// Clones this expression into an owned trait object.
    fn clone_expression(&self) -> Box<dyn ParsedExpression>;

    /// Structural equality check against another parsed expression.
    fn equals(&self, other: &dyn ParsedExpression) -> bool;

    /// Formats this expression back into canonical SQL text.
    ///
    /// # Errors
    /// Propagates any formatting error from `out`.
    fn deparse(&self, ast: &Ast, expr: ExprRef, out: &mut String) -> fmt::Result;

    /// Visits every direct child [`ExprRef`] owned by this expression (excluding subquery bodies).
    fn visit_children(&self, ast: &Ast, expr: ExprRef, visitor: &mut dyn FnMut(ExprRef));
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
        self.clone_expression()
    }
}

impl PartialEq for Box<dyn ParsedExpression> {
    fn eq(&self, other: &Self) -> bool {
        self.equals(other.as_ref())
    }
}

impl Eq for Box<dyn ParsedExpression> {}

impl ParsedExpression for Expr {
    fn class(&self) -> ParsedExpressionClass {
        match self {
            Expr::Star { .. } => ParsedExpressionClass::Star,
            Expr::Columns { .. } => ParsedExpressionClass::Columns,
            Expr::Fields { .. } => ParsedExpressionClass::Fields,
            Expr::Column { .. } => ParsedExpressionClass::Column,
            Expr::Positional { .. } => ParsedExpressionClass::Positional,
            Expr::Literal { .. } => ParsedExpressionClass::Literal,
            Expr::Unary { .. } => ParsedExpressionClass::Unary,
            Expr::Binary { .. } => ParsedExpressionClass::Binary,
            Expr::Function { .. } => ParsedExpressionClass::Function,
            Expr::Window { .. } => ParsedExpressionClass::Window,
            Expr::Cast { .. } => ParsedExpressionClass::Cast,
            Expr::Case { .. } => ParsedExpressionClass::Case,
            Expr::Between { .. } => ParsedExpressionClass::Between,
            Expr::In { .. } => ParsedExpressionClass::In,
            Expr::InSubquery { .. } => ParsedExpressionClass::InSubquery,
            Expr::QuantifiedSubquery { .. } => ParsedExpressionClass::QuantifiedSubquery,
            Expr::QuantifiedArray { .. } => ParsedExpressionClass::QuantifiedArray,
            Expr::Default => ParsedExpressionClass::Default,
            Expr::Parameter { .. } => ParsedExpressionClass::Parameter,
            Expr::List { .. } => ParsedExpressionClass::List,
            Expr::Lambda { .. } => ParsedExpressionClass::Lambda,
            Expr::Struct { .. } => ParsedExpressionClass::Struct,
            Expr::Row { .. } => ParsedExpressionClass::Row,
            Expr::Subquery { .. } => ParsedExpressionClass::Subquery,
            Expr::Exists { .. } => ParsedExpressionClass::Exists,
            Expr::MultiAssign { .. } => ParsedExpressionClass::MultiAssign,
            Expr::Extension(_) => ParsedExpressionClass::Extension,
        }
    }

    fn name(&self) -> &'static str {
        match self {
            Expr::Star { .. } => "Star",
            Expr::Columns { .. } => "Columns",
            Expr::Fields { .. } => "Fields",
            Expr::Column { .. } => "Column",
            Expr::Positional { .. } => "Positional",
            Expr::Literal { .. } => "Literal",
            Expr::Unary { .. } => "Unary",
            Expr::Binary { .. } => "Binary",
            Expr::Function { .. } => "Function",
            Expr::Window { .. } => "Window",
            Expr::Cast { .. } => "Cast",
            Expr::Case { .. } => "Case",
            Expr::Between { .. } => "Between",
            Expr::In { .. } => "In",
            Expr::InSubquery { .. } => "InSubquery",
            Expr::QuantifiedSubquery { .. } => "QuantifiedSubquery",
            Expr::QuantifiedArray { .. } => "QuantifiedArray",
            Expr::Default => "Default",
            Expr::Parameter { .. } => "Parameter",
            Expr::List { .. } => "List",
            Expr::Lambda { .. } => "Lambda",
            Expr::Struct { .. } => "Struct",
            Expr::Row { .. } => "Row",
            Expr::Subquery { .. } => "Subquery",
            Expr::Exists { .. } => "Exists",
            Expr::MultiAssign { .. } => "MultiAssign",
            Expr::Extension(_) => "Extension",
        }
    }

    fn clone_expression(&self) -> Box<dyn ParsedExpression> {
        Box::new(*self)
    }

    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self == rhs)
    }

    fn deparse(&self, ast: &Ast, expr: ExprRef, out: &mut String) -> fmt::Result {
        out.push_str(&crate::deparse::expression(ast, expr));
        Ok(())
    }

    fn visit_children(&self, ast: &Ast, expr: ExprRef, visitor: &mut dyn FnMut(ExprRef)) {
        for child in ast.children(expr) {
            visitor(child);
        }
    }
}

/// Helper used by [`crate::deparse`] and [`crate::shape`] when formatting an [`Expr::Extension`].
pub(crate) fn deparse_extension(ast: &Ast, index: ExprRef, ext: ExtExprRef) -> String {
    let mut out = String::new();
    if let Some(node) = ast.extension_expr(ext) {
        let _ = node.deparse(ast, index, &mut out);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::LiteralKind;
    use brew_common::Span;

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct CustomTagExpr {
        tag: String,
        child: ExprRef,
    }

    impl ParsedExpression for CustomTagExpr {
        fn class(&self) -> ParsedExpressionClass {
            ParsedExpressionClass::Extension
        }

        fn name(&self) -> &'static str {
            "CustomTag"
        }

        fn clone_expression(&self) -> Box<dyn ParsedExpression> {
            Box::new(self.clone())
        }

        fn equals(&self, other: &dyn ParsedExpression) -> bool {
            other.downcast_ref::<Self>() == Some(self)
        }

        fn deparse(&self, ast: &Ast, _expr: ExprRef, out: &mut String) -> fmt::Result {
            use std::fmt::Write as _;
            write!(out, "TAG({}, {})", self.tag, crate::deparse::expression(ast, self.child))
        }

        fn visit_children(&self, _ast: &Ast, _expr: ExprRef, visitor: &mut dyn FnMut(ExprRef)) {
            visitor(self.child);
        }
    }

    #[test]
    fn extension_variant_does_not_grow_expr_size() {
        assert_eq!(size_of::<Expr>(), 36);
    }

    #[test]
    fn custom_parsed_expression_attaches_deparses_clones_and_visits_children() {
        let mut ast = Ast::default();
        let text = ast.strings.len() as u32;
        ast.strings.push("42".to_owned());
        let lit = ast.exprs.len() as ExprRef;
        ast.exprs.push(Expr::Literal { kind: LiteralKind::Number, text });
        ast.expr_spans.push(Span::new(0, 2));

        let custom = ast.add_extension_expr(
            Box::new(CustomTagExpr { tag: "demo".to_owned(), child: lit }),
            Span::new(0, 10),
        );

        let view = ast.parsed_expr(custom);
        assert_eq!(view.class(), ParsedExpressionClass::Extension);
        assert_eq!(view.name(), "CustomTag");
        assert!(view.is::<CustomTagExpr>());
        assert_eq!(ast.children(custom), vec![lit]);
        assert_eq!(crate::deparse::expression(&ast, custom), "TAG(demo, 42)");

        let cloned = ast.clone();
        assert_eq!(ast, cloned);
        assert_eq!(ast.parsed_expr(lit).class(), ParsedExpressionClass::Literal);
    }
}
