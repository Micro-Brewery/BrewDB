//! Expression semantics and function contracts.
#![forbid(unsafe_code)]

pub mod bound;
pub mod datasource;
pub mod function;
pub mod table_function;

pub use bound::{
    AggregateExpr, Arm, BoundExpr, CaseExpr, CastExpr, ColumnBinding, ColumnExpr, CompareExpr,
    CompareOp, ConjunctionExpr, ConjunctionOp, ConstantExpr, Expr, ExprAccess, ExprArena, ExprRef,
    ExprRewriter, ExprVisitor, Expression, ExpressionClass, FunctionExpr, GENERATED, InputExpr,
    LambdaExpr, LambdaParamExpr, RewriteControl, Slice, SortKey, StrRef, ValueRef, VisitControl,
    WindowExpr, incorrect_generated, rewrite_expr, visit_expr, walk_expr,
};
