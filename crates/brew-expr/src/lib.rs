//! Bound expressions, function contracts, batch execution and predicate evaluation.
#![forbid(unsafe_code)]

pub mod bound;
pub mod executor;
pub mod fallback;
pub mod function;
pub mod number;
pub mod predicate;
pub mod shape;

pub use bound::{
    AggregateExpr, Arm, BoundExpr, BoundExprVisitor, BoundSchema, CaseExpr, CastExpr,
    CloneExpression, ColumnBinding, ColumnExpr, CompareExpr, CompareOp, ConjunctionExpr,
    ConjunctionOp, ConstantExpr, ExprAccess, ExprArena, ExprRef, ExprRewriter, ExprVisitor,
    Expression, FunctionExpr, GENERATED, InputExpr, InsertExpression, LambdaExpr, LambdaParamExpr,
    RewriteControl, Slice, SortKey, StrRef, ValueRef, VisitControl, WindowExpr,
    incorrect_generated, rewrite_expr, visit_expr, walk_expr,
};
pub use executor::*;
