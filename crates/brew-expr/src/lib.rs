//! Bound expressions, function contracts, batch execution and predicate evaluation.
#![forbid(unsafe_code)]

pub mod bound;
mod schema;
pub use schema::Schema;
pub mod executor;
pub mod fallback;
pub mod number;
pub mod predicate;
pub mod shape;
pub use executor::*;
pub mod function;

pub use bound::{
    AggregateExpr, Arm, BoundExpr, BoundExprVisitor, CaseExpr, CastExpr, CloneExpression,
    ColumnBinding, ColumnExpr, CompareExpr, CompareOp, ConjunctionExpr, ConjunctionOp,
    ConstantExpr, ExprAccess, ExprArena, ExprRef, ExprRewriter, ExprVisitor, Expression,
    FunctionExpr, GENERATED, InputExpr, InsertExpression, LambdaExpr, LambdaParamExpr,
    RewriteControl, Slice, SortKey, StrRef, ValueRef, VisitControl, WindowExpr,
    incorrect_generated, rewrite_expr, visit_expr, walk_expr,
};
