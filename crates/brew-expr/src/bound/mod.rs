//! Bound expression representation, arena ownership and plan-independent read access.

mod access;
mod arena;
mod expr;
mod expression;
mod reference;
mod visitor;

pub use access::ExprAccess;
pub use arena::{ExprArena, InsertExpression};
pub use expr::{
    Arm, ColumnBinding, CompareOp, ConjunctionOp, Expr, GENERATED, SortKey, incorrect_generated,
};
pub use expression::{
    AggregateExpr, BoundExpr, CaseExpr, CastExpr, CloneExpression, ColumnExpr, CompareExpr,
    ConjunctionExpr, ConstantExpr, Expression, ExpressionClass, FunctionExpr, InputExpr,
    LambdaExpr, LambdaParamExpr, WindowExpr,
};
pub use reference::{ExprRef, Slice, StrRef, ValueRef};
pub use visitor::{
    ExprRewriter, ExprVisitor, RewriteControl, VisitControl, rewrite_expr, visit_expr, walk_expr,
};
