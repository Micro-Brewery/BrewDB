//! Bound expression representation, arena ownership and plan-independent read access.

mod access;
mod arena;
mod expression;
mod expressions;
mod reference;
mod schema;
mod types;
mod visitor;

pub use access::ExprAccess;
pub use arena::{ExprArena, InsertExpression};
pub use expression::{BoundExpr, BoundExprVisitor, CloneExpression, Expression};
pub use expressions::{
    AggregateExpr, CaseExpr, CastExpr, ColumnExpr, CompareExpr, ConjunctionExpr, ConstantExpr,
    FunctionExpr, InputExpr, LambdaExpr, LambdaParamExpr, WindowExpr,
};
pub use reference::{ExprRef, Slice, StrRef, ValueRef};
pub use schema::BoundSchema;
pub use types::{
    Arm, ColumnBinding, CompareOp, ConjunctionOp, GENERATED, SortKey, incorrect_generated,
};
pub use visitor::{
    ExprRewriter, ExprVisitor, RewriteControl, VisitControl, rewrite_expr, visit_expr, walk_expr,
};
