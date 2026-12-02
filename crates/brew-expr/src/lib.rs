//! Expression semantics and function contracts.
#![forbid(unsafe_code)]

pub mod bound;
pub mod function;

pub use bound::{
    Arm, ColumnBinding, CompareOp, ConjunctionOp, Expr, ExprAccess, ExprArena, ExprRef, GENERATED,
    Slice, SortKey, StrRef, ValueRef, incorrect_generated,
};
