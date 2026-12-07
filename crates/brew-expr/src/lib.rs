//! Expression semantics and function contracts.
#![forbid(unsafe_code)]

pub mod bound;
pub mod datasource;
pub mod function;
pub mod table_function;

pub use bound::{
    Arm, ColumnBinding, CompareOp, ConjunctionOp, Expr, ExprAccess, ExprArena, ExprRef, GENERATED,
    Slice, SortKey, StrRef, ValueRef, incorrect_generated,
};
