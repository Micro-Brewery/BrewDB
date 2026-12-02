//! Shared physical descriptions and expression input layouts, independent of execution backends.

#![forbid(unsafe_code)]

mod expressions;
mod operator;
mod schema;

pub use expressions::{InputBindings, InputExpressions};
pub use operator::{
    FilterMode, Operator, PhysicalNode, PhysicalPlan, Scan, ScanPredicate, SourceBinding, SourceId,
    TableReference,
};
pub use schema::Schema;

#[cfg(test)]
mod tests;
