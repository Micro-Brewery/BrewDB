//! Reusable executable physical operators, expression preparation and per-execution state.

#![forbid(unsafe_code)]

mod compaction_policy;
mod execution;
mod expr;
mod expressions;
mod filter;
mod fused;
mod lambda;
mod operator;
mod ordering;
mod plan;
mod prepared;
mod project;
mod properties;
mod scan;
mod schema;
mod source;
mod validation;
mod written;

pub use compaction_policy::{later_passes, marking_pays};
pub use execution::{ExecutionContext, ExecutionKind, ExecutionRole, ScanCursor, ScanProvider};
pub use expr::{evaluate, evaluate_all, evaluate_all_in_time_zone};
pub use expressions::{InputBindings, InputExpressions};
pub use filter::{Filter, FilterState, Filtering};
pub use operator::{Operator, PhysicalOperator};
pub use plan::PhysicalPlan;
pub use prepared::{Prepared, Scratch};
pub use project::{Project, ProjectState, Projecting};
pub use properties::{Boundedness, Properties};
pub use scan::Scan;
pub use schema::Schema;
pub use source::{FilterMode, ScanPredicate, SourceBinding, SourceId, TableReference};
pub use validation::{ExpressionBinder, OperatorContext};
pub use written::written;

#[cfg(test)]
mod tests;
