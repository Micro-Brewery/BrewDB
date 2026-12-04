//! Reusable executable physical operators, expression preparation and per-execution state.

#![forbid(unsafe_code)]

mod compact;
mod compaction_policy;
mod dynamic;
mod execution;
mod expr;
mod expressions;
mod filter;
mod fused;
mod lambda;
pub mod legacy;
mod operator;
mod ordering;
mod plan;
mod prepared;
mod project;
mod properties;
mod scan;
mod schema;
mod source;
mod state;
mod validation;
mod written;

pub use compact::{Compaction, Copied, Gauge, compaction, compaction_registry, narrow};
pub use compaction_policy::{later_passes, marking_pays};
pub use execution::{ExecutionCapabilities, OperatorStates, PrepareContext, ScanCursor};
pub use expr::{evaluate, evaluate_all, evaluate_all_in_time_zone};
pub use expressions::{InputBindings, InputExpressions};
pub use filter::{Filter, FilterState, Filtering};
pub use operator::{Operator, PhysicalOperator};
pub use plan::PhysicalPlan;
pub use prepared::{Prepared, Scratch};
pub use project::{Project, ProjectState, Projecting};
pub use properties::{Boundedness, Properties};
pub use scan::{Scan, ScanState};
pub use schema::Schema;
pub use source::{FilterMode, ScanPredicate, SourceBinding, SourceId, TableReference};
pub use state::{GlobalOperatorState, GlobalSinkState, GlobalSourceState, OperatorState};
pub use validation::{ExpressionBinder, OperatorContext};
pub use written::written;

#[cfg(test)]
mod tests;
