//! Physical plans, concrete operators, physical planning, and expression evaluation shared by
//! both execution backends.
//!
//! Physical planning, plans, concrete operators, their state, input layouts, and shared expression
//! evaluation live here above `brew-pipeline`. Vectorized assembly and compiled admission, fusion,
//! and generated code remain in their respective backends.

#![forbid(unsafe_code)]

mod compaction_policy;
mod execution;
mod expr;
mod expressions;
mod filter;
mod fused;
mod lambda;
mod operator;
mod operator_context;
mod ordering;
mod physical_planner;
mod plan;
mod plan_filter;
mod plan_get;
mod plan_project;
mod prepared;
mod project;
mod properties;
mod scan;
mod schema;
mod source;
pub mod tree;
mod validation;
mod written;

#[cfg(test)]
#[path = "../tests/physical_plan.rs"]
mod physical_plan_tests;
#[cfg(test)]
#[path = "../tests/physical_planner.rs"]
mod physical_planner_tests;

pub use compaction_policy::{later_passes, marking_pays};
pub use execution::{ExecutionCapabilities, OperatorStates, PrepareContext, ScanCursor};
pub use expr::{evaluate, evaluate_all, evaluate_all_in_time_zone};
pub use expressions::{InputBindings, InputExpressions};
pub use filter::{Filter, FilterState, Filtering};
pub use operator::{Operator, PhysicalOperator};
pub use operator_context::{ExpressionBinder, OperatorContext};
pub use physical_planner::{LegacyReason, PlanAttempt, SourceResolver, plan_physical};
pub use plan::PhysicalPlan;
pub use prepared::{Prepared, Scratch};
pub use project::{Project, ProjectState, Projecting};
pub use properties::{Boundedness, Properties};
pub use scan::{Scan, ScanState};
pub use schema::Schema;
pub use source::{FilterMode, ScanPredicate, SourceBinding, SourceId, TableReference};
pub use written::written;
