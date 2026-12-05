//! Physical plans, logical-to-physical planning, shared physical operators, and physical
//! expression evaluation shared by both execution backends.
//!
//! Organized into four explicit layers:
//! - [`plan`]: physical plan IR, operator contracts, properties, schemas, and validation.
//! - [`planner`]: logical-to-physical translation rules and compaction policies.
//! - [`operators`]: shared physical operator descriptors and runtime states (`Scan`, `Filter`, `Project`).
//! - [`expr`]: compiled physical expressions, ordering, fusion, and vectorized evaluation.

#![forbid(unsafe_code)]

pub mod expr;
pub mod operators;
pub mod plan;
pub mod planner;

#[cfg(test)]
#[path = "../tests/physical_plan.rs"]
mod physical_plan_tests;
#[cfg(test)]
#[path = "../tests/physical_planner.rs"]
mod physical_planner_tests;

pub use expr::{
    InputBindings, InputExpressions, Prepared, Scratch, evaluate, evaluate_all,
    evaluate_all_in_time_zone, written,
};
pub use operators::{Filter, FilterState, Filtering, Project, ProjectState, Projecting, Scan, ScanState};
pub use plan::{
    Boundedness, ExecutionCapabilities, ExpressionBinder, FilterMode, Operator, OperatorContext,
    OperatorStates, PhysicalOperator, PhysicalPlan, PrepareContext, Properties, ScanCursor,
    ScanPredicate, Schema, SourceBinding, SourceId, TableReference, tree,
};
pub use planner::{
    LegacyReason, PlanAttempt, SourceResolver, later_passes, marking_pays, plan_physical,
};
