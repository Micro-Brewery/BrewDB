//! Physical plans, logical-to-physical planning, shared physical operators, and physical
//! expression evaluation shared by both execution backends.
//!
//! Organized into four explicit layers:
//! - [`plan`]: physical plan IR, single canonical [`PhysicalOperator`] contract, properties,
//!   schemas, and validation.
//! - [`planner`]: extensible [`PhysicalPlanner`] / [`PhysicalPlannerRule`] translation and
//!   compaction policies.
//! - [`operators`]: shared physical operator descriptors and runtime states (`Scan`,
//!   `DataSourceScan`, `Filter`, `Project`, `Dummy`, `Values`, `Limit`, `LimitPercent`,
//!   `LimitTies`, `Sort`, `TopN`, `Distinct`).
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
pub use operators::{
    DataSourceScan, Distinct, Dummy, Filter, FilterState, Filtering, Limit, LimitPercent,
    LimitTies, Project, ProjectState, Projecting, Scan, ScanState, Sort, TopN, Values,
};
pub use plan::{
    Boundedness, ExecutionCapabilities, ExpressionBinder, FilterMode, Operator, OperatorContext,
    OperatorStates, PhysicalOperator, PhysicalPlan, PhysicalRole, PrepareContext, Properties,
    ScanCursor, ScanPredicate, Schema, SourceBinding, SourceId, TableReference,
};
pub use planner::{
    LegacyReason, PhysicalPlanner, PhysicalPlannerRule, PlanAttempt, RuleMatch, SourceResolver,
    later_passes, marking_pays, plan_physical,
};
