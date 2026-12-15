//! Physical plans, logical-to-physical planning, shared physical operators, and physical
//! expression evaluation shared by both execution backends.
//!
//! Organized into six explicit layers:
//! - [`plan`]: physical plan IR, single canonical [`PhysicalOperator`] contract, properties,
//!   schemas, and validation.
//! - [`planner`]: extensible [`PhysicalPlanner`] / [`PhysicalPlannerRule`] covering all 27
//!   logical operators with zero legacy fallback, plus compaction policies.
//! - [`operators`]: shared physical operator descriptors and runtime states for all 26 operator
//!   families (with [`TableScan`] unifying catalog tables and abstract data sources).
//! - [`expr`]: compiled physical expressions, ordering, fusion, and vectorized evaluation.
//! - [`scan_driver`]: backend-agnostic [`ScanDriver`], [`ColumnStats`], [`TopCutoff`], and
//!   [`ScanHandoff`] contracts for base scans and storage metadata fast paths.
//! - [`direct_exec`]: direct keyed target resolution, `EXPLAIN` plan formatting, value/row
//!   coercion helpers, and unified direct read/write execution.

#![forbid(unsafe_code)]

pub mod direct_exec;
pub mod expr;
pub mod operators;
pub mod plan;
pub mod planner;
mod register;
pub mod scan_driver;
pub use register::registries;

#[cfg(test)]
#[path = "../tests/physical_plan.rs"]
mod physical_plan_tests;
#[cfg(test)]
#[path = "../tests/physical_planner.rs"]
mod physical_planner_tests;

pub use brew_logical_planner::{Bound, BuildSide, JoinKind, NodeRef};
pub use expr::{
    InputBindings, InputExpressions, Prepared, Scratch, evaluate, evaluate_all,
    evaluate_all_in_time_zone, written,
};
pub use operators::{
    Aggregate, Consistent, CrossProduct, CteScan, DependentJoin, Distinct, Dummy, Explain, Fetch,
    FetchTarget, Filter, FilterState, Filtering, GroupingSets, Insert, InsertGlobalState, Join,
    LateralFunction, Limit, LimitPercent, LimitTies, LinkJoin, MaterializedCte, Project,
    ProjectState, Projecting, RecursiveCte, ScanPredicate, ScanState, SetOp, Sort, TableFunction,
    TableScan, TableScanSource, TopN, Values, Window,
};
pub use plan::{
    Boundedness, ExecutionCapabilities, ExecutionResources, ExpressionBinder, InputOrder, Operator,
    OperatorContext, OperatorStates, PhysicalOperator, PhysicalOperatorVisitor, PhysicalPlan,
    PhysicalRole, PrepareContext, Properties, ScanCursor, Schema, TableReference,
};
pub use planner::{
    PhysicalPlanner, PhysicalPlannerRule, later_passes, marking_pays, plan_physical,
};
pub use scan_driver::{ColumnStats, ScanDriver, ScanHandoff, TopCutoff};
