//! Physical plans, logical-to-physical planning and operators shared by both execution backends.
//!
//! Main modules
//! - [`plan`]: physical plan IR, single canonical [`PhysicalOperator`] contract, properties,
//!   schemas, and validation.
//! - [`planner`]: extensible [`PhysicalPlanner`] / [`PhysicalPlannerRule`] covering all 27
//!   logical operators with zero legacy fallback, plus compaction policies.
//! - [`operators`]: shared physical operator descriptors and runtime states for all 26 operator
//!   families (with [`TableScan`] unifying catalog tables and abstract data sources).
//! - [`mod@scan_driver`]: backend-agnostic [`ScanDriver`], [`ColumnStats`], [`TopCutoff`], and
//!   [`ScanHandoff`] contracts for base scans and storage metadata fast paths.
//! - [`direct_exec`]: direct keyed target resolution, `EXPLAIN` plan formatting, value/row
//!   coercion helpers, and unified direct read/write execution.

#![forbid(unsafe_code)]

pub mod direct_exec;
pub mod operators;
pub mod plan;
pub mod planner;
mod register;
pub mod scan_driver;
pub use operators::aggregate_statistics;
pub use register::registries;

use brew_expr::{InputBindings, evaluate_all, evaluate_all_in_time_zone};
pub use brew_logical_planner::{Bound, BuildSide, JoinKind, NodeRef};
pub use operators::{
    Aggregate, Consistent, CrossProduct, CteScan, DependentJoin, Distinct, Dummy, Explain, Fetch,
    FetchTarget, Filter, FilterState, Filtering, GroupingSets, Insert, InsertGlobalState, Join,
    LateralFunction, Limit, LimitPercent, LimitTies, LinkJoin, MaterializedCte, Project,
    ProjectState, Projecting, RecursiveCte, ScanPredicate, ScanState, SetOp, Sort, TableFunction,
    TableScan, TableScanSource, TopN, Values, Window,
};
pub use plan::{
    Boundedness, ExecutionCapabilities, ExecutionResources, ExpressionBinder, InputOrder, Operator,
    OperatorContext, OperatorStates, PhysicalNodeId, PhysicalOperator, PhysicalOperatorVisitor,
    PhysicalPlan, PhysicalRewrite, PhysicalRole, PrepareContext, Properties, ScanCursor,
    TableReference,
};
pub use planner::{
    PhysicalPlanner, PhysicalPlannerRule, later_passes, marking_pays, plan_physical,
};
pub use scan_driver::{
    ColumnStats, PhysicalScanDriver, ScanDriver, ScanHandoff, TopCutoff, scan_driver,
};
