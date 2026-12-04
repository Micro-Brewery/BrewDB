//! Physical plans, operators and pipeline execution shared by both execution backends.
//!
//! Physical planning, plans, concrete operators, their state and input layouts live alongside the
//! pipeline machinery. Vectorized assembly and compiled admission, fusion and generated code remain in
//! their respective backends.
//! Shared drivers and worker leases do not require compiled code to execute node by node.
//!
//! The engine owns the database resource budgets. These modules reuse its existing pool and
//! borrowed resources, without a second runtime, relation tree or backend-specific scheduler.

#![deny(unsafe_code)]

mod compact;
mod compaction_policy;
mod dynamic;
mod execution;
mod executor;
mod expr;
mod expressions;
mod filter;
mod fused;
mod hold;
mod lambda;
pub mod legacy;
mod morsel;
mod operator;
mod operator_context;
mod ordering;
mod pages;
mod parallel;
mod physical_planner;
mod pipeline;
mod plan;
mod plan_filter;
mod plan_get;
mod plan_project;
mod pool;
mod prepared;
mod progress;
mod project;
mod properties;
mod resources;
mod root;
mod scan;
mod schema;
mod serial;
mod source;
mod state;
mod validation;
mod watch;
mod written;

#[cfg(test)]
#[path = "../tests/physical_plan.rs"]
mod physical_plan_tests;
#[cfg(test)]
#[path = "../tests/physical_planner.rs"]
mod physical_planner_tests;
#[cfg(test)]
#[path = "../tests/pipeline.rs"]
mod tests;

pub use compact::{Compaction, Copied, Gauge, compaction, compaction_registry, narrow};
pub use compaction_policy::{later_passes, marking_pays};
pub use execution::{ExecutionCapabilities, OperatorStates, PrepareContext, ScanCursor};
pub use executor::Executor;
pub use expr::{evaluate, evaluate_all, evaluate_all_in_time_zone};
pub use expressions::{InputBindings, InputExpressions};
pub use filter::{Filter, FilterState, Filtering};
pub use morsel::Morsel;
pub use operator::{Operator, PhysicalOperator};
pub use operator_context::{ExpressionBinder, OperatorContext};
pub use pages::keep_pages;
pub use parallel::{Spread, run_parallel};
pub use physical_planner::{LegacyReason, PlanAttempt, SourceResolver, plan_physical};
pub use pipeline::{Locals, Pipeline};
pub use plan::PhysicalPlan;
pub use pool::{Lease, Pool};
pub use prepared::{Prepared, Scratch};
pub use progress::{Blocked, BlockedReason, BufferId, IoToken, MemoryToken, PipelineId, Progress};
pub use project::{Project, ProjectState, Projecting};
pub use properties::{Boundedness, Properties};
pub use resources::{Budget, Execution};
pub use root::{RootPlace, RootReader, RootSink, root, root_in_order};
pub use scan::{Scan, ScanState};
pub use schema::Schema;
pub use serial::run_serial;
pub use source::{FilterMode, ScanPredicate, SourceBinding, SourceId, TableReference};
pub use state::{GlobalOperatorState, GlobalSinkState, GlobalSourceState, OperatorState};
pub use watch::{Resumed, Watched, watch_source, watch_stream};
pub use written::written;
