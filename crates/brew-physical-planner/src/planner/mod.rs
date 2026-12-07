//! Logical-to-physical planning rules and physical compaction policies.

pub(crate) mod compaction_policy;
pub(crate) mod physical_planner;
pub(crate) mod plan_filter;
pub(crate) mod plan_get;
pub(crate) mod plan_project;

pub use compaction_policy::{later_passes, marking_pays};
pub use physical_planner::{
    LegacyReason, PhysicalPlanner, PhysicalPlannerRule, PlanAttempt, RuleMatch, SourceResolver,
    plan_physical,
};
