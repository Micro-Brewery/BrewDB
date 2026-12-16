//! Logical-to-physical planning rules and physical compaction policies.

mod read_set;
pub use read_set::{ReadPurpose, plan_reads};

pub(crate) mod compaction_policy;
pub(crate) mod physical_planner;
pub(crate) mod plan_aggregate;
pub(crate) mod plan_cte;
pub(crate) mod plan_distinct;
pub(crate) mod plan_dummy;
pub(crate) mod plan_explain;
pub(crate) mod plan_fetch;
pub(crate) mod plan_filter;
pub(crate) mod plan_insert;
pub(crate) mod plan_join;
pub(crate) mod plan_limit;
pub(crate) mod plan_project;
pub(crate) mod plan_set_op;
pub(crate) mod plan_sort;
pub(crate) mod plan_table_function;
pub(crate) mod plan_table_scan;
pub(crate) mod plan_values;
pub(crate) mod plan_window;

pub use compaction_policy::{later_passes, marking_pays};
pub use physical_planner::{PhysicalPlanner, PhysicalPlannerRule, plan_physical};
