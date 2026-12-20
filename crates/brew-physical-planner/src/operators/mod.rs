//! Physical operators and their per-query execution state.
//! Each node has one defining module. Only reusable primitives live in common.
pub mod common;
pub use common::Buffered;

pub(crate) mod aggregate;
pub(crate) mod consistent;
pub(crate) mod cross_product;
pub(crate) mod cte_scan;
pub(crate) mod dependent_join;
pub(crate) mod distinct;
pub(crate) mod dummy;
#[cfg(test)]
pub(crate) mod exchange;
pub mod explain;
pub(crate) mod fetch;
pub(crate) mod filter;
pub(crate) mod grouping_sets;
pub mod insert;
pub use insert::{Insert, InsertGlobalState};
pub mod join;
pub(crate) mod lateral_function;
pub(crate) mod limit;
pub(crate) mod limit_percent;
pub(crate) mod limit_ties;
pub mod link_join;
pub(crate) mod materialized_cte;
pub(crate) mod project;
pub(crate) mod recursive_cte;
pub(crate) mod set_op;
pub(crate) mod sort;
pub mod table_scan;
pub mod top_n;
pub(crate) mod values;
pub(crate) mod window;

pub use aggregate::statistics as aggregate_statistics;
pub use aggregate::{Aggregate, AggregateBound};
pub use consistent::{Consistent, ReductionInput, ReductionPlan};
pub use cross_product::CrossProduct;
pub use cte_scan::CteScan;
pub use dependent_join::DependentJoin;
pub use distinct::Distinct;
pub use dummy::Dummy;
pub use explain::Explain;
pub use fetch::{CatalogRows, Fetch, FetchTarget};
pub use filter::{Filter, FilterState, Filtering};
pub use grouping_sets::GroupingSets;
pub use join::Join;
pub use lateral_function::LateralFunction;
pub use limit::Limit;
pub use limit_percent::LimitPercent;
pub use limit_ties::LimitTies;
pub use link_join::LinkJoin;
pub use materialized_cte::MaterializedCte;
pub use project::{Project, ProjectState, Projecting};
pub use recursive_cte::{IterationDriver, RecursiveCte};
pub use set_op::SetOp;
pub use sort::Sort;
pub use table_scan::{
    ScanArguments, ScanPredicate, ScanState, TableFunction, TableScan, TableScanSource,
    stored_column, whole_table,
};
pub use top_n::TopN;
pub use values::Values;
pub use window::Window;
