//! Concrete bound logical operators and the [`LogicalOperator`] trait.
//!
//! Mirrors `brew-physical-planner/src/operators/`: every relational operator lives in its own
//! module and implements [`LogicalOperator`], while plan-level infrastructure (arena, annotations,
//! validation, shape, textual round-trip) lives in [`crate::plan`].

mod aggregate;
mod chunk_scan;
mod consistent;
mod cross_product;
mod cte_scan;
mod dependent_join;
mod distinct;
mod dummy;
mod explain;
mod fetch;
mod filter;
mod grouping_sets;
mod insert;
mod join;
mod lateral_function;
mod limit;
mod limit_percent;
mod limit_ties;
mod link_join;
pub mod logical_operator;
mod materialized_cte;
mod project;
mod recursive_cte;
mod set_op;
mod sort;
mod table_fetch;
mod table_function;
mod table_scan;
mod top_n;
mod values;
mod window;

pub use logical_operator::{
    ExpressionRoot, ExpressionScope, LogicalOperator, LogicalOperatorVisitor, TableVisibility,
};

pub use aggregate::Aggregate;
pub use chunk_scan::ChunkScan;
pub use consistent::Consistent;
pub use cross_product::CrossProduct;
pub use cte_scan::CteScan;
pub use dependent_join::DependentJoin;
pub use distinct::Distinct;
pub use dummy::Dummy;
pub use explain::Explain;
pub use fetch::Fetch;
pub use filter::Filter;
pub use grouping_sets::GroupingSets;
pub use insert::Insert;
pub use insert::InsertTarget;
pub use join::Join;
pub use lateral_function::LateralFunction;
pub use limit::Limit;
pub use limit_percent::LimitPercent;
pub use limit_ties::LimitTies;
pub use link_join::LinkJoin;
pub use materialized_cte::MaterializedCte;
pub use project::Project;
pub use recursive_cte::RecursiveCte;
pub use set_op::SetOp;
pub use sort::Sort;
pub use table_fetch::TableFetch;
pub use table_function::TableFunction;
pub use table_scan::CatalogScan;
pub use table_scan::TableScan;
pub use top_n::TopN;
pub use values::Values;
pub use window::Window;
