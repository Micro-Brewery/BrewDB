//! Bound logical plans, logical operators, SQL binding, and logical query optimization.
//!
//! Rank 5 in the layer rule. See `xtask/layers.toml` and `docs/specs/18-package-layout.md`.
//!
//! This crate separates logical planning into explicit modules:
//! - [`operators`]: [`LogicalOperator`] trait and all 27 concrete bound logical operators.
//! - [`plan`]: immutable bound logical plan IR, arena, annotations, validation, and textual round-trip.
//! - [`bind`]: SQL name, type, overload, and subquery binding from parsed ASTs into bound plans.
//! - [`optimizer`]: fixed-sequence logical rewrite passes, cardinality estimation, and join ordering.
//! - [`explain`]: `EXPLAIN` options, formatting contract, BrewDB and PostgreSQL plan renderers.
//! - [`direct`]: AST shape recognition for direct keyed execution fast paths.

#![forbid(unsafe_code)]

pub mod bind;
pub mod direct;
pub mod explain;
pub mod operators;
pub mod optimizer;
pub mod plan;
pub mod planner;

pub use bind::{BindContext, StatementBinder, StatementContext};
pub use explain::{
    BrewExplainFormatter, ExplainColumns, ExplainFormatter, ExplainInput, ExplainOutput,
    ExplainRun, PgExplainFormatter, TableColumns, format_explain,
};
pub use optimizer::pass::Context as OptimizeContext;
pub use plan::*;
pub use planner::LogicalPlanner;

/// Configuration owned by this module.
pub mod config;
