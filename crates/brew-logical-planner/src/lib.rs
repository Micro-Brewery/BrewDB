//! Bound logical plans, SQL binding, and logical query optimization.
//!
//! Rank 5 in the layer rule. See `xtask/layers.toml` and `docs/specs/18-package-layout.md`.
//!
//! This crate separates logical planning into three explicit layers:
//! - [`plan`]: immutable bound logical plan IR, operators, traits, validation, and textual round-trip.
//! - [`bind`]: SQL name, type, overload, and subquery binding from parsed ASTs into bound plans.
//! - [`optimizer`]: fixed-sequence logical rewrite passes, cardinality estimation, and join ordering.

#![forbid(unsafe_code)]

pub mod bind;
pub mod optimizer;
pub mod plan;

pub use plan::*;
