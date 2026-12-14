//! Shared per-execution algorithms and data structures.
pub(crate) mod aggregate;
pub mod join;
pub use aggregate::table::{Across, hash};
pub(crate) mod blocks;
pub mod cutoff;
pub(super) mod distinct;
pub mod key;
mod merged;
mod normal;
pub(super) mod ordering;
pub(crate) mod parallel;
pub(crate) mod places;
pub(crate) mod rows;
mod runs;
pub(crate) mod signed;
pub(crate) mod spill;
mod ties;
pub(super) mod topn;
pub(super) mod window;

pub mod explain;
pub(crate) mod jsonwalk;
pub(crate) mod lateral;
pub(crate) mod recursive;
pub(crate) mod unnest;
