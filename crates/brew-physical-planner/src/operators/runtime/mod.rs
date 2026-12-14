//! Shared per-execution algorithms and data structures.
pub mod cutoff;
pub(super) mod distinct;
pub mod key;
mod merged;
mod normal;
pub(super) mod ordering;
pub mod parallel;
pub mod rows;
mod runs;
mod ties;
pub(super) mod topn;
pub(super) mod window;
