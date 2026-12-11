//! Vectorized sorting, top-N, tie handling, normalized keys, and spilling runs.

pub(crate) mod blocks;
pub(crate) mod key;
pub(crate) mod normal;
pub(crate) mod percent;
pub(crate) mod places;
pub(crate) mod rows;
pub(crate) mod runs;
pub(crate) mod signed;
#[path = "sort.rs"]
pub(crate) mod ordering;
pub(crate) mod spill;
pub(crate) mod ties;
pub(crate) mod topn;
