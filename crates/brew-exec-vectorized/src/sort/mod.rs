//! Vectorized sorting, top-N, tie handling, normalized keys, and spilling runs.

pub(crate) mod blocks;
pub(crate) mod places;
pub(crate) mod signed;
pub(crate) mod spill;
