//! Vectorized hash joins, link joins, sideways information passing, lateral and recursive operators.

pub(crate) mod extents;
pub(crate) mod gather;
#[path = "join.rs"]
pub(crate) mod hash_join;
pub(crate) mod lateral;
pub(crate) mod linkjoin;
pub(crate) mod lookup;
pub(crate) mod recursive;
pub(crate) mod siblings;
pub(crate) mod side;
pub(crate) mod sideways;
