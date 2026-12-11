//! Vectorized aggregation, hash tables, and grouped count/sum/distinct operators.

pub(crate) mod consistent;
pub(crate) mod cutoff;
pub(crate) mod group;
pub(crate) mod group_count;
pub(crate) mod group_distinct;
pub(crate) mod group_mixed;
pub(crate) mod group_ranged;
pub(crate) mod group_sum;
pub(crate) mod grouping_sets;
pub(crate) mod merged;
pub(crate) mod pairs;
pub(crate) mod table;
