//! SQL comparisons, boolean logic, membership and row selection over vectors.

pub mod compare;
pub mod logic;
pub mod membership;
pub mod peel;
pub mod prepare;
pub mod select;
pub use compare::{
    Bound, Comparison, compare, compare_prepared, compare_values, mask_against, mask_selection,
    mask_within, order, order_with_nulls, rank_at, rank_within, refine, refine_prepared,
    select_against_rank, select_prepared, select_range,
};
pub use logic::{Connective, combine, is_true};
pub use membership::{Members, in_set, select_in};
pub use peel::{Found, Lookup};
pub use prepare::Held;
pub use select::{refine as refine_flags, selection};
