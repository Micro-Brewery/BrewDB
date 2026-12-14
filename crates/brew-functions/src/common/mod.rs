//! Shared conversions, comparisons, selections and batch helpers.
//! No SQL name registry, function-family dispatch or instance state lives here.
mod unary;

pub mod batch;
pub mod cast;
pub mod coercion;
pub mod compare;
pub mod fallback;
pub mod json;
pub mod logic;
pub mod map;
pub mod membership;
pub mod nested_text;
pub mod number;
pub mod peel;
pub mod prepare;
pub mod select;
pub mod shape;
pub mod sort_key;
pub mod temporal;
pub mod variant;

pub use cast::{
    cast, cast_in_time_zone, cast_value, cast_value_in_time_zone, percentage, plain_timestamp,
    row_count,
};
pub use compare::{
    Bound, Comparison, compare, compare_prepared, compare_values, mask_against, mask_selection,
    mask_within, order, order_with_nulls, rank_at, rank_within, refine, refine_prepared,
    select_against_rank, select_prepared, select_range,
};
pub use fallback::Kernel;
pub use logic::{Connective, combine, is_true};
pub use membership::{Members, in_set, select_in};
pub use peel::{Found, Lookup};
pub use prepare::Held;
pub use select::{refine as refine_flags, selection};

pub use unary::{checked_signed_unary, checked_unary};

mod form;

pub mod series;

pub mod hash;

pub mod arithmetic;
pub use crate::by_form;
pub mod formatting;
pub mod interval;
