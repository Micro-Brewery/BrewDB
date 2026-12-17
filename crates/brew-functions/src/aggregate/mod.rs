//! Aggregate definitions, inline state, state export and native batch computation.
#[path = "aggregate.rs"]
pub mod functions;
pub use functions as aggregate;
mod arg_extreme;
mod bit_string;
mod digest;
mod general;
mod hash;
#[doc(hidden)]
pub mod histogram;
#[doc(hidden)]
pub mod list_aggregate;
mod lttb;
mod pg_ordered_set;
#[doc(hidden)]
pub mod pg_regression;
mod pg_string_agg;
#[doc(hidden)]
pub mod pg_variance;
mod quantile;
mod statistics;
mod tally;
mod timed;
mod top_k;

pub use aggregate::{
    Accumulator, EXPORTED, NOWHERE, PlaceSums, coded_run, finalize_name, finish_run, group_tally,
    holds_codes, integer_result_vector, ordered_layout, ordered_name, settle_extremes,
    state_constants, state_layout, update_general, update_runs, update_scattered,
    update_shared_runs, update_shared_slots, update_tallied, whole_answers,
};

pub mod signature;

mod definition;
pub mod registration;
pub use registration::{builtin_functions, register_all};
