//! Builtin function families awaiting migration to their dedicated implementation crates.
//!
//! Shared casts, comparisons, logic, selections, membership and sort-byte encoding live in
//! `brew-functions-common`. Consumers call that crate directly. The aliases here let the remaining
//! function families reuse those algorithms while their implementations and preparation move.
//! SQL name dispatch and family state stay here; common has no registry or family dependency.
//!
//! Rank 4 in `xtask/layers.toml`; shared computation is rank 3.

#![forbid(unsafe_code)]

pub use brew_functions_scalar::advisory;
pub mod aggregate;
mod arg_extreme;
mod binning;
pub use brew_functions_common::cast;
pub use brew_functions_common::compare;
pub use brew_functions_scalar::bytes;
pub use brew_functions_scalar::datediff;
pub use brew_functions_scalar::datetime;
mod digest;
pub use brew_functions_common::fallback;
mod bitstring;
mod folds;
mod general;
pub use brew_functions_scalar::glob;
pub use brew_functions_scalar::graphemes;
mod hash;
mod histogram;
pub use brew_functions_scalar::json;
mod lists;
pub use brew_functions_common::logic;
mod lttb;
pub use brew_functions_scalar::maketime;
mod maps;
pub use brew_functions_common::membership;
use brew_functions_common::number;
use brew_functions_common::peel;
pub use brew_functions_scalar::normalize;
pub use brew_functions_scalar::path;
pub mod pgarray;
pub use brew_functions_scalar::pgdatetime;
pub use brew_functions_scalar::pgformat;
mod pgformattype;
pub use brew_functions_scalar::pginput;
pub use brew_functions_scalar::pgjson;
pub use brew_functions_scalar::pgjsonbsubs;
pub use brew_functions_scalar::pgjsonbuild;
pub use brew_functions_scalar::pgjsonfuncs;
use brew_functions_scalar::pgmath;
pub use brew_functions_scalar::pgnormalize;
mod pgorderedset;
pub mod pgproc;
mod pgrange;
pub use brew_functions_scalar::pgregexp;
mod pgregression;
mod pgseries;
pub use brew_functions_scalar::pgstring;
mod pgstringagg;
pub use brew_functions_scalar::pgunicode;
mod pgvariance;
mod pgwindow;
pub mod prepare;
pub use brew_functions_scalar::printf;
mod quantile;
mod random;
pub use brew_functions_scalar::regexp;
pub mod scalar;
pub use brew_functions_common::select;
use brew_functions_common::shape;
pub use brew_functions_scalar::similarity;
pub mod sortkey;
pub use brew_functions_scalar::split;
mod statistics;
pub use brew_functions_scalar::strftime;
pub use brew_functions_scalar::strings;
pub use brew_functions_scalar::strptime;
mod structs;
mod subscript;
mod tally;
pub use brew_functions_scalar::text;
pub use brew_functions_scalar::timebucket;
mod timed;
mod topk;
mod variant;
pub use brew_functions_scalar::zoned;

pub use aggregate::{
    Accumulator, EXPORTED, NOWHERE, PlaceSums, coded_run, finalize_name, finish_run, group_tally,
    holds_codes, ordered_layout, ordered_name, settle_extremes, state_constants, state_layout,
    update_general, update_runs, update_scattered, update_shared_runs, update_shared_slots,
    update_tallied, whole_answers,
};
pub use brew_functions_common::Held;
pub use brew_functions_scalar::random::{drawn, draws};
pub use cast::{
    cast_in_time_zone, cast_value, cast_value_in_time_zone, percentage, plain_timestamp, row_count,
};
pub use compare::{
    Bound, Comparison, compare_prepared, compare_values, mask_against, mask_selection, mask_within,
    order, order_with_nulls, rank_at, rank_within, refine, refine_prepared, select_against_rank,
    select_prepared, select_range,
};
pub use datetime::came_round;
pub use fallback::Kernel;
pub use lists::{Stepping, moment_steps};
pub use logic::{Connective, combine, is_true};
pub use membership::{Members, in_set, select_in};
pub use peel::{Found, Lookup};
pub use pgrange::in_range;
pub use prepare::Recipe;
pub use scalar::{call, call_prepared, call_rows, call_values, needs_rows};
pub use select::{refine as refine_flags, selection};
pub use similarity::jaro_winkler;
pub use text::PG_SUBSTR;
pub use zoned::{call_in_time_zone, zoned_steps};
