//! Builtin function families awaiting migration to their dedicated implementation crates.
//!
//! Shared casts, comparisons, logic, selections, membership and sort-byte encoding live in
//! `brew-functions-common`. Consumers call that crate directly. The aliases here let the remaining
//! function families reuse those algorithms while their implementations and preparation move.
//! SQL name dispatch and family state stay here; common has no registry or family dependency.
//!
//! Rank 4 in `xtask/layers.toml`; shared computation is rank 3.

#![forbid(unsafe_code)]

pub mod advisory;
pub mod aggregate;
mod arg_extreme;
mod binning;
mod bits;
mod bitstring;
mod bytes;
pub use brew_functions_common::cast;
mod codec;
pub use brew_functions_common::compare;
mod datediff;
mod datetime;
mod digest;
pub use brew_functions_common::fallback;
mod folds;
mod general;
mod glob;
mod graphemes;
mod hash;
mod hashing;
mod histogram;
pub mod json;
mod lists;
pub use brew_functions_common::logic;
mod lttb;
mod maketime;
mod maps;
mod math;
pub use brew_functions_common::membership;
mod normalize;
use brew_functions_common::number;
mod path;
use brew_functions_common::peel;
pub mod pgarray;
mod pgdatetime;
mod pgformat;
mod pgformattype;
pub mod pginput;
pub mod pgjson;
pub mod pgjsonbsubs;
pub mod pgjsonbuild;
mod pgjsonfuncs;
mod pgmath;
mod pgnormalize;
mod pgorderedset;
pub mod pgproc;
mod pgrange;
pub mod pgregexp;
mod pgregression;
mod pgseries;
mod pgstring;
mod pgstringagg;
mod pgunicode;
mod pgvariance;
mod pgwindow;
pub mod prepare;
mod printf;
mod quantile;
mod random;
mod regexp;
pub mod scalar;
pub use brew_functions_common::select;
mod sequence;
use brew_functions_common::shape;
mod similarity;
mod sleep;
pub use brew_functions_common::sortkey;
mod split;
mod statistics;
pub mod strftime;
mod strings;
pub mod strptime;
mod structs;
mod subscript;
mod tally;
mod text;
mod timebucket;
mod timed;
mod topk;
mod variant;
mod zoned;

pub use aggregate::{
    Accumulator, EXPORTED, NOWHERE, PlaceSums, coded_run, finalize_name, finish_run, group_tally,
    holds_codes, ordered_layout, ordered_name, settle_extremes, state_constants, state_layout,
    update_general, update_runs, update_scattered, update_shared_runs, update_shared_slots,
    update_tallied, whole_answers,
};
pub use brew_functions_common::Held;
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
pub use random::{drawn, draws, random};
pub use scalar::{call, call_prepared, call_rows, call_values, needs_rows};
pub use select::{refine as refine_flags, selection};
pub use similarity::jaro_winkler;
pub use text::PG_SUBSTR;
pub use zoned::{call_in_time_zone, zoned_steps};
