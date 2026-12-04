//! Builtin function families awaiting migration to their dedicated implementation crates.
//!
//! Shared casts, comparisons, logic, selections, membership and sort-byte encoding live in
//! `brew-functions-common`. Consumers call that crate directly. The aliases here let the remaining
//! function families reuse those algorithms while their implementations and preparation move.
//! SQL name dispatch and family state stay here; common has no registry or family dependency.
//!
//! Rank 5 in `xtask/layers.toml`; function families are rank 4 and shared computation is rank 3.

pub use crate::scalar::advisory;
mod binning;
pub use crate::common::cast;
pub use crate::common::compare;
pub use crate::common::fallback;
pub use crate::scalar::bytes;
pub use crate::scalar::datediff;
pub use crate::scalar::datetime;
pub use crate::scalar::glob;
pub use crate::scalar::graphemes;
pub use crate::scalar::json;
mod series;
pub use crate::common::logic;
pub use crate::common::membership;
use crate::common::peel;
pub use crate::nested::pgarray;
pub use crate::scalar::maketime;
pub use crate::scalar::normalize;
pub use crate::scalar::path;
pub use crate::scalar::pgdatetime;
pub use crate::scalar::pgformat;
mod pgformattype;
pub use crate::scalar::pginput;
pub use crate::scalar::pgjson;
pub use crate::scalar::pgjsonbsubs;
pub use crate::scalar::pgjsonbuild;
pub use crate::scalar::pgjsonfuncs;
use crate::scalar::pgmath;
pub use crate::scalar::pgnormalize;
pub mod pgproc;
mod pgrange;
pub use crate::scalar::pgregexp;
mod pgseries;
pub use crate::scalar::pgstring;
pub use crate::scalar::pgunicode;
mod pgwindow;
pub mod prepare;
pub use crate::scalar::printf;
pub use crate::scalar::regexp;
pub mod scalar;
pub use crate::common::select;
use crate::common::shape;
pub use crate::scalar::similarity;
pub mod sortkey;
pub use crate::scalar::split;
pub use crate::scalar::strftime;
pub use crate::scalar::strings;
pub use crate::scalar::strptime;
pub use crate::scalar::text;
pub use crate::scalar::timebucket;
pub use crate::scalar::zoned;

pub use crate::aggregate::{
    Accumulator, EXPORTED, NOWHERE, PlaceSums, coded_run, finalize_name, finish_run, group_tally,
    holds_codes, ordered_layout, ordered_name, settle_extremes, state_constants, state_layout,
    update_general, update_runs, update_scattered, update_shared_runs, update_shared_slots,
    update_tallied, whole_answers,
};
pub use crate::common::Held;
pub use crate::scalar::random::{drawn, draws};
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
pub use logic::{Connective, combine, is_true};
pub use membership::{Members, in_set, select_in};
pub use peel::{Found, Lookup};
pub use pgrange::in_range;
pub use prepare::Recipe;
pub use scalar::{call, call_prepared, call_rows, call_values, needs_rows};
pub use select::{refine as refine_flags, selection};
pub use series::{Stepping, moment_steps};
pub use similarity::jaro_winkler;
pub use text::PG_SUBSTR;
pub use zoned::{call_in_time_zone, zoned_steps};

// Compatibility names delegate to the aggregate owner; no aggregate state is defined here.
pub use crate::aggregate::{aggregate, list_aggregate};
use crate::aggregate::{histogram, pgregression, pgvariance};
mod hash;
