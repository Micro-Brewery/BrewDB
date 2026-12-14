//! Builtin kernel dispatch, preparation and constant evaluation.

mod binning;
pub mod evaluation;
mod hash;
mod pg_format_type;
pub mod pg_proc;
mod pg_range;
mod pg_series;
mod pg_window;
pub mod prepare;
pub mod scalar;
mod series;
pub mod sort_key;

pub use crate::common::{cast, compare, fallback, logic, membership, select};
use crate::common::{peel, shape};
pub use crate::nested::pg_array;
use crate::scalar::pg_math;
pub use crate::scalar::{
    advisory, bytes, date_diff, date_time, glob, graphemes, json, make_time, normalize, path,
    pg_date_time, pg_format, pg_input, pg_json, pg_json_build, pg_json_functions,
    pg_jsonb_subscript, pg_normalize, pg_regexp, pg_string, pg_unicode, printf, regexp, similarity,
    split, strftime, strings, strptime, text, time_bucket, zoned,
};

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
pub use date_time::came_round;
pub use fallback::Kernel;
pub use logic::{Connective, combine, is_true};
pub use membership::{Members, in_set, select_in};
pub use peel::{Found, Lookup};
pub use pg_range::in_range;
pub use prepare::Recipe;
pub use scalar::{call, call_prepared, call_rows, call_values, needs_rows};
pub use select::{refine as refine_flags, selection};
pub use series::{Stepping, moment_steps};
pub use similarity::jaro_winkler;
pub use text::PG_SUBSTR;
pub use zoned::{call_in_time_zone, zoned_steps};

// Compatibility names delegate to the aggregate owner; no aggregate state is defined here.
pub use crate::aggregate::{aggregate, list_aggregate};
use crate::aggregate::{histogram, pg_regression, pg_variance};
