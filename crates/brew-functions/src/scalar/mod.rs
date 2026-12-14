//! Builtin scalar implementations, signatures and registration sets.
pub mod advisory;
mod binning;
#[doc(hidden)]
pub mod bit_string;
#[doc(hidden)]
pub mod bits;
#[doc(hidden)]
pub mod bytes;
#[doc(hidden)]
pub mod codec;
#[doc(hidden)]
pub mod date_diff;
#[doc(hidden)]
pub mod date_time;
pub mod dispatch;
pub mod evaluation;
#[doc(hidden)]
pub mod execution;
#[doc(hidden)]
pub mod family_signature;
#[path = "scalar.rs"]
mod functions;
#[doc(hidden)]
pub mod glob;
#[doc(hidden)]
pub mod graphemes;
#[doc(hidden)]
pub mod hashing;
#[doc(hidden)]
pub mod json;
#[doc(hidden)]
pub mod make_time;
#[doc(hidden)]
pub mod math;
#[doc(hidden)]
pub mod normalize;
#[doc(hidden)]
pub mod path;
#[doc(hidden)]
pub mod pg_codec;
#[doc(hidden)]
pub mod pg_date_time;
#[doc(hidden)]
pub mod pg_format;
mod pg_format_type;
#[doc(hidden)]
pub mod pg_input;
#[doc(hidden)]
pub mod pg_json;
#[doc(hidden)]
pub mod pg_json_build;
#[doc(hidden)]
pub mod pg_json_functions;
#[doc(hidden)]
pub mod pg_jsonb_subscript;
#[doc(hidden)]
pub mod pg_math;
#[doc(hidden)]
pub mod pg_normalize;
pub mod pg_proc;
#[doc(hidden)]
pub mod pg_regexp;
mod pg_series;
#[doc(hidden)]
pub mod pg_string;
#[doc(hidden)]
pub mod pg_unicode;
#[doc(hidden)]
pub mod prepare;
#[doc(hidden)]
pub mod printf;
pub mod properties;
#[doc(hidden)]
pub mod random;
#[doc(hidden)]
pub mod regexp;
mod registration;
pub mod return_type;
mod sequence;
#[doc(hidden)]
pub mod series;
pub mod signature;
#[doc(hidden)]
pub mod similarity;
mod sleep;
mod sort_key;
#[doc(hidden)]
pub mod split;
#[doc(hidden)]
pub mod strftime;
#[doc(hidden)]
pub mod string;
#[doc(hidden)]
pub mod strings;
#[doc(hidden)]
pub mod strptime;
#[doc(hidden)]
pub mod temporal;
#[doc(hidden)]
pub mod text;
#[doc(hidden)]
pub mod time_bucket;
#[doc(hidden)]
pub mod zoned;

#[doc(hidden)]
pub use execution as compat;
pub use registration::{context_functions, register_all, register_with_text};

#[cfg(test)]
mod abs;

pub use brew_expr::function::Written;

#[cfg(test)]
mod context_tests;

use crate::common::{cast, number, shape};

mod json_function;
mod temporal_function;
mod text_function;

#[doc(hidden)]
pub mod context;
mod overload;
mod pg_function;
