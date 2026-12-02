//! Builtin scalar implementations, signatures and registration sets.
#![forbid(unsafe_code)]

pub mod advisory;
#[doc(hidden)]
pub mod bits;
#[doc(hidden)]
pub mod bitstring;
#[doc(hidden)]
pub mod bytes;
#[doc(hidden)]
pub mod codec;
#[doc(hidden)]
pub mod datediff;
#[doc(hidden)]
pub mod datetime;
#[doc(hidden)]
pub mod execution;
#[doc(hidden)]
pub mod family_signature;
#[doc(hidden)]
pub mod glob;
#[doc(hidden)]
pub mod graphemes;
#[doc(hidden)]
pub mod hashing;
#[doc(hidden)]
pub mod json;
#[doc(hidden)]
pub mod maketime;
#[doc(hidden)]
pub mod math;
#[doc(hidden)]
pub mod normalize;
#[doc(hidden)]
pub mod path;
#[doc(hidden)]
pub mod pgcodec;
#[doc(hidden)]
pub mod pgdatetime;
#[doc(hidden)]
pub mod pgformat;
#[doc(hidden)]
pub mod pginput;
#[doc(hidden)]
pub mod pgjson;
#[doc(hidden)]
pub mod pgjsonbsubs;
#[doc(hidden)]
pub mod pgjsonbuild;
#[doc(hidden)]
pub mod pgjsonfuncs;
#[doc(hidden)]
pub mod pgmath;
#[doc(hidden)]
pub mod pgnormalize;
#[doc(hidden)]
pub mod pgregexp;
#[doc(hidden)]
pub mod pgstring;
#[doc(hidden)]
pub mod pgunicode;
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
mod scalar;
mod sequence;
#[doc(hidden)]
pub mod series;
pub mod signature;
#[doc(hidden)]
pub mod similarity;
mod sleep;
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
pub mod timebucket;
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

use brew_functions_common::{cast, number, shape};

mod json_function;
mod temporal_function;
mod text_function;

#[doc(hidden)]
pub mod context;
mod overload;
mod pg_function;
