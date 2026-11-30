//! Builtin scalar implementations and their registration set.
#![forbid(unsafe_code)]

mod abs;
mod registration;

pub use registration::register_all;
