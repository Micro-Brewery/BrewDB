//! Dedicated window definitions and computation; partition/frame scheduling stays in the backend.
#![forbid(unsafe_code)]

mod definition;
pub mod fill;
pub mod kind;
pub mod null_treatment;
pub mod ordered;
pub mod ranking;
pub mod registration;
pub mod signature;
pub mod value;

pub use registration::{builtin_functions, register_all};
