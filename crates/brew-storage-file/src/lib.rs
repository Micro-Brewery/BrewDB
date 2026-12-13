//! File storage and table functions registered by the embedding application.
#![forbid(unsafe_code)]

pub mod functions;
pub mod scan;
pub use functions::register_builtins;

mod write;
