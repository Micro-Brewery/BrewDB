//! Collection and nested-type definitions and their batch computations.
#![forbid(unsafe_code)]
#[doc(hidden)]
pub mod folds;
#[doc(hidden)]
pub mod lists;
#[doc(hidden)]
pub mod maps;
#[doc(hidden)]
pub mod structs;
#[doc(hidden)]
pub mod subscript;
#[doc(hidden)]
pub mod variant;

pub mod signature;

pub mod aggregate;
#[doc(hidden)]
pub mod batch;
mod definition;
mod registration;
pub use registration::{TextOverload, register_all, register_with, takes_text_overload};

mod pg_function;
#[doc(hidden)]
pub mod pgarray;

pub mod lambda;

pub mod map_signature;

#[cfg(test)]
mod contract_tests;
