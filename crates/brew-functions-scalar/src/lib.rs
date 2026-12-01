//! Builtin scalar implementations, signatures and registration sets.
#![forbid(unsafe_code)]

#[doc(hidden)]
pub mod bits;
#[doc(hidden)]
pub mod bitstring;
#[doc(hidden)]
pub mod codec;
#[doc(hidden)]
pub mod execution;
#[doc(hidden)]
pub mod hashing;
#[doc(hidden)]
pub mod math;
#[doc(hidden)]
pub mod pgcodec;
#[doc(hidden)]
pub mod pgmath;
mod registration;
mod scalar;
pub mod signature;

#[doc(hidden)]
pub use execution as compat;
pub use registration::register_all;

#[cfg(test)]
mod abs;

pub use brew_expr::Written;
