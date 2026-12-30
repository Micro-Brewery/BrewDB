//! BrewTap V1 wire codec and feature-gated client SDK (Layer 4).
//!
//! Default features compile only the protocol codec; `brew-server` must never
//! enable the `client` feature.

/// Protocol codec module (always compiled).
pub mod codec {}

/// Rust client connection SDK (compiled only when feature `client` is enabled).
#[cfg(feature = "client")]
pub mod client {}
