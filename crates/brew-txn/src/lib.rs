//! Generic transaction coordination traits, read freshness policy ([`ViewLag`]),
//! and session transaction state machine (Layer 1).

pub mod view_lag;

pub use view_lag::{DEFAULT_VIEW_LAG, ViewLag};
