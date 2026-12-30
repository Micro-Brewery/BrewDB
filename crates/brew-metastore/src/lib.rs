//! Object-native metastore protocol (Layer 1).
//!
//! Payload-opaque Head Log, Store Contract C1-C9, lease fencing ([`LeaseGeneration`]),
//! 20-digit Head Log key formatting ([`CommitNumberExt`]), and incremental checkpoint
//! pack container with zero external metadata DBs.

pub mod id;

pub use id::{CommitNumberExt, LeaseGeneration};
