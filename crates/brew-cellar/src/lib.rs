//! Object-native Cellar table storage engine (Layer 2).
//!
//! Independent of SQL parsing, planning, catalog, and heavy external format crates.
//! Owns Cellar-specific IDs ([`WriteId`], [`FileSeq`]), per-table/multi-table read views
//! ([`TableReadView`], [`ReadView`], [`Visibility`], [`DeleteKind`], [`CommitPinGuard`]),
//! DV-aware [`CellarFileStats`], and the `CachedBlockPin -> BufferPin` bridge.

pub mod buffer_bridge;
pub mod id;
pub mod read_view;
pub mod stats;

pub use buffer_bridge::{CachedBlockBufferPin, cached_pin_to_erased};
pub use id::{FileSeq, WriteId};
pub use read_view::{
    CommitPinGuard, DEFAULT_HEAD_CONFIRM_TIMEOUT, DEFAULT_RETENTION_WINDOW, DeleteEvent,
    DeleteKind, ManualClock, MonotonicClock, MonotonicInstant, OverlayDecision, OverlayVisibility,
    RangeVisibility, ReadView, SeqWatermark, SystemMonotonicClock, TableReadView, Visibility,
};
pub use stats::CellarFileStats;
