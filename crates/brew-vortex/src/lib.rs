//! Self-developed Vortex columnar file codec and Reader/Writer (Layer 1).
//!
//! Zero heavy third-party format dependencies (`arrow`/`parquet`/`csv`).
//! Bridges `brew_runtime::CachedBlockPin` into `brew_vector::BufferPin` / `ErasedBufferPin`
//! and owns physical [`VortexFileStats`].

pub mod buffer_bridge;
pub mod stats;

pub use buffer_bridge::{CachedBlockBufferPin, cached_pin_to_erased};
pub use stats::VortexFileStats;
