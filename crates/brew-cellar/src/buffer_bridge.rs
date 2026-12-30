//! Re-exports the zero-copy `CachedBlockPin -> BufferPin` bridge from `brew-vortex`
//! for Cellar block reads (`.vortex`, PK LSM-SST, Deletion Vectors, and Blobs).

pub use brew_vortex::{CachedBlockBufferPin, cached_pin_to_erased};
