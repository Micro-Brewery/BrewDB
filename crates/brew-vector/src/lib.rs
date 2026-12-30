//! In-memory columnar vector format and compressed execution forms (Layer 0).
//!
//! Strictly zero-dependency on `brew-runtime`: `brew-vector` owns [`BufferPin`] and
//! [`ErasedBufferPin`], while common downstream crates (`brew-vortex` / `brew-cellar`)
//! bridge `brew_runtime::CachedBlockPin` into `Buffer::Pinned`.

pub mod buffer_pin;
pub mod constants;

pub use buffer_pin::{BufferPin, ErasedBufferPin};
pub use constants::{
    FASTLANES_BLOCK_ROWS, MAX_VECTOR_CHUNK_SIZE, MIN_VECTOR_CHUNK_SIZE, VECTOR_SIZE,
    validate_vector_chunk_size,
};
