//! In-memory columnar vector format and compressed execution forms (Layer 0).
//!
//! Strictly zero-dependency on `brew-runtime`: `brew-vector` owns [`BufferPin`] and
//! [`ErasedBufferPin`], while common downstream crates (`brew-vortex` / `brew-cellar`)
//! bridge `brew_runtime::CachedBlockPin` into `Buffer::Pinned`.
//!
//! Pure logical [`Field`] and [`Schema`] metadata are owned by `brew-common` and
//! re-exported here for convenience.

pub mod buffer;
pub mod buffer_pin;
pub mod constants;
pub mod selection;
pub mod string_view;
pub mod validity;

pub use brew_common::{Field, Schema};
pub use buffer::{Buffer, Pod};
pub use buffer_pin::{BufferPin, ErasedBufferPin};
pub use constants::{
    CACHE_LINE_ALIGN, FASTLANES_BLOCK_ROWS, MAX_VECTOR_CHUNK_SIZE, MIN_VECTOR_CHUNK_SIZE,
    PAGE_ALIGN, VECTOR_SIZE, validate_vector_chunk_size,
};
pub use selection::Selection;
pub use string_view::StringView;
pub use validity::{Bitmap, Live, LiveValidIter, Validity};
