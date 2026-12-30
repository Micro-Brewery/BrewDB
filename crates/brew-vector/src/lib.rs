//! In-memory columnar vector format and compressed execution forms (Layer 0).
//!
//! `brew-vector` depends exclusively on `brew-common` and is completely decoupled
//! from `brew-runtime`: `brew-vector` owns [`BufferPin`] (`unsafe trait`) and
//! [`ErasedBufferPin`], while common downstream crates (`brew-vortex` / `brew-cellar`)
//! bridge `brew_runtime::CachedBlockPin` into `Buffer::Pinned`.
//!
//! # Frozen `M0.2` Data-Plane Contracts
//! - [`constants`]: [`VECTOR_SIZE`] (`8192`), [`MAX_VECTOR_CHUNK_SIZE`] (`65_536`),
//!   [`FASTLANES_BLOCK_ROWS`] (`1024`), alignment constants, and [`validate_vector_chunk_size`].
//! - [`buffer_pin`] & [`buffer`]: `unsafe trait` [`BufferPin`], ownership-erased
//!   [`ErasedBufferPin`], three-state `'static + Send + Sync` [`Buffer<T>`] (`Owned` /
//!   `Shared` / `Pinned` with cached `NonNull<T>`), [`Pod`] marker, `detach_pin()`, and
//!   single-accounting byte primitives.
//! - [`validity`]: Three-state [`Validity`] (`AllValid` / `AllInvalid` / `Mask(Bitmap)`),
//!   [`Bitmap`], and register-resident `Copy` view [`Live<'l>`].
//! - [`selection`]: Dual-representation lazy [`Selection`] (64-row word mask +
//!   on-demand `OnceLock<Vec<u32>>`).
//! - [`string_view`]: Unified 16-byte [`StringView`] (inline `<= 12B` + single-arena
//!   `u64` offset + prefix consistency validation).
//! - [`dict`]: ABA-immune [`DictIdentity`] / [`SharedDictValuesId`] cross-file code-space
//!   provenance contract and [`DictCodes`].
//! - [`data`], [`form`], [`scalar`], [`fsst`]: Flat primitive [`Data`], 11 controlled
//!   `#[non_exhaustive]` [`Form`] variants (with explicit [`BitPackLayout`] and single
//!   canonical representation for `StringView`/`List`/`Struct`), [`ScalarValue`] (`Eq + Hash`),
//!   structured [`Interval`], and [`FsstSymbolTable`].
//! - [`vector`] & [`chunk`]: Validated [`Vector`] and schema-free hot-path [`Chunk`]
//!   (Route B: `Chunk::types()` + boundary `Chunk::validate_against(&brew_common::Schema)`).

pub mod buffer;
pub mod buffer_pin;
pub mod chunk;
pub mod constants;
pub mod data;
pub mod dict;
pub mod form;
pub mod fsst;
pub mod scalar;
pub mod selection;
pub mod string_view;
pub mod validity;
pub mod vector;

pub use brew_common::{Field, Schema};
pub use buffer::{Buffer, Pod};
pub use buffer_pin::{BufferPin, ErasedBufferPin};
pub use chunk::Chunk;
pub use constants::{
    CACHE_LINE_ALIGN, FASTLANES_BLOCK_ROWS, MAX_VECTOR_CHUNK_SIZE, MIN_VECTOR_CHUNK_SIZE,
    PAGE_ALIGN, VECTOR_SIZE, validate_vector_chunk_size,
};
pub use data::{Data, ListOffsets};
pub use dict::{DictCodes, DictIdentity, SharedDictValuesId};
pub use form::{
    BitPackLayout, Form, FormKind, SequenceValue, fastlanes_u64_lane_and_step,
    pack_fastlanes_1024_block, rle_run_index_for_row, unpack_bit_packed_row,
};
pub use fsst::FsstSymbolTable;
pub use scalar::{Interval, ScalarValue};
pub use selection::Selection;
pub use string_view::StringView;
pub use validity::{Bitmap, Live, LiveValidIter, Validity};
pub use vector::Vector;
