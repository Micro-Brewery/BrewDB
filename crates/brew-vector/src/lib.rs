//! In-memory columnar vector format and compressed execution forms (Layer 0).
//!
//! `brew-vector` depends exclusively on `brew-common` and is completely decoupled
//! from `brew-runtime`: `brew-vector` owns [`BufferPin`] (`unsafe trait`) and
//! [`ErasedBufferPin`], while common downstream crates (`brew-vortex` / `brew-cellar`)
//! bridge `brew_runtime::CachedBlockPin` into `Buffer::Pinned`.
//!
//! # Frozen `M0.2` Data-Plane Contracts
//! - Root constants: [`VECTOR_SIZE`] (`8192`), [`MAX_VECTOR_CHUNK_SIZE`] (`65_536`),
//!   [`FASTLANES_BLOCK_ROWS`] (`1024`), alignment constants, and [`validate_vector_chunk_size`].
//! - [`buffer`]: `unsafe trait` [`BufferPin`], ownership-erased [`ErasedBufferPin`],
//!   three-state `'static + Send + Sync` [`Buffer<T>`] (`Owned` / `Shared` / `Pinned` with
//!   cached `NonNull<T>`), [`Pod`] marker, `detach_pin()`, and single-accounting byte primitives.
//! - [`validity`]: Three-state [`Validity`] (`AllValid` / `AllInvalid` / `Mask(Bitmap)`),
//!   [`Bitmap`], and register-resident `Copy` view [`Live<'l>`].
//! - [`selection`]: Dual-representation lazy [`Selection`] (64-row word mask +
//!   on-demand `OnceLock<Vec<u32>>`).
//! - [`string_view`]: Unified 16-byte [`StringView`] (inline `<= 12B` + single-arena
//!   `u64` offset + prefix consistency validation).
//! - [`dict`]: ABA-immune [`DictIdentity`] / [`SharedDictValuesId`] cross-file code-space
//!   provenance contract and [`DictCodes`].
//! - [`data`], [`form`], [`scalar`]: Flat primitive [`Data`], 11 controlled
//!   `#[non_exhaustive]` [`Form`] variants (with explicit [`BitPackLayout`],
//!   [`FsstSymbolTable`], and single canonical representation for `StringView`/`List`/`Struct`),
//!   [`ScalarValue`] (`Eq + Hash`), and structured 16B [`Interval`].
//! - [`vector`] & [`chunk`]: Validated [`Vector`] and schema-free hot-path [`Chunk`]
//!   (Route B: `Chunk::types()` + boundary `Chunk::validate_against(&brew_common::Schema)`).

pub mod buffer;
pub mod chunk;
pub mod data;
pub mod dict;
pub mod form;
pub mod scalar;
pub mod selection;
pub mod string_view;
pub mod validity;
pub mod vector;

use brew_common::BrewError;

/// FastLanes SIMD lane block width in rows.
pub const FASTLANES_BLOCK_ROWS: usize = 1024;

/// Minimum allowed configured `vector_chunk_size` (1 FastLanes block).
pub const MIN_VECTOR_CHUNK_SIZE: usize = FASTLANES_BLOCK_ROWS;

/// Maximum allowed configured `vector_chunk_size` (64 FastLanes blocks).
pub const MAX_VECTOR_CHUNK_SIZE: usize = 65_536;

/// Default execution batch size (`8 × 1024 = 8192` rows).
///
/// Chosen to be a multiple of [`FASTLANES_BLOCK_ROWS`] while keeping fixed-width
/// columns (64 KiB), validity bitmaps (1 KiB), and 16-byte `StringView` arrays
/// (128 KiB) resident in per-core L2 cache.
pub const VECTOR_SIZE: usize = 8192;

/// Standard cache-line / SIMD alignment in bytes.
pub const CACHE_LINE_ALIGN: usize = 64;

/// Standard OS page / `O_DIRECT` alignment in bytes.
pub const PAGE_ALIGN: usize = 4096;

const _: () = assert!(VECTOR_SIZE == 8192);
const _: () = assert!(VECTOR_SIZE.is_multiple_of(FASTLANES_BLOCK_ROWS));
const _: () = assert!(MIN_VECTOR_CHUNK_SIZE <= VECTOR_SIZE && VECTOR_SIZE <= MAX_VECTOR_CHUNK_SIZE);
const _: () = assert!(CACHE_LINE_ALIGN.is_power_of_two());
const _: () = assert!(PAGE_ALIGN.is_power_of_two());

/// Validates `vector_chunk_size` (must be a multiple of [`FASTLANES_BLOCK_ROWS`] in `1024..=65536`).
pub fn validate_vector_chunk_size(size: usize) -> Result<usize, BrewError> {
    if !(MIN_VECTOR_CHUNK_SIZE..=MAX_VECTOR_CHUNK_SIZE).contains(&size)
        || !size.is_multiple_of(FASTLANES_BLOCK_ROWS)
    {
        return Err(BrewError::invalid_input(format!(
            "vector_chunk_size must be a multiple of {FASTLANES_BLOCK_ROWS} in {MIN_VECTOR_CHUNK_SIZE}..={MAX_VECTOR_CHUNK_SIZE}, got {size}"
        )));
    }
    Ok(size)
}

pub use brew_common::{Field, Schema};
pub use buffer::{Buffer, BufferPin, ErasedBufferPin, Pod};
pub use chunk::Chunk;
pub use data::{Data, ListOffsets};
pub use dict::{DictCodes, DictId, DictIdentity, SharedDictValuesId};
pub use form::{
    BitPackLayout, Form, FormKind, FsstSymbolTable, SequenceValue, fastlanes_u64_lane_and_step,
    pack_fastlanes_1024_block, rle_run_index_for_row, unpack_bit_packed_row,
};
pub use scalar::{Interval, ScalarValue};
pub use selection::Selection;
pub use string_view::StringView;
pub use validity::{Bitmap, Live, LiveValidIter, Validity};
pub use vector::Vector;
