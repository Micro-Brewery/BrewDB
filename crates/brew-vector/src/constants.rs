//! Core vector batch-size and alignment constants owned by `brew-vector`.
//!
//! Aligned with `docs/zh/design/vector-engine.md` §1.3 and §2.2.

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
