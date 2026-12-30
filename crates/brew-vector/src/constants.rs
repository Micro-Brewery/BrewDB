//! Core vector batch-size constants and validation owned by `brew-vector`.

use brew_common::BrewError;

/// FastLanes SIMD lane block width in rows.
pub const FASTLANES_BLOCK_ROWS: usize = 1024;

/// Minimum allowed configured `vector_chunk_size` (1 FastLanes block).
pub const MIN_VECTOR_CHUNK_SIZE: usize = FASTLANES_BLOCK_ROWS;

/// Maximum allowed configured `vector_chunk_size` (64 FastLanes blocks).
pub const MAX_VECTOR_CHUNK_SIZE: usize = 65_536;

/// Default execution batch size (`8 × 1024 = 8192` rows).
pub const VECTOR_SIZE: usize = 8192;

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
