//! External file format readers/writers and Arrow memory exchange boundary (Layer 3).
//!
//! Sole crate permitted to depend on heavy external format ecosystems (`parquet`, `csv`, `arrow`).
//! Owns [`FileFormat`], [`FileSource`], and [`ExternalFileStats`].

pub mod format;

pub use format::{ExternalFileStats, FileFormat, FileSource};
