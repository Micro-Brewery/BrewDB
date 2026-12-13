//! Owned Arrow arrays, schemas and record batches for columnar result exchange.
//!
//! This crate depends on BrewDB's value and vector layouts. The query engine can export
//! results without installing any file format readers or writers.
//!
//! [`RecordBatch`] converts a chunk into arrays with an explicit schema. Fixed-width
//! buffers and validity bitmaps are copied so the caller can keep a batch after the
//! original chunk is gone. Strings are repacked as Arrow offsets and contiguous bytes.
//! [`DataType::format`] produces the Arrow C data interface format string.

#![forbid(unsafe_code)]

mod array;
mod batch;
mod types;

pub use array::Array;
pub use batch::RecordBatch;
pub use types::{DataType, Field, Schema, TimeUnit};
