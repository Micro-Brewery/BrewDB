//! Shared metric instruments and sampling for a single engine.
mod histogram;
pub use histogram::{Histogram, HistogramSnapshot};
