//! Vectorized scans, buffering, streaming operators, unnest, set operations, and window functions.

pub(crate) mod buffer;
pub(crate) mod contents;
pub(crate) mod fetch;
pub(crate) mod jsonwalk;
pub(crate) mod setop;
pub(crate) mod source;
pub(crate) mod stream;
pub(crate) mod system;
pub(crate) mod unnest;
pub(crate) mod window;
