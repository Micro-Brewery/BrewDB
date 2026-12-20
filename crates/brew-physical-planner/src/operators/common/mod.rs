//! Utilities used by multiple physical operator families.
mod buffer;
pub use buffer::Buffered;
pub(crate) mod gather;
pub mod hash;
pub(crate) mod inputs;
pub mod key;
pub(crate) mod layout;
pub(crate) mod literals;
pub(crate) mod order;
pub(crate) mod parallel;
pub(crate) mod partition;
pub(crate) mod reserved_vec;
pub(crate) mod rows;
pub(crate) mod spill_file;
pub(crate) mod ties;
use crate::OperatorStates;
use brew_expr::BoundSchema;
use brew_pipeline::GlobalSinkState;
use std::sync::Arc;

/// State for a pair whose build and probe can be bound together.
#[derive(Debug)]
pub struct BinaryStates<'q> {
    /// Consume the held input.
    pub build: Arc<dyn GlobalSinkState + 'q>,
    /// Label for the build operator's metrics.
    pub build_name: &'static str,
    /// Drive the other input after the build completes.
    pub probe: OperatorStates<'q>,
    /// Output layout of the probe stage.
    pub schema: BoundSchema,
}
