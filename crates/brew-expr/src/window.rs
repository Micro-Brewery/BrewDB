//! The dedicated window execution contract.

use brew_common::{Result, Value};
use brew_vector::Vector;
use std::fmt::Debug;

/// Dedicated window implementation over a caller-selected local frame.
pub trait WindowFunction: Debug + Send + Sync {
    fn evaluate_frame(&self, arguments: &[&Vector], start: usize, end: usize) -> Result<Value>;
}
