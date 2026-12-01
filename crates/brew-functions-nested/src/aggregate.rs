//! The aggregate capability used by a collection fold; state belongs to the aggregate owner.
use brew_common::{LogicalType, Result, Value};
use brew_vector::Vector;
use std::fmt::Debug;
/// One call per batch preserves the aggregate owner's native run/scattered loops.
pub trait ListAggregate: Debug + Send + Sync {
    fn evaluate(&self, arguments: &[&Vector], returns: &LogicalType, rows: usize)
    -> Result<Vector>;
    fn value(&self, arguments: &[Value], returns: &LogicalType) -> Result<Value>;
}
