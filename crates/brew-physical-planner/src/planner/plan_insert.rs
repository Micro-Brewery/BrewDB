//! Terminal write planning for both query and in-memory inputs.
use crate::{Insert, PhysicalOperator, Schema};
use brew_common::{Error, Result};
use std::sync::Arc;

pub(super) fn plan_insert(
    op: &brew_logical_planner::Insert,
    inputs: &[usize],
) -> Result<Arc<dyn PhysicalOperator>> {
    let [input] = inputs else {
        return Err(Error::internal("missing Insert child"));
    };
    Ok(Arc::new(Insert {
        input: *input,
        target: op.target.clone(),
        output: Schema::numbered(op.output.to_vec(), op.index),
    }))
}
