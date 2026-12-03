//! Built-in nodes implementing the same contract available to extensions.

mod filter;
mod project;
mod scan;

pub use filter::Filter;
pub use project::Project;
pub use scan::Scan;

use crate::{
    Boundedness, FilterMode, InputBindings, OperatorContext, PhysicalNode, PhysicalOperator,
    Properties, Schema,
};
use brew_common::{Error, LogicalType, Result};
use brew_expr::ExprRef;
use std::sync::Arc;

fn single_input(inputs: &[usize]) -> Result<usize> {
    match inputs {
        [input] => Ok(*input),
        _ => Err(Error::internal("physical unary operator requires one input")),
    }
}
