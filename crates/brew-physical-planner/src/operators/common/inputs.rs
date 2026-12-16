//! Layout validation shared by binary operators.
use brew_common::{Error, Result};
use brew_expr::BoundSchema;
use brew_logical_planner::JoinKind;
pub(crate) fn pair_inputs(inputs: &[usize], name: &str) -> Result<[usize; 2]> {
    let [left, right] = *inputs else {
        return Err(Error::internal(format!("physical {name} requires exactly two inputs")));
    };
    Ok([left, right])
}

pub(crate) fn join_output(kind: JoinKind, left: &BoundSchema, right: &BoundSchema) -> BoundSchema {
    if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
        left.clone()
    } else {
        BoundSchema::concat(left, right)
    }
}
