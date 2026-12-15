//! Layout validation shared by binary operators.
use crate::Schema;
use brew_common::{Error, Result};
use brew_logical_planner::JoinKind;
pub(crate) fn pair_inputs(inputs: &[usize], name: &str) -> Result<[usize; 2]> {
    let [left, right] = *inputs else {
        return Err(Error::internal(format!("physical {name} requires exactly two inputs")));
    };
    Ok([left, right])
}

pub(crate) fn join_output(kind: JoinKind, left: &Schema, right: &Schema) -> Schema {
    if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
        left.clone()
    } else {
        Schema::concat(left, right)
    }
}
