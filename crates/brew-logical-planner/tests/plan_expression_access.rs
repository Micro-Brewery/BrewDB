//! Plan adapters preserve prepared parameter tracking through the shared expression contract.

use brew_common::{LogicalType, Value};
use brew_expr::{ConstantExpr, ExprAccess};
use brew_logical_planner::Plan;

#[test]
fn validation_preserves_rebinding_but_generic_constant_reads_invalidate_it() {
    let mut plan = Plan::new();
    plan.watch_parameters();
    let slot = plan.add_parameter("$1", Value::BigInt(7));
    let parameter = plan.add_expression(ConstantExpr { value: slot }, LogicalType::BigInt);
    let literal = plan.add_constant(Value::BigInt(7));
    plan.validate().unwrap();
    let mut folded = plan.clone();
    let mut inspected = plan.clone();
    let watched = plan.take_parameters().expect("type validation does not read parameter values");
    assert_eq!(watched.slots, [(slot, "$1".to_owned())]);
    assert!(ExprAccess::same_expr(&folded, parameter, literal));
    assert!(folded.take_parameters().is_none(), "constant comparison consumes parameter values");
    assert_eq!(ExprAccess::value(&inspected, slot), &Value::BigInt(7));
    assert!(inspected.take_parameters().is_none(), "generic reads must pass through the owner");
}
