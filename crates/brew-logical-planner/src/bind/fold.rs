//! PostgreSQL planning error checks over relational nodes. Constant semantics live below Plan.
use brew_common::{Result, Value};
use brew_functions::evaluation::planned_value;
pub use brew_functions::evaluation::{value_of, value_with_lambdas};
use crate::plan as logical;
use crate::plan::{ConjunctionOp, Expr, ExprRef, Plan};

/// Raises the first error of a part of the plan that PostgreSQL works out when it plans the query.
///
/// The planner of PostgreSQL folds each call of an immutable function whose arguments are all
/// constants, in every expression of the plan, and an error there fails the statement before it
/// makes a row. So `SELECT 1/0 + x FROM t WHERE false` is a division by zero there, and on the
/// extended protocol the error comes at `Bind` and not at `Execute`. It does not fold an arm of a
/// `CASE` after a condition that is a constant true or in place of one that is a constant false or
/// null, nor an operand of `AND` after a constant false, of `OR` after a constant true or of
/// `COALESCE` after a constant that is not null. A call of a stable function, such as `to_char` or
/// `json_build_object`, and of a function that returns a set, such as `generate_series`, waits for
/// the executor, and only its arguments fold. This does the same.
///
/// # Errors
///
/// The first error that folding raises.
pub fn planned(plan: &Plan) -> Result<()> {
    let mut seen = vec![false; plan.node_count()];
    let mut stack = vec![plan.root()];
    while let Some(node) = stack.pop() {
        let Some(slot) = seen.get_mut(node as usize) else { continue };
        if std::mem::replace(slot, true) {
            continue;
        }
        let held = plan.node(node);
        // The list of an unnest is the call of a function that returns a set.
        let sets = {
            if let Some(logical::LateralFunction { function, args, .. }) =
                (held).downcast_ref::<logical::LateralFunction>().copied()
                && (plan.string(function) == "unnest")
            {
                plan.expr_list(args)
            } else {
                &[]
            }
        };
        for crate::plan::ExpressionRoot { expression: expr, .. } in plan.top_level_exprs(held) {
            match plan.expr(expr) {
                Expr::Input(_) => unreachable!("physical input slots cannot enter binding"),
                Expr::Function { args, .. } if sets.contains(&expr) => {
                    for &arg in plan.expr_list(args) {
                        constant_parts(plan, arg)?;
                    }
                }
                _ => constant_parts(plan, expr)?,
            }
        }
        stack.extend(held.inputs());
    }
    Ok(())
}

/// Folds the constant parts of one expression for [`planned`], the whole of it if it is constant.
fn constant_parts(plan: &Plan, expr: ExprRef) -> Result<()> {
    // The value of an `AND`, an `OR` or a `COALESCE` reads every operand, and the operands after
    // the one that decides it are not folded.
    let stops = match plan.expr(expr) {
        Expr::Input(_) => unreachable!("physical input slots cannot enter binding"),
        Expr::Conjunction { .. } => true,
        Expr::Function { name, .. } => plan.string(name) == "coalesce",
        _ => false,
    };
    if !stops && planned_value(plan, expr)?.is_some() {
        return Ok(());
    }
    match plan.expr(expr) {
        Expr::Input(_) => unreachable!("physical input slots cannot enter binding"),
        Expr::Column(_) | Expr::Constant(_) | Expr::Lambda { .. } | Expr::LambdaParam(_) => Ok(()),
        Expr::Cast { input, .. } => constant_parts(plan, input),
        Expr::Compare { left, right, .. } => {
            constant_parts(plan, left)?;
            constant_parts(plan, right)
        }
        Expr::Conjunction { op, children } => {
            let decides = Value::Boolean(op == ConjunctionOp::Or);
            for &child in plan.expr_list(children) {
                constant_parts(plan, child)?;
                if planned_value(plan, child)? == Some(decides.clone()) {
                    break;
                }
            }
            Ok(())
        }
        Expr::Function { name, args } => {
            let coalesce = plan.string(name) == "coalesce";
            for &arg in plan.expr_list(args) {
                constant_parts(plan, arg)?;
                if coalesce && planned_value(plan, arg)?.is_some_and(|value| !value.is_null()) {
                    break;
                }
            }
            Ok(())
        }
        Expr::Aggregate { args, filter, .. } => {
            for &arg in plan.expr_list(args).iter().chain(filter.iter()) {
                constant_parts(plan, arg)?;
            }
            Ok(())
        }
        Expr::Window { args, filter, order, .. } => {
            for &arg in plan.expr_list(args).iter().chain(filter.iter()) {
                constant_parts(plan, arg)?;
            }
            for key in plan.sort_key_list(order) {
                constant_parts(plan, key.expr)?;
            }
            Ok(())
        }
        Expr::Case { arms, otherwise } => {
            for arm in plan.arm_list(arms) {
                constant_parts(plan, arm.when)?;
                match planned_value(plan, arm.when)? {
                    Some(when) if when.as_bool() == Some(true) => {
                        return constant_parts(plan, arm.then);
                    }
                    Some(_) => {}
                    None => constant_parts(plan, arm.then)?,
                }
            }
            otherwise.map_or(Ok(()), |otherwise| constant_parts(plan, otherwise))
        }
        Expr::Extension(_) => {
            let mut children = Vec::new();
            plan.for_each_operand(expr, &mut |child| children.push(child));
            for child in children {
                constant_parts(plan, child)?;
            }
            Ok(())
        }
    }
}
