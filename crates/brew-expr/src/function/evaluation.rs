//! Reusable constant evaluation over expression access, independent of a planner or backend.
use crate::{CompareOp, ConjunctionOp, Expr, ExprAccess, ExprRef, Slice};
use brew_common::{ErrorCode, LogicalType, Result, Value};
use brew_vector::Vector;

/// Computation and legacy builtin policy supplied by the function library. Registered functions
/// use their retained descriptor and implementation directly. No registry lookup occurs per row.
pub trait ConstantSemantics {
    fn cast_is_constant(&self, from: &LogicalType, to: &LogicalType) -> bool;
    fn cast(
        &self,
        value: &Value,
        from: &LogicalType,
        to: &LogicalType,
        try_cast: bool,
    ) -> Result<Value>;
    fn compare(&self, op: CompareOp, left: &Value, right: &Value) -> Result<Value>;
    fn combine(&self, op: ConjunctionOp, values: &[Value]) -> Result<Value>;
    fn folds(&self, name: &str, count: usize, planning: bool) -> bool;
    fn call(
        &self,
        name: &str,
        values: &[Value],
        args: &[ExprRef],
        returns: &LogicalType,
        access: &impl ExprAccess,
    ) -> Result<Option<Value>>;
}

/// PostgreSQL's eager error check uses the same evaluator with a stricter legacy-call policy.
pub fn planned_value(
    plan: &impl ExprAccess,
    expr: ExprRef,
    semantics: &impl ConstantSemantics,
) -> Result<Option<Value>> {
    evaluate(
        plan,
        expr,
        semantics,
        &mut Lambdas { enabled: false, planning: true, frames: Vec::new() },
    )
}

/// What an expression comes to, or `None` if it does not come to one thing.
///
/// # Errors
///
/// If evaluating it raises. A caller that would rather have the expression than the error throws
/// this away, which is what the folding pass does and what the module documentation explains.
pub fn value_of(
    plan: &impl ExprAccess,
    expr: ExprRef,
    semantics: &impl ConstantSemantics,
) -> Result<Option<Value>> {
    evaluate(
        plan,
        expr,
        semantics,
        &mut Lambdas { enabled: false, planning: false, frames: Vec::new() },
    )
}

/// What an expression comes to, the way [`value_of`] works it out, except that a `list_filter` or a
/// `list_transform` over a constant list is run element by element rather than left alone.
///
/// The argument of a `COLUMNS` is the one place that needs it, because the pin evaluates a lambda
/// over the column names there before there is a plan to run it in. The folding pass does not ask
/// for it, so a lambda in a query still runs where it was written.
///
/// # Errors
///
/// If evaluating it raises.
pub fn value_with_lambdas(
    plan: &impl ExprAccess,
    expr: ExprRef,
    semantics: &impl ConstantSemantics,
) -> Result<Option<Value>> {
    evaluate(
        plan,
        expr,
        semantics,
        &mut Lambdas { enabled: true, planning: false, frames: Vec::new() },
    )
}

/// Whether lambdas are run at all, whether the calls that the planner of PostgreSQL does not fold
/// are left alone, and the parameter values of the lambdas being run, innermost last.
struct Lambdas {
    enabled: bool,
    planning: bool,
    frames: Vec<(u32, [Value; 2])>,
}

fn evaluate(
    plan: &impl ExprAccess,
    expr: ExprRef,
    semantics: &impl ConstantSemantics,
    lambdas: &mut Lambdas,
) -> Result<Option<Value>> {
    let value = match plan.expr(expr) {
        Expr::Constant(value) => plan.value(value).clone(),
        Expr::LambdaParam(binding) => {
            let found = lambdas.frames.iter().rev().find(|(table, _)| *table == binding.table);
            match found.and_then(|(_, values)| values.get(binding.column as usize)) {
                Some(value) => value.clone(),
                None => return Ok(None),
            }
        }
        Expr::Column(_)
        | Expr::Input(_)
        | Expr::Aggregate { .. }
        | Expr::Window { .. }
        | Expr::Lambda { .. }
        | Expr::Extension(_) => {
            return Ok(None);
        }
        Expr::Cast { input, try_cast } => {
            let (from, target) = (plan.expr_type(input), plan.expr_type(expr));
            if !semantics.cast_is_constant(from, target) {
                return Ok(None);
            }
            let Some(inner) = evaluate(plan, input, semantics, lambdas)? else { return Ok(None) };
            return semantics.cast(&inner, from, target, try_cast).map(Some);
        }
        Expr::Compare { op, left, right } => {
            let (Some(left), Some(right)) = (
                evaluate(plan, left, semantics, lambdas)?,
                evaluate(plan, right, semantics, lambdas)?,
            ) else {
                return Ok(None);
            };
            semantics.compare(op, &left, &right)?
        }
        Expr::Conjunction { op, children } => {
            let Some(values) = values_of(plan, children, semantics, lambdas)? else {
                return Ok(None);
            };
            semantics.combine(op, &values)?
        }
        Expr::Function { name, args } => {
            if let Some(function) = plan.function(name) {
                if !function.descriptor().folds() {
                    return Ok(None);
                }
                let Some(values) = values_of(plan, args, semantics, lambdas)? else {
                    return Ok(None);
                };
                let vectors: Vec<_> = values
                    .into_iter()
                    .zip(&function.descriptor().signature.arguments)
                    .map(|(v, t)| Vector::constant(t.clone(), v, 1))
                    .collect();
                let refs: Vec<_> = vectors.iter().collect();
                return function.evaluate(&refs, 1).map(|v| Some(v.value_at(0)));
            }
            let name = plan.string(name);
            if !semantics.folds(name, plan.expr_list(args).len(), lambdas.planning) {
                return Ok(None);
            }
            // A call on a `TIMESTAMPTZ`, or one that makes one, reads the session zone the same way
            // a cast does, and `timezone` reads a zone it is given from a plain timestamp too.
            let zoned = |arg: &ExprRef| plan.expr_type(*arg) == &LogicalType::TimestampTz;
            if name == "timezone"
                || plan.expr_type(expr) == &LogicalType::TimestampTz
                || plan.expr_list(args).iter().any(zoned)
            {
                return Ok(None);
            }
            // A generated column's value is left to the write, which names the column in an error
            // its operand raises.
            if name == crate::GENERATED {
                return Ok(None);
            }
            if let ("try", [only]) = (name, plan.expr_list(args)) {
                return match evaluate(plan, *only, semantics, lambdas) {
                    Err(error) if caught(&error) => Ok(Some(Value::Null)),
                    answer => answer,
                };
            }
            if lambdas.enabled
                && let [list, lambda] = plan.expr_list(args)
                && matches!(plan.expr(*lambda), Expr::Lambda { .. })
            {
                return run_lambda(plan, name, expr, *list, *lambda, semantics, lambdas);
            }
            let Some(values) = values_of(plan, args, semantics, lambdas)? else { return Ok(None) };
            // The one call the values alone cannot answer, since a value of an enum is its string
            // and the position is in the type.
            if let ("enum_code", [only], [arg]) = (name, values.as_slice(), plan.expr_list(args)) {
                return brew_vector::enum_position(plan.expr_type(*arg), only).map(Some);
            }
            return semantics.call(name, &values, plan.expr_list(args), plan.expr_type(expr), plan);
        }
        Expr::Case { arms, otherwise } => return case(plan, arms, otherwise, semantics, lambdas),
    };
    Ok(Some(value))
}

/// A `list_filter` or a `list_transform` over a list that folds, run once per element with the
/// element and its position, from 1, as the parameters.
fn run_lambda(
    plan: &impl ExprAccess,
    name: &str,
    expr: ExprRef,
    list: ExprRef,
    lambda: ExprRef,
    semantics: &impl ConstantSemantics,
    lambdas: &mut Lambdas,
) -> Result<Option<Value>> {
    let Expr::Lambda { table, body, .. } = plan.expr(lambda) else { return Ok(None) };
    let filter = match name {
        "list_filter" => true,
        "list_transform" => false,
        _ => return Ok(None),
    };
    let Some(list) = evaluate(plan, list, semantics, lambdas)? else { return Ok(None) };
    let Value::List { values, .. } = list else { return Ok(Some(Value::Null)) };
    let LogicalType::List(element) = plan.expr_type(expr) else { return Ok(None) };
    let mut out = Vec::with_capacity(values.len());
    for (at, value) in values.into_iter().enumerate() {
        lambdas.frames.push((table, [value.clone(), Value::BigInt(at as i64 + 1)]));
        let answer = evaluate(plan, body, semantics, lambdas);
        lambdas.frames.pop();
        let Some(answer) = answer? else { return Ok(None) };
        if !filter {
            out.push(answer);
        } else if answer.as_bool() == Some(true) {
            out.push(value);
        }
    }
    Ok(Some(Value::List { element: (**element).clone(), values: out }))
}

/// Whether `TRY` answers null for this error rather than passing it on, which is the pin's three
/// kinds of error a value can cause.
#[must_use]
pub fn caught(error: &brew_common::Error) -> bool {
    matches!(error.code(), ErrorCode::Conversion | ErrorCode::OutOfRange | ErrorCode::InvalidInput)
}

/// What a run of expressions comes to, or `None` if any one of them does not come to one thing.
fn values_of(
    plan: &impl ExprAccess,
    slice: Slice,
    semantics: &impl ConstantSemantics,
    lambdas: &mut Lambdas,
) -> Result<Option<Vec<Value>>> {
    let mut values = Vec::with_capacity(plan.expr_list(slice).len());
    for &expr in plan.expr_list(slice) {
        let Some(value) = evaluate(plan, expr, semantics, lambdas)? else { return Ok(None) };
        values.push(value);
    }
    Ok(Some(values))
}

/// What a searched `CASE` comes to, which is the first arm that fires and no arm after it.
///
/// One arm at a time and not every arm at once, because an arm that does not fire is an arm that
/// was written not to be evaluated. `CASE WHEN false THEN 1 // 0 ELSE 4 END` is 4 and not a division
/// by zero, and it is 4 for the same reason at run time, where the executor evaluates an arm only on
/// the rows that reached it.
fn case(
    plan: &impl ExprAccess,
    arms: Slice,
    otherwise: Option<ExprRef>,
    semantics: &impl ConstantSemantics,
    lambdas: &mut Lambdas,
) -> Result<Option<Value>> {
    for arm in plan.arm_list(arms) {
        let Some(when) = evaluate(plan, arm.when, semantics, lambdas)? else { return Ok(None) };
        // A null condition is not a condition that fired, which is the one place this differs from
        // reading it as a boolean.
        if when.as_bool() == Some(true) {
            return evaluate(plan, arm.then, semantics, lambdas);
        }
    }
    match otherwise {
        Some(otherwise) => evaluate(plan, otherwise, semantics, lambdas),
        None => Ok(Some(Value::Null)),
    }
}

/// Whether any operand calls a non-immutable function. Names are consulted only for legacy calls.
pub fn volatile(access: &impl ExprAccess, expr: ExprRef, legacy: &impl Fn(&str) -> bool) -> bool {
    if let Expr::Function { name, .. } = access.expr(expr) {
        let moving = access.function(name).map_or_else(
            || legacy(access.string(name)),
            |function| {
                function.descriptor().volatility != super::Volatility::Immutable
                    || function.descriptor().side_effects
            },
        );
        if moving {
            return true;
        }
    }
    let mut moving = false;
    access.for_each_operand(expr, &mut |operand| {
        if !moving {
            moving = volatile(access, operand, legacy);
        }
    });
    moving
}
