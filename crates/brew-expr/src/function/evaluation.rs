//! Reusable constant evaluation over expression access, independent of a planner or backend.
use crate::{
    BoundExprVisitor, CaseExpr, CastExpr, CompareExpr, CompareOp, ConjunctionExpr, ConjunctionOp,
    ConstantExpr, ExprAccess, ExprRef, FunctionExpr, LambdaExpr, LambdaParamExpr, Slice,
};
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
    struct EvalVisitor<'a, A: ExprAccess, S: ConstantSemantics> {
        plan: &'a A,
        expr: ExprRef,
        semantics: &'a S,
        lambdas: &'a mut Lambdas,
        out: Result<Option<Value>>,
    }

    impl<A: ExprAccess, S: ConstantSemantics> BoundExprVisitor for EvalVisitor<'_, A, S> {
        fn visit_column(&mut self, _: &crate::ColumnExpr) {}
        fn visit_input(&mut self, _: &crate::InputExpr) {}
        fn visit_constant(&mut self, node: &ConstantExpr) {
            self.out = Ok(Some(self.plan.value(node.value).clone()));
        }

        fn visit_cast(&mut self, node: &CastExpr) {
            let (from, target) = (self.plan.expr_type(node.input), self.plan.expr_type(self.expr));
            if !self.semantics.cast_is_constant(from, target) {
                return;
            }
            self.out = match evaluate(self.plan, node.input, self.semantics, self.lambdas) {
                Ok(Some(inner)) => self.semantics.cast(&inner, from, target, node.try_cast).map(Some),
                Ok(None) => Ok(None),
                Err(err) => Err(err),
            };
        }

        fn visit_compare(&mut self, node: &CompareExpr) {
            self.out = (|| {
                let (Some(left), Some(right)) = (
                    evaluate(self.plan, node.left, self.semantics, self.lambdas)?,
                    evaluate(self.plan, node.right, self.semantics, self.lambdas)?,
                ) else {
                    return Ok(None);
                };
                self.semantics.compare(node.op, &left, &right).map(Some)
            })();
        }

        fn visit_conjunction(&mut self, node: &ConjunctionExpr) {
            self.out = (|| {
                let Some(values) =
                    values_of(self.plan, node.children, self.semantics, self.lambdas)?
                else {
                    return Ok(None);
                };
                self.semantics.combine(node.op, &values).map(Some)
            })();
        }

        fn visit_function(&mut self, node: &FunctionExpr) {
            self.out = eval_function(
                self.plan,
                self.expr,
                node,
                self.semantics,
                self.lambdas,
            );
        }

        fn visit_aggregate(&mut self, _: &crate::AggregateExpr) {}
        fn visit_window(&mut self, _: &crate::WindowExpr) {}

        fn visit_case(&mut self, node: &CaseExpr) {
            self.out = case(self.plan, node.arms, node.otherwise, self.semantics, self.lambdas);
        }

        fn visit_lambda(&mut self, _: &LambdaExpr) {}

        fn visit_lambda_param(&mut self, node: &LambdaParamExpr) {
            let found =
                self.lambdas.frames.iter().rev().find(|(table, _)| *table == node.binding.table);
            self.out = Ok(found
                .and_then(|(_, values)| values.get(node.binding.column as usize))
                .cloned());
        }

        fn visit_extension(&mut self, _: &dyn crate::Expression) {}
    }

    let mut visitor = EvalVisitor { plan, expr, semantics, lambdas, out: Ok(None) };
    plan.expression(expr).accept(&mut visitor);
    visitor.out
}

fn eval_function(
    plan: &impl ExprAccess,
    expr: ExprRef,
    node: &FunctionExpr,
    semantics: &impl ConstantSemantics,
    lambdas: &mut Lambdas,
) -> Result<Option<Value>> {
    if let Some(function) = plan.function(node.name) {
        if !function.descriptor().folds() {
            return Ok(None);
        }
        let Some(values) = values_of(plan, node.args, semantics, lambdas)? else {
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
    let name = plan.string(node.name);
    if !semantics.folds(name, plan.expr_list(node.args).len(), lambdas.planning) {
        return Ok(None);
    }
    // A call on a `TIMESTAMPTZ`, or one that makes one, reads the session zone the same way
    // a cast does, and `timezone` reads a zone it is given from a plain timestamp too.
    let zoned = |arg: &ExprRef| plan.expr_type(*arg) == &LogicalType::TimestampTz;
    if name == "timezone"
        || plan.expr_type(expr) == &LogicalType::TimestampTz
        || plan.expr_list(node.args).iter().any(zoned)
    {
        return Ok(None);
    }
    // A generated column's value is left to the write, which names the column in an error
    // its operand raises.
    if name == crate::GENERATED {
        return Ok(None);
    }
    if let ("try", [only]) = (name, plan.expr_list(node.args)) {
        return match evaluate(plan, *only, semantics, lambdas) {
            Err(error) if caught(&error) => Ok(Some(Value::Null)),
            answer => answer,
        };
    }
    if lambdas.enabled
        && let [list, lambda] = plan.expr_list(node.args)
        && plan.is_expr::<LambdaExpr>(*lambda)
    {
        return run_lambda(plan, name, expr, *list, *lambda, semantics, lambdas);
    }
    let Some(values) = values_of(plan, node.args, semantics, lambdas)? else {
        return Ok(None);
    };
    // The one call the values alone cannot answer, since a value of an enum is its string
    // and the position is in the type.
    if let ("enum_code", [only], [arg]) = (name, values.as_slice(), plan.expr_list(node.args)) {
        return brew_vector::enum_position(plan.expr_type(*arg), only).map(Some);
    }
    semantics.call(name, &values, plan.expr_list(node.args), plan.expr_type(expr), plan)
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
    let Some(&LambdaExpr { table, body, .. }) = plan.expr_as::<LambdaExpr>(lambda) else {
        return Ok(None);
    };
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
    if let Some(&FunctionExpr { name, .. }) = access.expr_as::<FunctionExpr>(expr) {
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
