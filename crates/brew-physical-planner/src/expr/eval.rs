//! Evaluating a bound expression over a chunk.
//!
//! One function, recursive, one vector out per call. That is section 8.2's description of tier 0
//! word for word: "a tree of expression nodes, each evaluating its children into intermediate
//! vectors and then applying a kernel". The intermediate vectors are the cost and they are the
//! thing tiers 1 and 2 exist to remove, by fusing a chain of them into one loop and by compiling
//! that loop respectively. Neither of those can be checked against anything until this exists, so
//! this exists first and stays.
//!
//! What runs in a pipeline is [`Prepared`](crate::Prepared), which does once per pipeline the four
//! things this does once per chunk. This stays as the reference the prepared form is checked
//! against, for the reason `docs/specs/engine/04-expressions.md` gives for keeping every slow path that
//! a fast path replaced: a fast path with nothing to disagree with is a fast path nobody can tell
//! is wrong. It is also still what the operators that evaluate an expression exactly once use,
//! since preparing a tree to run it on one chunk is more work than walking it.
//!
//! Nothing here decides a type. Every expression in a bound plan carries the type it evaluates to,
//! the binder put the casts in, and a kernel is told what it returns rather than working it out.
//! An evaluator that inferred anything would be a second type system that has to agree with the
//! first one, and the interesting bugs in a database are exactly the places where two such things
//! disagree.

use brew_common::{Error, LogicalType, Result, SessionTimeZone, Value};
use brew_functions::common::{cast_in_time_zone, combine, compare, is_true};

use brew_logical_planner::{
    AggregateExpr, BoundExprVisitor, CaseExpr, CastExpr, ColumnExpr, CompareExpr, ConjunctionExpr,
    ConstantExpr, ExprRef, Expression, FunctionExpr, InputExpr, LambdaExpr, LambdaParamExpr, Plan,
    WindowExpr,
};
use brew_vector::{Chunk, Vector};

use super::prepared::{attempt, comparison, connective, narrow};
use super::written::written;
use crate::Schema;

/// Evaluates one expression over a chunk, producing one vector as long as the chunk.
///
/// `schema` describes `chunk`, and it is what a column reference resolves against.
///
/// # Errors
///
/// If a column reference names a binding the schema does not have, if an aggregate appears outside
/// an aggregate operator, or anything a kernel reports.
pub fn evaluate(plan: &Plan, expr: ExprRef, schema: &Schema, chunk: &Chunk) -> Result<Vector> {
    evaluate_in_time_zone(plan, expr, schema, chunk, SessionTimeZone::default())
}

/// Evaluates one expression using the parsed zone of the query session.
pub(crate) fn evaluate_in_time_zone(
    plan: &Plan,
    expr: ExprRef,
    schema: &Schema,
    chunk: &Chunk,
    time_zone: SessionTimeZone,
) -> Result<Vector> {
    struct Evaluator<'a> {
        plan: &'a Plan,
        expr: ExprRef,
        schema: &'a Schema,
        chunk: &'a Chunk,
        time_zone: SessionTimeZone,
        ty: LogicalType,
        result: Option<Result<Vector>>,
    }
    impl BoundExprVisitor for Evaluator<'_> {
        fn visit_input(&mut self, node: &InputExpr) {
            self.result = Some(
                self.chunk
                    .columns()
                    .get(node.index as usize)
                    .cloned()
                    .ok_or_else(|| Error::internal("physical input slot is outside the batch")),
            );
        }
        fn visit_column(&mut self, node: &ColumnExpr) {
            let binding = node.binding;
            self.result = Some((|| {
                let position = self.schema.position_of(binding).ok_or_else(|| {
                    Error::internal(format!(
                        "column #{}.{} is not in the schema this operator was given",
                        binding.table, binding.column
                    ))
                })?;
                Ok(self.chunk.column(position)?.clone())
            })());
        }
        fn visit_lambda_param(&mut self, node: &LambdaParamExpr) {
            let binding = node.binding;
            self.result = Some((|| {
                let position = self.schema.position_of(binding).ok_or_else(|| {
                    Error::internal(format!(
                        "lambda parameter @{}.{} is not in the schema its body was given",
                        binding.table, binding.column
                    ))
                })?;
                Ok(self.chunk.column(position)?.clone())
            })());
        }
        fn visit_lambda(&mut self, _node: &LambdaExpr) {
            self.result = Some(Err(Error::internal(
                "a lambda was evaluated outside the function that takes it",
            )));
        }
        fn visit_constant(&mut self, node: &ConstantExpr) {
            let ty = std::mem::replace(&mut self.ty, LogicalType::Null);
            self.result = Some(Ok(Vector::constant(
                ty,
                self.plan.value(node.value).clone(),
                self.chunk.len(),
            )));
        }
        fn visit_cast(&mut self, node: &CastExpr) {
            self.result = Some((|| {
                let inner = evaluate_in_time_zone(
                    self.plan,
                    node.input,
                    self.schema,
                    self.chunk,
                    self.time_zone,
                )?;
                cast_in_time_zone(&inner, &self.ty, node.try_cast, Some(self.time_zone))
            })());
        }
        fn visit_compare(&mut self, node: &CompareExpr) {
            self.result = Some((|| {
                let left = evaluate_in_time_zone(
                    self.plan,
                    node.left,
                    self.schema,
                    self.chunk,
                    self.time_zone,
                )?;
                let right = evaluate_in_time_zone(
                    self.plan,
                    node.right,
                    self.schema,
                    self.chunk,
                    self.time_zone,
                )?;
                compare(comparison(node.op), &left, &right)
            })());
        }
        fn visit_conjunction(&mut self, node: &ConjunctionExpr) {
            self.result = Some((|| {
                let children = evaluate_all_in_time_zone(
                    self.plan,
                    self.plan.expr_list(node.children),
                    self.schema,
                    self.chunk,
                    self.time_zone,
                )?;
                combine(connective(node.op), &children)
            })());
        }
        fn visit_function(&mut self, node: &FunctionExpr) {
            let FunctionExpr { name, args } = *node;
            self.result = Some((|| {
                if let Some(function) = self.plan.function(name) {
                    let vectors = evaluate_all_in_time_zone(
                        self.plan,
                        self.plan.expr_list(args),
                        self.schema,
                        self.chunk,
                        self.time_zone,
                    )?;
                    let refs: Vec<_> = vectors.iter().collect();
                    return function.evaluate_written(
                        &refs,
                        self.chunk.len(),
                        Some(&|| written(self.plan, self.expr, self.schema)),
                    );
                }
                if let ("try", [only]) = (self.plan.string(name), self.plan.expr_list(args)) {
                    let only = *only;
                    return attempt(self.chunk, &self.ty, |rows| {
                        evaluate_in_time_zone(self.plan, only, self.schema, rows, self.time_zone)
                    });
                }
                if let (name, [only, column]) = (self.plan.string(name), self.plan.expr_list(args))
                    && name == brew_logical_planner::GENERATED
                    && let Some(column) = self.plan.expr_as::<ConstantExpr>(*column)
                {
                    let column = self.plan.value(column.value).as_str().unwrap_or_default();
                    return evaluate_in_time_zone(
                        self.plan,
                        *only,
                        self.schema,
                        self.chunk,
                        self.time_zone,
                    )
                    .map_err(|error| brew_logical_planner::incorrect_generated(column, error));
                }
                if let Some((lambda, inputs)) = super::lambda::lambda_call(self.plan, args) {
                    let runner = super::lambda::Lambda::new(
                        self.plan,
                        self.plan.string(name),
                        lambda,
                        &inputs,
                        self.schema,
                    )?;
                    let Some(&LambdaExpr { body, .. }) = self.plan.expr_as::<LambdaExpr>(lambda)
                    else {
                        return Err(Error::internal("a lambda call without a lambda"));
                    };
                    let inputs = evaluate_all_in_time_zone(
                        self.plan,
                        &inputs,
                        self.schema,
                        self.chunk,
                        self.time_zone,
                    )?;
                    let inputs: Vec<&Vector> = inputs.iter().collect();
                    return runner
                        .run(&inputs, self.chunk, &mut |inner| {
                            evaluate_in_time_zone(
                                self.plan,
                                body,
                                runner.schema(),
                                inner,
                                self.time_zone,
                            )
                        })
                        .map_err(|error| error.with_fallback_span(self.plan.expr_span(self.expr)));
                }
                // `random()`, the UUID makers and the kernels of `pg_proc` with no argument have no
                // argument to take a row count from, so they are given the chunk's.
                if brew_functions::scalar::dispatch::needs_rows(self.plan.string(name))
                    && self.plan.expr_list(args).is_empty()
                {
                    return brew_functions::scalar::dispatch::call_rows(
                        self.plan.string(name),
                        &self.ty,
                        self.chunk.len(),
                    );
                }
                let args = evaluate_all_in_time_zone(
                    self.plan,
                    self.plan.expr_list(args),
                    self.schema,
                    self.chunk,
                    self.time_zone,
                )?;
                // The renderer runs only if a kernel asks for it, which is only on the row that divides
                // by zero, so a chunk that computes nothing but answers pays nothing for it.
                let name = self.plan.string(name);
                match brew_functions::scalar::zoned::call_in_time_zone(
                    name,
                    &args,
                    &self.ty,
                    self.time_zone,
                ) {
                    Some(answer) => answer,
                    None => brew_functions::scalar::dispatch::call(
                        name,
                        &args,
                        &self.ty,
                        Some(&|| written(self.plan, self.expr, self.schema)),
                    ),
                }
            })());
        }
        fn visit_aggregate(&mut self, node: &AggregateExpr) {
            self.result = Some(Err(Error::internal(format!(
                "the {} aggregate was evaluated as an ordinary expression",
                self.plan.string(node.name)
            ))));
        }
        fn visit_window(&mut self, node: &WindowExpr) {
            self.result = Some(Err(Error::internal(format!(
                "the {} window function was evaluated as an ordinary expression",
                self.plan.string(node.name)
            ))));
        }
        fn visit_case(&mut self, node: &CaseExpr) {
            let CaseExpr { arms, otherwise } = *node;
            self.result = Some((|| {
                let arms = self.plan.arm_list(arms).to_vec();
                let mut answers = vec![Value::Null; self.chunk.len()];
                let mut pending: Vec<usize> = (0..self.chunk.len()).collect();
                for arm in arms {
                    if pending.is_empty() {
                        break;
                    }
                    let narrowed = narrow(self.chunk, &pending)?;
                    let flags = evaluate_in_time_zone(
                        self.plan,
                        arm.when,
                        self.schema,
                        &narrowed,
                        self.time_zone,
                    )?;
                    let mut taken = Vec::new();
                    let mut still = Vec::new();
                    // row at a time: 2c (#57) replaces this whole arm with a selection threaded through
                    // the arms and a scatter kernel writing the results back, which is the change that
                    // removes all three of these loops at once.
                    for (at, &row) in pending.iter().enumerate() {
                        if is_true(&flags.value_at(at)) {
                            taken.push((at, row));
                        } else {
                            still.push(row);
                        }
                    }
                    if !taken.is_empty() {
                        let positions: Vec<usize> = taken.iter().map(|&(at, _)| at).collect();
                        let matched = narrow(&narrowed, &positions)?;
                        let results = evaluate_in_time_zone(
                            self.plan,
                            arm.then,
                            self.schema,
                            &matched,
                            self.time_zone,
                        )?;
                        // row at a time: the scatter this wants is 2c (#57), same as the loop above.
                        for (slot, &(_, row)) in taken.iter().enumerate() {
                            answers[row] = results.try_value_at(slot)?;
                        }
                    }
                    pending = still;
                }
                if let Some(otherwise) = otherwise
                    && !pending.is_empty()
                {
                    let narrowed = narrow(self.chunk, &pending)?;
                    let results = evaluate_in_time_zone(
                        self.plan,
                        otherwise,
                        self.schema,
                        &narrowed,
                        self.time_zone,
                    )?;
                    // row at a time: the scatter this wants is 2c (#57), same as the two above.
                    for (slot, &row) in pending.iter().enumerate() {
                        answers[row] = results.try_value_at(slot)?;
                    }
                }
                let ty = std::mem::replace(&mut self.ty, LogicalType::Null);
                Vector::from_values(ty, &answers)
            })());
        }
        fn visit_extension(&mut self, node: &dyn Expression) {
            self.result = Some(Err(Error::not_implemented(format!(
                "expression extension `{}` has no built-in evaluator",
                node.kind_name()
            ))));
        }
    }
    let ty = plan.expr_type(expr).clone();
    let mut visitor = Evaluator { plan, expr, schema, chunk, time_zone, ty, result: None };
    plan.expression(expr).accept(&mut visitor);
    let result = visitor.result.expect("visitor produced an evaluation result");
    result.map_err(|error| error.with_fallback_span(plan.expr_span(expr)))
}

/// Evaluates a list of expressions over one chunk.
///
/// # Errors
///
/// Anything [`evaluate`] reports, on the first expression that reports it.
pub fn evaluate_all(
    plan: &Plan,
    exprs: &[ExprRef],
    schema: &Schema,
    chunk: &Chunk,
) -> Result<Vec<Vector>> {
    evaluate_all_in_time_zone(plan, exprs, schema, chunk, SessionTimeZone::default())
}

/// Evaluates a list of expressions using the parsed zone of the query session.
/// Evaluate expressions with the execution session's time zone.
///
/// # Errors
/// Returns the first expression evaluation error.
pub fn evaluate_all_in_time_zone(
    plan: &Plan,
    exprs: &[ExprRef],
    schema: &Schema,
    chunk: &Chunk,
    time_zone: SessionTimeZone,
) -> Result<Vec<Vector>> {
    exprs.iter().map(|&expr| evaluate_in_time_zone(plan, expr, schema, chunk, time_zone)).collect()
}
