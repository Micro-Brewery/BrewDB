//! PostgreSQL planning error checks over relational nodes. Constant semantics live below Plan.
use crate::plan as logical;
use crate::plan::{
    AggregateExpr, BoundExprVisitor, CaseExpr, CastExpr, ColumnExpr, CompareExpr, ConjunctionExpr,
    ConjunctionOp, ConstantExpr, ExprRef, Expression, FunctionExpr, InputExpr, LambdaExpr,
    LambdaParamExpr, Plan, WindowExpr,
};
use brew_common::{Result, Value};
use brew_functions::kernels::evaluation::planned_value;
pub use brew_functions::kernels::evaluation::{value_of, value_with_lambdas};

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
            if plan.is_expr::<InputExpr>(expr) {
                unreachable!("physical input slots cannot enter binding");
            }
            if sets.contains(&expr)
                && let Some(&FunctionExpr { args, .. }) = plan.expr_as::<FunctionExpr>(expr)
            {
                for &arg in plan.expr_list(args) {
                    constant_parts(plan, arg)?;
                }
            } else {
                constant_parts(plan, expr)?;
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
    if plan.is_expr::<InputExpr>(expr) {
        unreachable!("physical input slots cannot enter binding");
    }
    let stops = plan.is_expr::<ConjunctionExpr>(expr)
        || plan
            .expr_as::<FunctionExpr>(expr)
            .is_some_and(|func| plan.string(func.name) == "coalesce");
    if !stops && planned_value(plan, expr)?.is_some() {
        return Ok(());
    }
    struct ConstantParts<'a> {
        plan: &'a Plan,
        result: Result<()>,
    }
    impl BoundExprVisitor for ConstantParts<'_> {
        fn visit_input(&mut self, _expr: &InputExpr) {
            unreachable!("physical input slots cannot enter binding");
        }
        fn visit_column(&mut self, _expr: &ColumnExpr) {}
        fn visit_constant(&mut self, _expr: &ConstantExpr) {}
        fn visit_lambda(&mut self, _expr: &LambdaExpr) {}
        fn visit_lambda_param(&mut self, _expr: &LambdaParamExpr) {}
        fn visit_cast(&mut self, expr: &CastExpr) {
            self.result = constant_parts(self.plan, expr.input);
        }
        fn visit_compare(&mut self, expr: &CompareExpr) {
            self.result = constant_parts(self.plan, expr.left)
                .and_then(|()| constant_parts(self.plan, expr.right));
        }
        fn visit_conjunction(&mut self, expr: &ConjunctionExpr) {
            let decides = Value::Boolean(expr.op == ConjunctionOp::Or);
            for &child in self.plan.expr_list(expr.children) {
                if let Err(err) = constant_parts(self.plan, child) {
                    self.result = Err(err);
                    return;
                }
                match planned_value(self.plan, child) {
                    Ok(value) if value == Some(decides.clone()) => break,
                    Ok(_) => {}
                    Err(err) => {
                        self.result = Err(err);
                        return;
                    }
                }
            }
        }
        fn visit_function(&mut self, expr: &FunctionExpr) {
            let coalesce = self.plan.string(expr.name) == "coalesce";
            for &arg in self.plan.expr_list(expr.args) {
                if let Err(err) = constant_parts(self.plan, arg) {
                    self.result = Err(err);
                    return;
                }
                if coalesce {
                    match planned_value(self.plan, arg) {
                        Ok(Some(value)) if !value.is_null() => break,
                        Ok(_) => {}
                        Err(err) => {
                            self.result = Err(err);
                            return;
                        }
                    }
                }
            }
        }
        fn visit_aggregate(&mut self, expr: &AggregateExpr) {
            for &arg in self.plan.expr_list(expr.args).iter().chain(expr.filter.iter()) {
                if let Err(err) = constant_parts(self.plan, arg) {
                    self.result = Err(err);
                    return;
                }
            }
        }
        fn visit_window(&mut self, expr: &WindowExpr) {
            for &arg in self.plan.expr_list(expr.args).iter().chain(expr.filter.iter()) {
                if let Err(err) = constant_parts(self.plan, arg) {
                    self.result = Err(err);
                    return;
                }
            }
            for key in self.plan.sort_key_list(expr.order) {
                if let Err(err) = constant_parts(self.plan, key.expr) {
                    self.result = Err(err);
                    return;
                }
            }
        }
        fn visit_case(&mut self, expr: &CaseExpr) {
            for arm in self.plan.arm_list(expr.arms) {
                if let Err(err) = constant_parts(self.plan, arm.when) {
                    self.result = Err(err);
                    return;
                }
                match planned_value(self.plan, arm.when) {
                    Ok(Some(when)) if when.as_bool() == Some(true) => {
                        self.result = constant_parts(self.plan, arm.then);
                        return;
                    }
                    Ok(Some(_)) => {}
                    Ok(None) => {
                        if let Err(err) = constant_parts(self.plan, arm.then) {
                            self.result = Err(err);
                            return;
                        }
                    }
                    Err(err) => {
                        self.result = Err(err);
                        return;
                    }
                }
            }
            if let Some(otherwise) = expr.otherwise {
                self.result = constant_parts(self.plan, otherwise);
            }
        }
        fn visit_extension(&mut self, expr: &dyn Expression) {
            let plan = self.plan;
            let result = &mut self.result;
            expr.for_each_child(plan, &mut |child| {
                if result.is_ok() {
                    *result = constant_parts(plan, child);
                }
            });
        }
    }
    let mut visitor = ConstantParts { plan, result: Ok(()) };
    plan.expression(expr).accept(&mut visitor);
    visitor.result
}
