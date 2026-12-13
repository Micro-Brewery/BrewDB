//! Walking one expression, without deciding what the walk is for.
//!
//! Four things every pass here ends up needing: rewrite the operands, list the columns, ask whether
//! asking twice can give two answers, and ask whether two expressions are the same expression. None
//! of them is interesting and all of them have a match arm per variant, so a variant added to `Expr`
//! and forgotten about is a compile error in one file instead of four.
//!
//! The same argument applies one level up, to nodes, for the two passes that put a new operator
//! somewhere other than the top: [`restack`] is the walk and [`replace_children`] is the match arm
//! per `Node` variant.
//!
//! Folding replaces an operand with its value where it has one, filter pushdown replaces a column
//! reference with whatever the operator below computes that column from, and transitive predicates
//! replace a column reference with the column an equality says it equals. Everything except that one
//! sentence is the same code in all three: visit each operand, and if any of them moved, append a new
//! expression carrying the operands that moved and the type the plan already recorded.
//!
//! Appending rather than editing in place is not a style choice. An expression may only refer to an
//! expression behind it in the arena, which [`Plan::validate`] checks and which is what makes a plan
//! acyclic by construction, so a rewritten operand has to be appended before the operator that reads
//! it can be.
//!
//! [`Plan::validate`]: crate::plan::Plan::validate

use crate::plan as logical;
use crate::plan::{
    AggregateExpr, BoundExprVisitor, CaseExpr, CastExpr, ColumnBinding, ColumnExpr, CompareExpr,
    ConjunctionExpr, ConstantExpr, ExprRef, Expression, FunctionExpr, InputExpr, JoinKind,
    LambdaExpr, LambdaParamExpr, NodeRef, Plan, Slice, WindowExpr,
};
use brew_common::LogicalType;

use brew_functions::evaluation::volatile_function;

/// Rebuilds the tree under `at` bottom up, giving `step` the chance to put something above each node.
///
/// A node may only point at a node behind it in the arena, the same rule expressions follow, so a
/// pass that wants a new operator below an existing one cannot write it in place: the new operator
/// would be appended after the one that has to read it. What it does instead is rebuild the path
/// from the node it changed back up to the root, which is what this walk is.
///
/// `step` is given a node whose children are already rewritten and hands back either nothing, for a
/// node it has no opinion about, or whatever should stand in its place. It may append, and what it
/// appends is behind whatever the caller appends afterwards. `changed` is set when any step fired,
/// which is how the caller knows whether the root moved.
pub(crate) fn restack(
    plan: &mut Plan,
    at: NodeRef,
    changed: &mut bool,
    step: &mut impl FnMut(&mut Plan, NodeRef) -> Option<NodeRef>,
) -> NodeRef {
    let children = plan.node(at).inputs();
    let rebuilt: Vec<NodeRef> =
        children.clone().map(|child| restack(plan, child, changed, step)).collect();
    let mut here = at;
    if children.zip(&rebuilt).any(|(was, &now)| was != now) {
        let mut node = plan.node(at).snapshot();
        let span = plan.node_span(at);
        replace_children(node.as_mut(), &rebuilt);
        here = plan.add_node_at(node, span);
    }
    match step(plan, here) {
        Some(above) => {
            *changed = true;
            above
        }
        None => here,
    }
}

/// Points a node at a new set of children, in the order [`crate::plan::LogicalOperator::input`] hands them back.
pub(crate) fn replace_children(node: &mut dyn crate::plan::LogicalOperator, children: &[NodeRef]) {
    node.replace_inputs(children).expect("rewritten inputs preserve the relation's arity");
}

/// Every column an operator produces, in the order it produces them, with the type of each.
///
/// What this is for is writing a projection that reproduces an operator's output. The width alone
/// is not enough for that: a projection needs an expression per column, and an expression that
/// reads a column needs the binding and the type of it.
///
/// The schema contract knows every column. This particular rewrite retains its conservative
/// policy for semi/anti/mark joins and for paths through those joins.
pub(crate) fn outputs(plan: &Plan, at: NodeRef) -> Option<Vec<(ColumnBinding, LogicalType)>> {
    let operator = plan.node(at);

    // The same two answers as the join above, for the same reason. Inner and left hand on
    // the child's columns with the parent's gathered beside them, in that order, which is the
    // order the two inputs are named in. Semi and anti never read the parent at all, so there
    // is no pair of sides to put end to end and the honest answer is that this shape does not
    // fit.
    if operator
        .downcast_ref::<logical::Join>()
        .is_some_and(|join| matches!(join.kind, JoinKind::Semi | JoinKind::Anti | JoinKind::Mark))
        || operator
            .downcast_ref::<logical::LinkJoin>()
            .is_some_and(|join| !matches!(join.kind, JoinKind::Inner | JoinKind::Left))
    {
        return None;
    }
    // Preserve this rule's existing handling of dependencies before decorrelation.
    if let Some(join) = operator.downcast_ref::<logical::DependentJoin>() {
        let mut found = outputs(plan, join.left)?;
        found.extend(outputs(plan, join.right)?);
        return Some(found);
    }

    // A materialisation produces what the query reading it produces. The held columns go to the
    // scans that name it and never past this node.
    if let Some(cte) = operator.downcast_ref::<logical::MaterializedCte>() {
        outputs(plan, cte.body)?;
    } else
    // A set operation binds its output against an index of its own, since it is neither side's
    // columns, and the binder already required the two sides to agree on how many there are.
    if let Some(set) = operator.downcast_ref::<logical::SetOp>() {
        outputs(plan, set.left)?;
    } else
    // A lateral call appends the function's columns to the row it was called for, the way a
    // cross product appends the right side's, so its input's bindings are still what they were.

    // A window appends its results to the row it was given rather than replacing it, so its
    // input's columns are still there with the bindings they had.
    if operator.table_index().is_none()
        || operator.downcast_ref::<logical::Window>().is_some()
        || operator.downcast_ref::<logical::LateralFunction>().is_some()
    {
        for input in operator.inputs() {
            outputs(plan, input)?;
        }
    }
    Some(operator.output_columns(plan))
}

/// A table index no node in the plan is using.
pub(crate) fn fresh_index(plan: &Plan) -> u32 {
    let mut next = 0;
    for at in 0..plan.node_count() {
        let node = plan.node(u32::try_from(at).unwrap_or(u32::MAX));
        if let Some(index) = node.table_index() {
            next = next.max(index + 1);
        }
    }
    next
}

/// The scan of `index` under `at`, through the operators that cannot put a null in a column.
///
/// A filter drops rows, an inner join drops them and repeats them, and a cross product repeats
/// them. None of the three changes what is in a column of a row it kept, so a value that came out of
/// the base table before one of them came out of it after. Everything else stops the walk, and a
/// projection stops it because the column it produces is its own.
///
/// Two passes ask this or [`key_origin`], its wider form, for the two things that follow from it.
/// [`crate::optimizer::eliminate`] wants a key that is still the base table's key, so that a certificate about
/// the base table is a certificate about the rows the join sees. [`crate::optimizer::estimate::never_null`]
/// wants a value that is still the base table's value, so that a null count the file wrote is a
/// null count of what a predicate up here is reading.
///
/// An outer join stops the walk for both of them, and for a different reason each. The side it pads
/// comes out holding nulls the base table does not have, which is the null count's problem. The side
/// it preserves comes out holding as many copies of a row as the other side had matches, which is
/// the key's problem. Neither caller is served by a walk that goes past one, so neither side of one
/// is walked.
pub(crate) fn scan_of(plan: &Plan, at: NodeRef, index: u32) -> Option<NodeRef> {
    {
        let matched_relation = plan.node(at);

        if let Some(logical::TableScan { index: found, .. }) =
            matched_relation.downcast_ref::<logical::TableScan>().copied()
            && (found == index)
        {
            Some(at)
        } else if let Some(logical::Filter { input, .. }) =
            matched_relation.downcast_ref::<logical::Filter>().copied()
        {
            scan_of(plan, input, index)
        } else if let Some((left, right)) = matched_relation
            .downcast_ref::<logical::Join>()
            .copied()
            .and_then(|operator| {
                let logical::Join { left, right, kind: JoinKind::Inner, .. } = operator else {
                    return None;
                };
                Some((left, right))
            })
            .or_else(|| {
                matched_relation.downcast_ref::<logical::LinkJoin>().copied().and_then(|operator| {
                    let logical::LinkJoin {
                        child: left, parent: right, kind: JoinKind::Inner, ..
                    } = operator
                    else {
                        return None;
                    };
                    Some((left, right))
                })
            })
            .or_else(|| {
                matched_relation
                    .downcast_ref::<logical::CrossProduct>()
                    .copied()
                    .map(|logical::CrossProduct { left, right }| (left, right))
            })
        {
            scan_of(plan, left, index).or_else(|| scan_of(plan, right, index))
        } else {
            None
        }
    }
}

/// The scan a key column came out of and the column it was there, through the operators that pass
/// a value along unchanged.
///
/// Through filters, sorts, limits and top Ns, which keep some of the rows they are given and change
/// none of them, the side of an inner join or link join that holds the binding, and the left side of
/// a semi or anti join, which is the side whose rows come out. A projection that names a column
/// forwards its value. An aggregate's group column holds, in every row it produces, a value some
/// input row held in the column it groups on, so a key that is a group on a plain column is still
/// that column's value, only with the repeats gone. None of these puts a null in the column that the
/// base table did not have, or makes a row whose key the base table never held, so the column the
/// walk ends at holds what `key` reads. `None` for anything else, for a projection that computes the
/// value and for an aggregate's own columns.
pub(crate) fn key_origin(
    plan: &Plan,
    at: NodeRef,
    key: ColumnBinding,
) -> Option<(NodeRef, ColumnBinding)> {
    {
        let matched_relation = plan.node(at);

        if let Some(logical::TableScan { index, .. }) =
            matched_relation.downcast_ref::<logical::TableScan>().copied()
            && (index == key.table)
        {
            Some((at, key))
        } else if let Some((input,)) = matched_relation
            .downcast_ref::<logical::Filter>()
            .copied()
            .map(|logical::Filter { input, .. }| (input,))
            .or_else(|| {
                matched_relation
                    .downcast_ref::<logical::Sort>()
                    .copied()
                    .map(|logical::Sort { input, .. }| (input,))
            })
            .or_else(|| {
                matched_relation
                    .downcast_ref::<logical::Limit>()
                    .copied()
                    .map(|logical::Limit { input, .. }| (input,))
            })
            .or_else(|| {
                matched_relation
                    .downcast_ref::<logical::TopN>()
                    .copied()
                    .map(|logical::TopN { input, .. }| (input,))
            })
        {
            key_origin(plan, input, key)
        } else if let Some((left, right)) = matched_relation
            .downcast_ref::<logical::Join>()
            .copied()
            .and_then(|operator| {
                let logical::Join { left, right, kind: JoinKind::Inner, .. } = operator else {
                    return None;
                };
                Some((left, right))
            })
            .or_else(|| {
                matched_relation.downcast_ref::<logical::LinkJoin>().copied().and_then(|operator| {
                    let logical::LinkJoin {
                        child: left, parent: right, kind: JoinKind::Inner, ..
                    } = operator
                    else {
                        return None;
                    };
                    Some((left, right))
                })
            })
            .or_else(|| {
                matched_relation
                    .downcast_ref::<logical::CrossProduct>()
                    .copied()
                    .map(|logical::CrossProduct { left, right }| (left, right))
            })
        {
            key_origin(plan, left, key).or_else(|| key_origin(plan, right, key))
        } else if let Some(logical::Join { left, kind: JoinKind::Semi | JoinKind::Anti, .. }) =
            matched_relation.downcast_ref::<logical::Join>().copied()
        {
            key_origin(plan, left, key)
        } else if let Some(logical::Aggregate { input, index, groups, .. }) =
            matched_relation.downcast_ref::<logical::Aggregate>().copied()
            && (index == key.table)
        {
            {
                let group = *plan.expr_list(groups).get(usize::try_from(key.column).ok()?)?;
                plan.expr_as::<ColumnExpr>(group)
                    .and_then(|col| key_origin(plan, input, col.binding))
            }
        } else if let Some(logical::Project { input, index, exprs, .. }) =
            matched_relation.downcast_ref::<logical::Project>().copied()
            && (index == key.table)
        {
            {
                let forwarded = *plan.expr_list(exprs).get(usize::try_from(key.column).ok()?)?;
                plan.expr_as::<ColumnExpr>(forwarded)
                    .and_then(|col| key_origin(plan, input, col.binding))
            }
        } else {
            None
        }
    }
}

/// Rewrites the operands of one expression, rebuilding it only if one of them moved.
///
/// One level deep, and `child` decides whether to go further. The two callers want different
/// answers there: folding walks to the leaves, and filter pushdown stops at a column reference,
/// since what it puts in place of one is already written in terms of the operator below.
///
/// The type of the rebuilt expression is the type of the one it replaces. A rewrite that changes the
/// type of an operand has to leave the expression alone instead, because the plan records a type per
/// expression and a caller that guessed a new one would be guessing about a cast.
pub(crate) fn rebuild(
    plan: &mut Plan,
    expr: ExprRef,
    child: &mut impl FnMut(&mut Plan, ExprRef) -> ExprRef,
) -> ExprRef {
    assert!(
        !plan.is_expr::<InputExpr>(expr),
        "physical input slots cannot enter logical optimization"
    );
    let mut orig_children = Vec::new();
    plan.for_each_operand(expr, &mut |operand| orig_children.push(operand));
    if orig_children.is_empty() {
        return expr;
    }
    let mut next_children = Vec::with_capacity(orig_children.len());
    let mut changed = false;
    for operand in orig_children {
        let next = child(plan, operand);
        changed |= next != operand;
        next_children.push(next);
    }
    if !changed { expr } else { plan.rebuild_extension(expr, &next_children).unwrap_or(expr) }
}

/// Rewrites a run of expressions, handing back a new slice only if one of them moved.
///
/// Nothing is appended when nothing moved, so a pass that finds no work adds no slices to the pool
/// and a plan it has already run over is left exactly as it was.
pub(crate) fn list(
    plan: &mut Plan,
    slice: Slice,
    child: &mut impl FnMut(&mut Plan, ExprRef) -> ExprRef,
) -> Option<Slice> {
    let held = plan.expr_list(slice).to_vec();
    let rewritten: Vec<ExprRef> = held.iter().map(|&expr| child(plan, expr)).collect();
    (rewritten != held).then(|| plan.add_expr_list(&rewritten))
}

/// Calls `found` for every column `expr` reads.
pub(crate) fn columns(plan: &Plan, expr: ExprRef, found: &mut impl FnMut(ColumnBinding)) {
    columns_at(plan, expr, &mut |_, binding| found(binding));
}

/// The same walk, handing back the reference to the column as well as the column.
///
/// A pass that has to write one of those columns down somewhere else needs its type and its span,
/// and the plan records both per expression rather than per binding, so the binding on its own is
/// not enough to build a second reference to the same column with.
///
/// The walk itself is [`Plan::read_columns`], because the binder asks the same question about a
/// subquery it is deciding where to attach and there should be one match arm per `Expr` variant
/// rather than two.
pub(crate) fn columns_at(
    plan: &Plan,
    expr: ExprRef,
    found: &mut impl FnMut(ExprRef, ColumnBinding),
) {
    plan.read_columns(expr, found);
}

/// Calls `found` for every column one node reads, not counting the nodes under it.
///
/// The node on its own rather than the subtree, because the pass that wants this is asking where a
/// column is read rather than whether it is read anywhere, and the walk down is its own business.
/// The walk itself is [`Plan::node_columns`], because the binder asks the same question about the
/// subtree of a query it is moving over a grouping.
pub(crate) fn node_columns(
    plan: &Plan,
    at: NodeRef,
    found: &mut impl FnMut(ExprRef, ColumnBinding),
) {
    plan.node_columns(at, found);
}

/// Whether asking for this expression twice can give two answers.
///
/// The functions are the ones of [`volatile_function`]: the list that folding refuses to fold,
/// read from the pinned binary's `duckdb_functions()`, and the kernels of the volatile functions of
/// `pg_proc`.
///
/// Copying is where it matters. A pass that moves an expression somewhere else is fine either way,
/// and a pass that writes it down twice has turned one call into two.
pub fn volatile(plan: &Plan, expr: ExprRef) -> bool {
    brew_functions::evaluation::volatile(plan, expr)
}

/// Whether the value for a row is decided by that row on its own.
///
/// The question every pass that moves an expression to a different operator has to answer, because
/// an operator is where the set of rows an expression is evaluated over is decided. An elementwise
/// expression does not care which rows it is evaluated beside, so a pass may put it above a filter
/// or below one and get the same answer for the rows that survive. An aggregate is the opposite: it
/// is a value per group, so a group by with one fewer row in a group answers differently.
///
/// This is not the volatility question. `random()` is elementwise and is not safe to copy, and an
/// aggregate is safe to copy and is not elementwise, so a pass that moves a copy of an expression
/// has to ask both. [`volatile`] is the other one.
///
/// It is false for aggregates and window functions, because both read more than one row. The binder
/// puts either one in its dedicated operator rather than leaving it in a projection, and the check
/// remains here because a pass that treats a window expression as elementwise can push a filter
/// through it and answer the wrong query.
///
/// [`crate::plan::Aggregate`]: crate::plan::Aggregate
pub(crate) fn elementwise(plan: &Plan, expr: ExprRef) -> bool {
    struct Visitor<'a> {
        plan: &'a Plan,
        result: bool,
    }
    impl BoundExprVisitor for Visitor<'_> {
        fn visit_input(&mut self, _: &InputExpr) {
            unreachable!("physical input slots cannot enter logical optimization");
        }
        fn visit_column(&mut self, _: &ColumnExpr) {
            self.result = true;
        }
        fn visit_constant(&mut self, _: &ConstantExpr) {
            self.result = true;
        }
        fn visit_lambda_param(&mut self, _: &LambdaParamExpr) {
            self.result = true;
        }
        fn visit_aggregate(&mut self, _: &AggregateExpr) {
            self.result = false;
        }
        fn visit_window(&mut self, _: &WindowExpr) {
            self.result = false;
        }
        fn visit_cast(&mut self, expr: &CastExpr) {
            self.result = elementwise(self.plan, expr.input);
        }
        fn visit_lambda(&mut self, expr: &LambdaExpr) {
            self.result = elementwise(self.plan, expr.body);
        }
        fn visit_compare(&mut self, expr: &CompareExpr) {
            self.result = elementwise(self.plan, expr.left) && elementwise(self.plan, expr.right);
        }
        fn visit_conjunction(&mut self, expr: &ConjunctionExpr) {
            self.result = all_elementwise(self.plan, expr.children);
        }
        fn visit_function(&mut self, expr: &FunctionExpr) {
            self.result = all_elementwise(self.plan, expr.args);
        }
        fn visit_case(&mut self, expr: &CaseExpr) {
            self.result =
                self.plan.arm_list(expr.arms).iter().all(|arm| {
                    elementwise(self.plan, arm.when) && elementwise(self.plan, arm.then)
                }) && expr.otherwise.is_none_or(|inner| elementwise(self.plan, inner));
        }
        fn visit_extension(&mut self, expr: &dyn Expression) {
            self.result = !expr.is_aggregate(self.plan) && !expr.is_window(self.plan);
        }
    }
    let mut visitor = Visitor { plan, result: false };
    plan.expression(expr).accept(&mut visitor);
    visitor.result
}

/// Whether every expression in the run is elementwise.
fn all_elementwise(plan: &Plan, slice: Slice) -> bool {
    plan.expr_list(slice).iter().all(|&expr| elementwise(plan, expr))
}

/// Whether the expression has the same value for every row.
///
/// It reads no column, calls nothing [`volatile`] and holds no aggregate, so its value is decided
/// before the first row is read. That is a wider question than whether it is already a literal:
/// `CAST('abc' AS INTEGER) > 1` is constant and folding leaves it alone, because a fold that raises
/// is abandoned so that the error still comes from running the query.
///
/// An aggregate is false rather than true. It is one value per group, which is constant within a
/// group and not across the input, and the difference between those two is not one this answer can
/// carry, so it says the safe of the two.
pub(crate) fn constant(plan: &Plan, expr: ExprRef) -> bool {
    struct Visitor<'a> {
        plan: &'a Plan,
        expr: ExprRef,
        result: bool,
    }
    impl BoundExprVisitor for Visitor<'_> {
        fn visit_input(&mut self, _: &InputExpr) {
            unreachable!("physical input slots cannot enter logical optimization");
        }
        fn visit_constant(&mut self, _: &ConstantExpr) {
            self.result = true;
        }
        fn visit_column(&mut self, _: &ColumnExpr) {
            self.result = false;
        }
        fn visit_aggregate(&mut self, _: &AggregateExpr) {
            self.result = false;
        }
        fn visit_window(&mut self, _: &WindowExpr) {
            self.result = false;
        }
        // A parameter is a value per element, and a lambda is not a value at all. Saying neither is
        // constant keeps a pass from folding one out of the call that gives it a meaning.
        fn visit_lambda(&mut self, _: &LambdaExpr) {
            self.result = false;
        }
        fn visit_lambda_param(&mut self, _: &LambdaParamExpr) {
            self.result = false;
        }
        fn visit_cast(&mut self, expr: &CastExpr) {
            self.result = constant(self.plan, expr.input);
        }
        fn visit_compare(&mut self, expr: &CompareExpr) {
            self.result = constant(self.plan, expr.left) && constant(self.plan, expr.right);
        }
        fn visit_conjunction(&mut self, expr: &ConjunctionExpr) {
            self.result = all_constant(self.plan, expr.children);
        }
        fn visit_function(&mut self, expr: &FunctionExpr) {
            self.result = !self.plan.function_volatile(expr.name)
                && !volatile_function(self.plan.string(expr.name))
                && all_constant(self.plan, expr.args);
        }
        fn visit_case(&mut self, expr: &CaseExpr) {
            self.result = self
                .plan
                .arm_list(expr.arms)
                .iter()
                .all(|arm| constant(self.plan, arm.when) && constant(self.plan, arm.then))
                && expr.otherwise.is_none_or(|inner| constant(self.plan, inner));
        }
        fn visit_extension(&mut self, _: &dyn Expression) {
            self.result = brew_expr::ExprAccess::is_constant(self.plan, self.expr);
        }
    }
    let mut visitor = Visitor { plan, expr, result: false };
    plan.expression(expr).accept(&mut visitor);
    visitor.result
}

/// Whether every expression in the run has the same value for every row.
fn all_constant(plan: &Plan, slice: Slice) -> bool {
    plan.expr_list(slice).iter().all(|&expr| constant(plan, expr))
}

/// Whether two expressions are the same expression written out.
///
/// The arena does not share anything, so an expression built twice is two references to two copies
/// and `one == other` is only true when both came from the same place. Transitive predicates need
/// the other question, since the predicate it derives is often one the query already had, and adding
/// a second copy of it would make the pass produce a different plan each time it ran.
///
/// A constant compares by value rather than by reference for the same reason, and a function by the
/// name it resolved to rather than by where that name is interned.
pub(crate) fn same(plan: &Plan, one: ExprRef, other: ExprRef) -> bool {
    alike(plan, one, other, None)
}

/// Whether `other` is `one` once every column `other` reads is put through `map`.
///
/// The question two copies of one subquery ask, where the second copy reads the same tables under
/// indexes of its own. `map` takes a column of `other`'s side to the column of `one`'s side it
/// stands for, and a column it has nothing for makes the two different.
pub(crate) fn same_mapped(
    plan: &Plan,
    one: ExprRef,
    other: ExprRef,
    map: &dyn Fn(ColumnBinding) -> Option<ColumnBinding>,
) -> bool {
    alike(plan, one, other, Some(map))
}

/// Type of the mapping [`alike`] carries, where `None` is every column standing for itself.
type Map<'a> = Option<&'a dyn Fn(ColumnBinding) -> Option<ColumnBinding>>;

fn alike(plan: &Plan, one: ExprRef, other: ExprRef, map: Map<'_>) -> bool {
    if one == other && map.is_none() {
        return true;
    }
    if plan.expr_type(one) != plan.expr_type(other) {
        return false;
    }
    struct Visitor<'a> {
        plan: &'a Plan,
        other: ExprRef,
        map: Map<'a>,
        result: bool,
    }
    impl BoundExprVisitor for Visitor<'_> {
        fn visit_column(&mut self, left: &ColumnExpr) {
            self.result =
                self.plan.expr_as::<ColumnExpr>(self.other).is_some_and(|right| match self.map {
                    None => left.binding == right.binding,
                    Some(map) => map(right.binding) == Some(left.binding),
                });
        }
        fn visit_constant(&mut self, left: &ConstantExpr) {
            self.result = self.plan.expr_as::<ConstantExpr>(self.other).is_some_and(|right| {
                self.plan.value(left.value).identical(self.plan.value(right.value))
            });
        }
        fn visit_cast(&mut self, left: &CastExpr) {
            self.result = self.plan.expr_as::<CastExpr>(self.other).is_some_and(|right| {
                left.try_cast == right.try_cast
                    && alike(self.plan, left.input, right.input, self.map)
            });
        }
        fn visit_compare(&mut self, left: &CompareExpr) {
            self.result = self.plan.expr_as::<CompareExpr>(self.other).is_some_and(|right| {
                left.op == right.op
                    && alike(self.plan, left.left, right.left, self.map)
                    && alike(self.plan, left.right, right.right, self.map)
            });
        }
        fn visit_conjunction(&mut self, left: &ConjunctionExpr) {
            self.result = self.plan.expr_as::<ConjunctionExpr>(self.other).is_some_and(|right| {
                left.op == right.op && same_list(self.plan, left.children, right.children, self.map)
            });
        }
        fn visit_function(&mut self, left: &FunctionExpr) {
            self.result = self.plan.expr_as::<FunctionExpr>(self.other).is_some_and(|right| {
                self.plan.string(left.name) == self.plan.string(right.name)
                    && same_list(self.plan, left.args, right.args, self.map)
            });
        }
        fn visit_aggregate(&mut self, left: &AggregateExpr) {
            self.result = self.plan.expr_as::<AggregateExpr>(self.other).is_some_and(|right| {
                self.plan.string(left.name) == self.plan.string(right.name)
                    && left.distinct == right.distinct
                    && same_list(self.plan, left.args, right.args, self.map)
                    && same_option(self.plan, left.filter, right.filter, self.map)
            });
        }
        fn visit_case(&mut self, left: &CaseExpr) {
            self.result = self.plan.expr_as::<CaseExpr>(self.other).is_some_and(|right| {
                let (left_arms, right_arms) = (
                    self.plan.arm_list(left.arms).to_vec(),
                    self.plan.arm_list(right.arms).to_vec(),
                );
                left_arms.len() == right_arms.len()
                    && left_arms.iter().zip(&right_arms).all(|(l, r)| {
                        alike(self.plan, l.when, r.when, self.map)
                            && alike(self.plan, l.then, r.then, self.map)
                    })
                    && same_option(self.plan, left.otherwise, right.otherwise, self.map)
            });
        }
        fn visit_input(&mut self, _: &InputExpr) {}
        fn visit_window(&mut self, _: &WindowExpr) {}
        fn visit_lambda(&mut self, _: &LambdaExpr) {}
        fn visit_lambda_param(&mut self, _: &LambdaParamExpr) {}
        fn visit_extension(&mut self, left: &dyn Expression) {
            self.result =
                self.map.is_none() && left.equals(self.plan.expression(self.other), self.plan);
        }
    }
    let mut visitor = Visitor { plan, other, map, result: false };
    plan.expression(one).accept(&mut visitor);
    visitor.result
}

/// Whether two runs of expressions are the same run.
fn same_list(plan: &Plan, one: Slice, other: Slice, map: Map<'_>) -> bool {
    let (one, other) = (plan.expr_list(one).to_vec(), plan.expr_list(other).to_vec());
    one.len() == other.len()
        && one.iter().zip(&other).all(|(&left, &right)| alike(plan, left, right, map))
}

/// Whether two optional expressions are the same, counting absent as the same as absent.
fn same_option(plan: &Plan, one: Option<ExprRef>, other: Option<ExprRef>, map: Map<'_>) -> bool {
    match (one, other) {
        (None, None) => true,
        (Some(left), Some(right)) => alike(plan, left, right, map),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use crate::plan as logical;

    use crate::plan::{AggregateExpr, ExprRef, Plan};

    use super::{constant, elementwise, volatile};

    /// The predicate of the filter at the root.
    fn predicate(plan: &Plan) -> ExprRef {
        {
            if let Some(logical::Filter { predicate, .. }) =
                (plan.node(plan.root())).downcast_ref::<logical::Filter>().copied()
            {
                predicate
            } else {
                panic!("the root is not a filter")
            }
        }
    }

    /// A plan whose root is a filter holding `text` over a one column scan.
    fn filtered(text: &str) -> Plan {
        let text = format!("Filter {text}\n  TableScan memory.main.t AS t #0 [a::INTEGER]\n");
        Plan::parse(&text).unwrap_or_else(|error| panic!("{text} did not parse: {error}"))
    }

    #[test]
    fn a_column_is_elementwise_and_is_not_constant() {
        let plan = filtered("(#0.0::INTEGER > 1::INTEGER)::BOOLEAN");
        let predicate = predicate(&plan);
        assert!(elementwise(&plan, predicate));
        assert!(!constant(&plan, predicate));
    }

    #[test]
    fn a_comparison_of_two_literals_is_both() {
        // Written the way an abandoned fold leaves it, which is where a constant predicate over no
        // column actually comes from once the rewriter has been over the plan.
        let plan = filtered("(1::INTEGER > 2::INTEGER)::BOOLEAN");
        let predicate = predicate(&plan);
        assert!(elementwise(&plan, predicate));
        assert!(constant(&plan, predicate));
    }

    #[test]
    fn a_volatile_call_is_elementwise_and_is_not_constant() {
        // The two questions come apart here. `random()` is decided by nothing, which is what makes
        // it not constant, and it is still one call per row, which is what makes it elementwise.
        let plan = filtered("(random()::DOUBLE > 0.5::DOUBLE)::BOOLEAN");
        let predicate = predicate(&plan);
        assert!(volatile(&plan, predicate));
        assert!(elementwise(&plan, predicate));
        assert!(!constant(&plan, predicate));
    }

    #[test]
    fn an_aggregate_is_neither_however_constant_its_arguments_are() {
        let text = concat!(
            "Aggregate #1 groups=[] aggregates=[sum(1::INTEGER)::HUGEINT]\n",
            "  TableScan memory.main.t AS t #0 [a::INTEGER]\n",
        );
        let plan = Plan::parse(text).expect("an aggregate");
        let Some(logical::Aggregate { aggregates, .. }) =
            (plan.node(plan.root())).downcast_ref::<logical::Aggregate>().copied()
        else {
            panic!("the root is not an aggregate");
        };
        let call = plan.expr_list(aggregates)[0];
        assert!(plan.is_expr::<AggregateExpr>(call));
        assert!(!elementwise(&plan, call));
        assert!(!constant(&plan, call));
    }

    #[test]
    fn a_case_answers_for_the_whole_of_itself_and_not_for_the_branch_that_runs() {
        let both =
            filtered("CASE WHEN TRUE::BOOLEAN THEN TRUE::BOOLEAN ELSE FALSE::BOOLEAN END::BOOLEAN");
        assert!(constant(&both, predicate(&both)));
        // One branch reading a column is enough, because which branch runs is a per row answer.
        let one = filtered(
            "CASE WHEN TRUE::BOOLEAN THEN TRUE::BOOLEAN ELSE (#0.0::INTEGER > 1::INTEGER)::BOOLEAN END::BOOLEAN",
        );
        assert!(!constant(&one, predicate(&one)));
        assert!(elementwise(&one, predicate(&one)));
    }
}
