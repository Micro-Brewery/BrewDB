//! Unified expression traversal and arena-preserving rewriting.
//!
//! Every compiler layer (binder, optimizer, physical planner) traverses and rewrites bound
//! expressions over [`ExprAccess`] / [`ExprArena`]. Keeping one exhaustive traversal and one
//! bottom-up rewriter here ensures new [`Expr`] variants cannot be silently missed in downstream
//! crates, and guarantees unchanged subtrees perform zero arena allocations.

use brew_common::Result;

use super::{Arm, Expr, ExprAccess, ExprArena, ExprRef, Slice, SortKey};

/// Control flow returned by [`ExprVisitor`] hooks and [`visit_expr`] callbacks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VisitControl {
    /// Continue visiting child expressions and remaining siblings.
    Continue,
    /// Do not descend into this expression's children, but continue visiting siblings.
    SkipChildren,
    /// Halt the entire traversal immediately.
    Stop,
}

/// Read-only pre/post-order visitor over bound expressions in any [`ExprAccess`] arena.
pub trait ExprVisitor {
    /// Called before descending into `expr`'s operands.
    fn pre_visit<A: ExprAccess + ?Sized>(&mut self, _arena: &A, _expr: ExprRef) -> VisitControl {
        VisitControl::Continue
    }

    /// Called after all of `expr`'s operands have been visited.
    ///
    /// Not called if [`Self::pre_visit`] returned [`VisitControl::SkipChildren`] or
    /// [`VisitControl::Stop`], or if any descendant returned [`VisitControl::Stop`].
    fn post_visit<A: ExprAccess + ?Sized>(&mut self, _arena: &A, _expr: ExprRef) -> VisitControl {
        VisitControl::Continue
    }
}

/// Walks `root` in depth-first pre/post order with short-circuit control.
///
/// # Panics
///
/// If `root` or any reachable operand reference is outside `arena`.
pub fn walk_expr<A, V>(arena: &A, root: ExprRef, visitor: &mut V) -> VisitControl
where
    A: ExprAccess + ?Sized,
    V: ExprVisitor + ?Sized,
{
    match visitor.pre_visit(arena, root) {
        VisitControl::Stop => return VisitControl::Stop,
        VisitControl::SkipChildren => return VisitControl::Continue,
        VisitControl::Continue => {}
    }

    let child_control = walk_children(arena, root, visitor);
    if child_control == VisitControl::Stop {
        return VisitControl::Stop;
    }

    match visitor.post_visit(arena, root) {
        VisitControl::Stop => VisitControl::Stop,
        VisitControl::Continue | VisitControl::SkipChildren => VisitControl::Continue,
    }
}

fn walk_children<A, V>(arena: &A, expr: ExprRef, visitor: &mut V) -> VisitControl
where
    A: ExprAccess + ?Sized,
    V: ExprVisitor + ?Sized,
{
    match *arena.expr(expr) {
        Expr::Column(_) | Expr::Input(_) | Expr::Constant(_) | Expr::LambdaParam(_) => {}
        Expr::Cast { input, .. } | Expr::Lambda { body: input, .. } => {
            if walk_expr(arena, input, visitor) == VisitControl::Stop {
                return VisitControl::Stop;
            }
        }
        Expr::Compare { left, right, .. } => {
            if walk_expr(arena, left, visitor) == VisitControl::Stop
                || walk_expr(arena, right, visitor) == VisitControl::Stop
            {
                return VisitControl::Stop;
            }
        }
        Expr::Conjunction { children, .. } | Expr::Function { args: children, .. } => {
            for &child in arena.expr_list(children) {
                if walk_expr(arena, child, visitor) == VisitControl::Stop {
                    return VisitControl::Stop;
                }
            }
        }
        Expr::Aggregate { args, filter, .. } => {
            for &arg in arena.expr_list(args) {
                if walk_expr(arena, arg, visitor) == VisitControl::Stop {
                    return VisitControl::Stop;
                }
            }
            if let Some(inner) = filter
                && walk_expr(arena, inner, visitor) == VisitControl::Stop
            {
                return VisitControl::Stop;
            }
        }
        Expr::Window { args, filter, order, .. } => {
            for &arg in arena.expr_list(args) {
                if walk_expr(arena, arg, visitor) == VisitControl::Stop {
                    return VisitControl::Stop;
                }
            }
            if let Some(inner) = filter
                && walk_expr(arena, inner, visitor) == VisitControl::Stop
            {
                return VisitControl::Stop;
            }
            for key in arena.sort_key_list(order) {
                if walk_expr(arena, key.expr, visitor) == VisitControl::Stop {
                    return VisitControl::Stop;
                }
            }
        }
        Expr::Case { arms, otherwise } => {
            for arm in arena.arm_list(arms) {
                if walk_expr(arena, arm.when, visitor) == VisitControl::Stop
                    || walk_expr(arena, arm.then, visitor) == VisitControl::Stop
                {
                    return VisitControl::Stop;
                }
            }
            if let Some(inner) = otherwise
                && walk_expr(arena, inner, visitor) == VisitControl::Stop
            {
                return VisitControl::Stop;
            }
        }
    }
    VisitControl::Continue
}

/// Visits `root` in pre-order using a closure with [`VisitControl`] short-circuiting.
///
/// # Panics
///
/// If `root` or any reachable operand reference is outside `arena`.
pub fn visit_expr<A, F>(arena: &A, root: ExprRef, visit: &mut F) -> VisitControl
where
    A: ExprAccess + ?Sized,
    F: FnMut(ExprRef) -> VisitControl,
{
    struct FnVisitor<'a, F>(&'a mut F);

    impl<F: FnMut(ExprRef) -> VisitControl> ExprVisitor for FnVisitor<'_, F> {
        fn pre_visit<A: ExprAccess + ?Sized>(&mut self, _arena: &A, expr: ExprRef) -> VisitControl {
            (self.0)(expr)
        }
    }

    let mut adapter = FnVisitor(visit);
    walk_expr(arena, root, &mut adapter)
}

/// Top-down control returned by [`ExprRewriter::pre_rewrite`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RewriteControl {
    /// Rewrite children normally, rebuild if any child changed, then run `post_rewrite`.
    Continue,
    /// Replace this subtree immediately without visiting its children or running `post_rewrite`.
    Replace(ExprRef),
}

/// Arena-preserving bottom-up (with optional top-down short-circuit) expression rewriter.
pub trait ExprRewriter {
    /// Optional top-down hook called before rewriting `expr`'s operands.
    ///
    /// # Errors
    ///
    /// Returns any error raised while inspecting or replacing `expr`.
    fn pre_rewrite(&mut self, _arena: &mut ExprArena, _expr: ExprRef) -> Result<RewriteControl> {
        Ok(RewriteControl::Continue)
    }

    /// Bottom-up hook called after `expr`'s operands have been rewritten (and `expr` has been
    /// rebuilt if any operand changed). Return `expr` unchanged to avoid extra allocations.
    ///
    /// # Errors
    ///
    /// Returns any error raised while transforming `expr`.
    fn post_rewrite(&mut self, _arena: &mut ExprArena, expr: ExprRef) -> Result<ExprRef> {
        Ok(expr)
    }
}

/// Rewrites `root` in `arena`, preserving types, source spans, and bound function leases.
///
/// When neither a descendant nor `rewriter` modifies any node, `root` is returned unchanged and
/// zero entries are appended to `arena`.
///
/// # Errors
///
/// Propagates any error returned by `rewriter`.
///
/// # Panics
///
/// If `root` or any reachable operand reference is outside `arena`.
pub fn rewrite_expr<R: ExprRewriter + ?Sized>(
    arena: &mut ExprArena,
    root: ExprRef,
    rewriter: &mut R,
) -> Result<ExprRef> {
    if let RewriteControl::Replace(replacement) = rewriter.pre_rewrite(arena, root)? {
        return Ok(replacement);
    }

    let current = arena.expr(root).clone();
    let rebuilt = match current {
        Expr::Column(_) | Expr::Input(_) | Expr::Constant(_) | Expr::LambdaParam(_) => root,
        Expr::Cast { input, try_cast } => {
            let next_input = rewrite_expr(arena, input, rewriter)?;
            if next_input == input {
                root
            } else {
                rebuild(arena, root, Expr::Cast { input: next_input, try_cast })
            }
        }
        Expr::Lambda { table, params, body } => {
            let next_body = rewrite_expr(arena, body, rewriter)?;
            if next_body == body {
                root
            } else {
                rebuild(arena, root, Expr::Lambda { table, params, body: next_body })
            }
        }
        Expr::Compare { op, left, right } => {
            let next_left = rewrite_expr(arena, left, rewriter)?;
            let next_right = rewrite_expr(arena, right, rewriter)?;
            if next_left == left && next_right == right {
                root
            } else {
                rebuild(arena, root, Expr::Compare { op, left: next_left, right: next_right })
            }
        }
        Expr::Conjunction { op, children } => {
            let (next_children, changed) = rewrite_expr_list(arena, children, rewriter)?;
            if !changed {
                root
            } else {
                rebuild(arena, root, Expr::Conjunction { op, children: next_children })
            }
        }
        Expr::Function { name, args } => {
            let (next_args, changed) = rewrite_expr_list(arena, args, rewriter)?;
            if !changed {
                root
            } else {
                rebuild(arena, root, Expr::Function { name, args: next_args })
            }
        }
        Expr::Aggregate { name, args, distinct, filter } => {
            let (next_args, args_changed) = rewrite_expr_list(arena, args, rewriter)?;
            let next_filter = match filter {
                Some(inner) => Some(rewrite_expr(arena, inner, rewriter)?),
                None => None,
            };
            if !args_changed && next_filter == filter {
                root
            } else {
                rebuild(
                    arena,
                    root,
                    Expr::Aggregate { name, args: next_args, distinct, filter: next_filter },
                )
            }
        }
        Expr::Window { name, args, distinct, filter, ignore_nulls, order } => {
            let (next_args, args_changed) = rewrite_expr_list(arena, args, rewriter)?;
            let next_filter = match filter {
                Some(inner) => Some(rewrite_expr(arena, inner, rewriter)?),
                None => None,
            };
            let (next_order, order_changed) = rewrite_sort_key_list(arena, order, rewriter)?;
            if !args_changed && next_filter == filter && !order_changed {
                root
            } else {
                rebuild(
                    arena,
                    root,
                    Expr::Window {
                        name,
                        args: next_args,
                        distinct,
                        filter: next_filter,
                        ignore_nulls,
                        order: next_order,
                    },
                )
            }
        }
        Expr::Case { arms, otherwise } => {
            let (next_arms, arms_changed) = rewrite_arm_list(arena, arms, rewriter)?;
            let next_otherwise = match otherwise {
                Some(inner) => Some(rewrite_expr(arena, inner, rewriter)?),
                None => None,
            };
            if !arms_changed && next_otherwise == otherwise {
                root
            } else {
                rebuild(
                    arena,
                    root,
                    Expr::Case { arms: next_arms, otherwise: next_otherwise },
                )
            }
        }
    };

    rewriter.post_rewrite(arena, rebuilt)
}

fn rebuild(arena: &mut ExprArena, original: ExprRef, expr: Expr) -> ExprRef {
    let ty = arena.expr_type(original).clone();
    let span = arena.expr_span(original);
    arena.add_expr_at(expr, ty, span)
}

fn rewrite_expr_list<R: ExprRewriter + ?Sized>(
    arena: &mut ExprArena,
    slice: Slice,
    rewriter: &mut R,
) -> Result<(Slice, bool)> {
    let len = slice.len as usize;
    let mut rewritten: Option<Vec<ExprRef>> = None;
    for index in 0..len {
        let orig = arena.expr_list(slice)[index];
        let next = rewrite_expr(arena, orig, rewriter)?;
        if let Some(list) = &mut rewritten {
            list.push(next);
        } else if next != orig {
            let mut list = Vec::with_capacity(len);
            list.extend_from_slice(&arena.expr_list(slice)[..index]);
            list.push(next);
            rewritten = Some(list);
        }
    }
    if let Some(list) = rewritten {
        Ok((arena.add_expr_list(&list), true))
    } else {
        Ok((slice, false))
    }
}

fn rewrite_sort_key_list<R: ExprRewriter + ?Sized>(
    arena: &mut ExprArena,
    slice: Slice,
    rewriter: &mut R,
) -> Result<(Slice, bool)> {
    let len = slice.len as usize;
    let mut rewritten: Option<Vec<SortKey>> = None;
    for index in 0..len {
        let orig = arena.sort_key_list(slice)[index];
        let next_expr = rewrite_expr(arena, orig.expr, rewriter)?;
        let next = SortKey { expr: next_expr, ..orig };
        if let Some(list) = &mut rewritten {
            list.push(next);
        } else if next_expr != orig.expr {
            let mut list = Vec::with_capacity(len);
            list.extend_from_slice(&arena.sort_key_list(slice)[..index]);
            list.push(next);
            rewritten = Some(list);
        }
    }
    if let Some(list) = rewritten {
        Ok((arena.add_sort_keys(&list), true))
    } else {
        Ok((slice, false))
    }
}

fn rewrite_arm_list<R: ExprRewriter + ?Sized>(
    arena: &mut ExprArena,
    slice: Slice,
    rewriter: &mut R,
) -> Result<(Slice, bool)> {
    let len = slice.len as usize;
    let mut rewritten: Option<Vec<Arm>> = None;
    for index in 0..len {
        let orig = arena.arm_list(slice)[index];
        let next_when = rewrite_expr(arena, orig.when, rewriter)?;
        let next_then = rewrite_expr(arena, orig.then, rewriter)?;
        let next = Arm { when: next_when, then: next_then };
        if let Some(list) = &mut rewritten {
            list.push(next);
        } else if next != orig {
            let mut list = Vec::with_capacity(len);
            list.extend_from_slice(&arena.arm_list(slice)[..index]);
            list.push(next);
            rewritten = Some(list);
        }
    }
    if let Some(list) = rewritten {
        Ok((arena.add_arms(&list), true))
    } else {
        Ok((slice, false))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use brew_common::{LogicalType, Span, Value};
    use brew_vector::Vector;

    use super::*;
    use crate::bound::{ColumnBinding, CompareOp, ConjunctionOp};
    use crate::function::{
        BoundFunction, FunctionDescriptor, FunctionRegistry, ScalarFunction, ScalarFunctionArgs,
        Volatility,
    };

    #[derive(Debug)]
    struct DummyScalar;

    impl ScalarFunction for DummyScalar {
        fn evaluate(&self, _arguments: ScalarFunctionArgs<'_>) -> Result<Vector> {
            unreachable!("unit test never evaluates scalar")
        }
    }

    fn bound_fn(name: &str, volatility: Volatility, side_effects: bool) -> BoundFunction {
        let mut descriptor =
            FunctionDescriptor::scalar(name, vec![LogicalType::BigInt], LogicalType::BigInt);
        descriptor.volatility = volatility;
        descriptor.side_effects = side_effects;
        let mut registry = FunctionRegistry::default();
        registry
            .register_scalar(descriptor.clone(), Arc::new(DummyScalar))
            .expect("register test scalar");
        registry
            .view()
            .resolve_exact(name, &[LogicalType::BigInt])
            .expect("resolve test scalar")
            .expect("test scalar found")
    }

    #[test]
    fn walk_expr_respects_order_skip_and_stop() {
        let mut arena = ExprArena::default();
        let c0 = arena.add_expr(Expr::Column(ColumnBinding::new(1, 0)), LogicalType::BigInt);
        let k1 = arena.add_constant(Value::BigInt(1));
        let cmp = arena.add_expr(
            Expr::Compare { op: CompareOp::Equal, left: c0, right: k1 },
            LogicalType::Boolean,
        );
        let c1 = arena.add_expr(Expr::Column(ColumnBinding::new(1, 1)), LogicalType::Boolean);
        let children = arena.add_expr_list(&[cmp, c1]);
        let conj = arena.add_expr(
            Expr::Conjunction { op: ConjunctionOp::And, children },
            LogicalType::Boolean,
        );

        struct OrderRecorder {
            pre: Vec<ExprRef>,
            post: Vec<ExprRef>,
            skip: Option<ExprRef>,
            stop: Option<ExprRef>,
        }

        impl ExprVisitor for OrderRecorder {
            fn pre_visit<A: ExprAccess + ?Sized>(
                &mut self,
                _arena: &A,
                expr: ExprRef,
            ) -> VisitControl {
                self.pre.push(expr);
                if self.stop == Some(expr) {
                    return VisitControl::Stop;
                }
                if self.skip == Some(expr) {
                    return VisitControl::SkipChildren;
                }
                VisitControl::Continue
            }

            fn post_visit<A: ExprAccess + ?Sized>(
                &mut self,
                _arena: &A,
                expr: ExprRef,
            ) -> VisitControl {
                self.post.push(expr);
                VisitControl::Continue
            }
        }

        let mut full = OrderRecorder { pre: vec![], post: vec![], skip: None, stop: None };
        assert_eq!(walk_expr(&arena, conj, &mut full), VisitControl::Continue);
        assert_eq!(full.pre, vec![conj, cmp, c0, k1, c1]);
        assert_eq!(full.post, vec![c0, k1, cmp, c1, conj]);

        let mut skipped = OrderRecorder { pre: vec![], post: vec![], skip: Some(cmp), stop: None };
        assert_eq!(walk_expr(&arena, conj, &mut skipped), VisitControl::Continue);
        assert_eq!(skipped.pre, vec![conj, cmp, c1]);
        assert_eq!(skipped.post, vec![c1, conj]);

        let mut stopped = OrderRecorder { pre: vec![], post: vec![], skip: None, stop: Some(c0) };
        assert_eq!(walk_expr(&arena, conj, &mut stopped), VisitControl::Stop);
        assert_eq!(stopped.pre, vec![conj, cmp, c0]);
        assert!(stopped.post.is_empty());
    }

    #[test]
    fn rewrite_expr_is_zero_alloc_when_unchanged_and_preserves_metadata_when_changed() -> Result<()>
    {
        let mut arena = ExprArena::default();
        let c0 = arena.add_expr_at(
            Expr::Column(ColumnBinding::new(2, 0)),
            LogicalType::BigInt,
            Span::new(1, 3),
        );
        let k5 = arena.add_constant(Value::BigInt(5));
        let fn_tok = arena.bind_function(bound_fn("my_fn", Volatility::Immutable, false));
        let args = arena.add_expr_list(&[c0]);
        let call = arena.add_expr_at(
            Expr::Function { name: fn_tok, args },
            LogicalType::BigInt,
            Span::new(0, 10),
        );
        let cmp = arena.add_expr_at(
            Expr::Compare { op: CompareOp::Greater, left: call, right: k5 },
            LogicalType::Boolean,
            Span::new(0, 14),
        );

        struct Noop;
        impl ExprRewriter for Noop {}

        let before = arena.expr_count();
        let same = rewrite_expr(&mut arena, cmp, &mut Noop)?;
        assert_eq!(same, cmp);
        assert_eq!(arena.expr_count(), before);

        struct ReplaceColumn {
            from: ColumnBinding,
            to: ColumnBinding,
        }
        impl ExprRewriter for ReplaceColumn {
            fn post_rewrite(&mut self, arena: &mut ExprArena, expr: ExprRef) -> Result<ExprRef> {
                if *arena.expr(expr) == Expr::Column(self.from) {
                    let ty = arena.expr_type(expr).clone();
                    let span = arena.expr_span(expr);
                    Ok(arena.add_expr_at(Expr::Column(self.to), ty, span))
                } else {
                    Ok(expr)
                }
            }
        }

        let mut rewriter =
            ReplaceColumn { from: ColumnBinding::new(2, 0), to: ColumnBinding::new(7, 3) };
        let rewritten = rewrite_expr(&mut arena, cmp, &mut rewriter)?;
        assert_ne!(rewritten, cmp);
        assert_eq!(arena.expr_span(rewritten), Span::new(0, 14));
        assert_eq!(*arena.expr_type(rewritten), LogicalType::Boolean);
        let Expr::Compare { left: new_call, right: new_right, .. } = *arena.expr(rewritten) else {
            panic!("expected compare");
        };
        assert_eq!(new_right, k5);
        assert_eq!(arena.expr_span(new_call), Span::new(0, 10));
        let Expr::Function { name, args } = *arena.expr(new_call) else {
            panic!("expected function");
        };
        assert_eq!(name, fn_tok);
        assert!(arena.function(name).is_some());
        let new_arg = arena.expr_list(args)[0];
        assert_eq!(*arena.expr(new_arg), Expr::Column(ColumnBinding::new(7, 3)));
        arena.validate()?;
        Ok(())
    }

    #[test]
    fn access_helpers_detect_columns_constants_and_volatility() {
        let mut arena = ExprArena::default();
        let k1 = arena.add_constant(Value::BigInt(1));
        let c0 = arena.add_expr(Expr::Column(ColumnBinding::new(1, 0)), LogicalType::BigInt);
        let c1 = arena.add_expr(Expr::Column(ColumnBinding::new(1, 1)), LogicalType::BigInt);

        let pure_fn = arena.bind_function(bound_fn("pure_f", Volatility::Immutable, false));
        let rand_fn = arena.bind_function(bound_fn("rand_f", Volatility::Volatile, false));

        let args_const = arena.add_expr_list(&[k1]);
        let pure_const =
            arena.add_expr(Expr::Function { name: pure_fn, args: args_const }, LogicalType::BigInt);
        let rand_const =
            arena.add_expr(Expr::Function { name: rand_fn, args: args_const }, LogicalType::BigInt);

        let cmp_cols = arena.add_expr(
            Expr::Compare { op: CompareOp::Equal, left: c0, right: c1 },
            LogicalType::Boolean,
        );
        let cmp_dup = arena.add_expr(
            Expr::Compare { op: CompareOp::Equal, left: c0, right: c0 },
            LogicalType::Boolean,
        );
        let children = arena.add_expr_list(&[cmp_cols, cmp_dup]);
        let conj = arena.add_expr(
            Expr::Conjunction { op: ConjunctionOp::And, children },
            LogicalType::Boolean,
        );

        assert!(arena.is_column(c0));
        assert!(!arena.is_column(k1));
        assert!(arena.is_constant(k1));
        assert!(arena.is_constant(pure_const));
        assert!(!arena.is_constant(rand_const));
        assert!(!arena.is_constant(c0));
        assert!(!arena.has_volatile_expr(pure_const));
        assert!(arena.has_volatile_expr(rand_const));
        assert_eq!(
            arena.collect_columns(conj),
            vec![ColumnBinding::new(1, 0), ColumnBinding::new(1, 1)]
        );
    }
}
