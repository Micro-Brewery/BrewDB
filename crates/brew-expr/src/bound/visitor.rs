//! Unified expression traversal and arena-preserving polymorphic rewriting.
//!
//! Every compiler layer (binder, optimizer, physical planner) traverses and rewrites bound
//! expressions over [`ExprAccess`] / [`ExprArena`]. Both traversal and bottom-up rewriting are
//! 100% polymorphic over [`Expression::for_each_child`] and [`Expression::with_new_children`],
//! covering all built-in structs and custom extensions uniformly with zero enum switches and
//! zero arena allocations for unchanged subtrees.

use brew_common::Result;

use super::{ExprAccess, ExprArena, ExprRef};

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
    let mut control = VisitControl::Continue;
    arena.visit_operands(expr, &mut |child| {
        if control == VisitControl::Continue
            && walk_expr(arena, child, visitor) == VisitControl::Stop
        {
            control = VisitControl::Stop;
        }
    });
    control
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
/// Fully polymorphic over [`Expression::for_each_child`](crate::bound::Expression::for_each_child) and [`Expression::with_new_children`](crate::bound::Expression::with_new_children).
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

    let mut orig_children = Vec::new();
    arena.visit_operands(root, &mut |child| orig_children.push(child));
    let rebuilt = if orig_children.is_empty() {
        root
    } else {
        let mut next_children = Vec::with_capacity(orig_children.len());
        let mut changed = false;
        for &child in &orig_children {
            let next = rewrite_expr(arena, child, rewriter)?;
            changed |= next != child;
            next_children.push(next);
        }
        if !changed {
            root
        } else {
            let cloned = arena.expression(root).clone_expression();
            if let Some(updated) = cloned.with_new_children(arena, &next_children) {
                let ty = arena.expr_type(root).clone();
                let span = arena.expr_span(root);
                arena.add_expression_at(updated, ty, span)
            } else {
                root
            }
        }
    };

    rewriter.post_rewrite(arena, rebuilt)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use brew_common::{LogicalType, Span, Value};
    use brew_vector::Vector;

    use super::*;
    use crate::bound::{
        ColumnBinding, ColumnExpr, CompareExpr, CompareOp, ConjunctionExpr, ConjunctionOp,
        FunctionExpr,
    };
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
        let c0 =
            arena.add_expression(ColumnExpr::new(ColumnBinding::new(1, 0)), LogicalType::BigInt);
        let k1 = arena.add_constant(Value::BigInt(1));
        let cmp = arena.add_expression(
            CompareExpr { op: CompareOp::Equal, left: c0, right: k1 },
            LogicalType::Boolean,
        );
        let c1 =
            arena.add_expression(ColumnExpr::new(ColumnBinding::new(1, 1)), LogicalType::Boolean);
        let children = arena.add_expr_list(&[cmp, c1]);
        let conj = arena.add_expression(
            ConjunctionExpr { op: ConjunctionOp::And, children },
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
        let c0 = arena.add_expression_at(
            ColumnExpr::new(ColumnBinding::new(2, 0)),
            LogicalType::BigInt,
            Span::new(1, 3),
        );
        let k5 = arena.add_constant(Value::BigInt(5));
        let fn_tok = arena.bind_function(bound_fn("my_fn", Volatility::Immutable, false));
        let args = arena.add_expr_list(&[c0]);
        let call = arena.add_expression_at(
            FunctionExpr { name: fn_tok, args },
            LogicalType::BigInt,
            Span::new(0, 10),
        );
        let cmp = arena.add_expression_at(
            CompareExpr { op: CompareOp::Greater, left: call, right: k5 },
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
                if arena.expr_as::<ColumnExpr>(expr) == Some(&ColumnExpr::new(self.from)) {
                    let ty = arena.expr_type(expr).clone();
                    let span = arena.expr_span(expr);
                    Ok(arena.add_expression_at(ColumnExpr::new(self.to), ty, span))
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
        let &CompareExpr { left: new_call, right: new_right, .. } =
            arena.expr_as::<CompareExpr>(rewritten).expect("expected compare");
        assert_eq!(new_right, k5);
        assert_eq!(arena.expr_span(new_call), Span::new(0, 10));
        let &FunctionExpr { name, args } =
            arena.expr_as::<FunctionExpr>(new_call).expect("expected function");
        assert_eq!(name, fn_tok);
        assert!(arena.function(name).is_some());
        let new_arg = arena.expr_list(args)[0];
        assert_eq!(
            arena.expr_as::<ColumnExpr>(new_arg),
            Some(&ColumnExpr::new(ColumnBinding::new(7, 3)))
        );
        arena.validate()?;
        Ok(())
    }

    #[test]
    fn access_helpers_detect_columns_constants_and_volatility() {
        let mut arena = ExprArena::default();
        let k1 = arena.add_constant(Value::BigInt(1));
        let c0 =
            arena.add_expression(ColumnExpr::new(ColumnBinding::new(1, 0)), LogicalType::BigInt);
        let c1 =
            arena.add_expression(ColumnExpr::new(ColumnBinding::new(1, 1)), LogicalType::BigInt);

        let pure_fn = arena.bind_function(bound_fn("pure_f", Volatility::Immutable, false));
        let rand_fn = arena.bind_function(bound_fn("rand_f", Volatility::Volatile, false));

        let args_const = arena.add_expr_list(&[k1]);
        let pure_const = arena
            .add_expression(FunctionExpr { name: pure_fn, args: args_const }, LogicalType::BigInt);
        let rand_const = arena
            .add_expression(FunctionExpr { name: rand_fn, args: args_const }, LogicalType::BigInt);

        let cmp_cols = arena.add_expression(
            CompareExpr { op: CompareOp::Equal, left: c0, right: c1 },
            LogicalType::Boolean,
        );
        let cmp_dup = arena.add_expression(
            CompareExpr { op: CompareOp::Equal, left: c0, right: c0 },
            LogicalType::Boolean,
        );
        let children = arena.add_expr_list(&[cmp_cols, cmp_dup]);
        let conj = arena.add_expression(
            ConjunctionExpr { op: ConjunctionOp::And, children },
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
