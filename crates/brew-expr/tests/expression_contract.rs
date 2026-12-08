//! Contract tests for the DuckDB-aligned [`Expression`] trait, typed expression structs,
//! [`BoundExpr`] view, and custom out-of-crate extension expressions.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use brew_common::{LogicalType, Result, Span, Value};
use brew_expr::function::{
    BoundFunction, ErrorBehavior, FunctionDescriptor, FunctionRegistry, NullBehavior,
    ScalarFunction, ScalarFunctionArgs, Volatility,
};
use brew_expr::{
    AggregateExpr, BoundExprVisitor, CastExpr, ColumnBinding, ColumnExpr, CompareExpr, CompareOp,
    ConjunctionExpr, ConjunctionOp, ConstantExpr, ExprAccess, ExprArena, ExprRef, Expression,
    FunctionExpr, LambdaExpr, LambdaParamExpr, Slice, WindowExpr,
};
use brew_vector::Vector;

#[derive(Debug)]
struct NoopScalar;

impl ScalarFunction for NoopScalar {
    fn evaluate(&self, _arguments: ScalarFunctionArgs<'_>) -> Result<Vector> {
        unreachable!("contract test never executes scalar")
    }
}

fn make_scalar(
    name: &str,
    volatility: Volatility,
    null_behavior: NullBehavior,
    errors: ErrorBehavior,
) -> BoundFunction {
    let mut desc =
        FunctionDescriptor::scalar(name, vec![LogicalType::BigInt], LogicalType::BigInt);
    desc.volatility = volatility;
    desc.null_behavior = null_behavior;
    desc.errors = errors;
    let mut reg = FunctionRegistry::default();
    reg.register_scalar(desc, Arc::new(NoopScalar)).expect("register scalar");
    reg.view()
        .resolve_exact(name, &[LogicalType::BigInt])
        .expect("resolve")
        .expect("registered")
}

#[test]
fn duckdb_expression_semantics_for_builtin_nodes() -> Result<()> {
    let mut arena = ExprArena::default();

    let v42 = arena.add_value(Value::BigInt(42));
    let k42 = arena.add_expression_at(ConstantExpr { value: v42 }, LogicalType::BigInt, Span::new(0, 2));
    let c0 = arena.add_expression(ColumnExpr { binding: ColumnBinding::new(1, 0) }, LogicalType::BigInt);

    // Constant vs Column
    let bk42 = arena.bound_expr(k42);
    assert!(bk42.is::<ConstantExpr>());
    assert_eq!(bk42.kind_name(), "constant");
    assert_eq!(bk42.return_type(), &LogicalType::BigInt);
    assert_eq!(bk42.span(), Span::new(0, 2));
    assert!(bk42.is_scalar());
    assert!(bk42.is_foldable());
    assert!(!bk42.is_volatile());
    assert!(bk42.is_consistent());
    assert!(!bk42.requires_rebind());
    assert!(!bk42.can_throw());
    assert!(!bk42.propagates_null_values());

    let bc0 = arena.bound_expr(c0);
    assert!(bc0.is::<ColumnExpr>());
    assert!(!bc0.is_scalar());
    assert!(!bc0.is_foldable());
    assert!(!bc0.can_throw());

    // Cast vs TryCast
    let cast = arena.add_expression(CastExpr { input: c0, try_cast: false }, LogicalType::Varchar);
    let try_cast = arena.add_expression(CastExpr { input: c0, try_cast: true }, LogicalType::Varchar);
    assert!(arena.bound_expr(cast).propagates_null_values());
    assert!(arena.bound_expr(cast).can_throw());
    assert!(arena.bound_expr(try_cast).propagates_null_values());
    assert!(!arena.bound_expr(try_cast).can_throw());

    // Compare (`=` propagates NULL, `IS NOT DISTINCT FROM` does not)
    let eq = arena.add_expression(
        CompareExpr { op: CompareOp::Equal, left: c0, right: k42 },
        LogicalType::Boolean,
    );
    let not_distinct = arena.add_expression(
        CompareExpr { op: CompareOp::NotDistinctFrom, left: c0, right: k42 },
        LogicalType::Boolean,
    );
    assert!(arena.bound_expr(eq).propagates_null_values());
    assert!(!arena.bound_expr(not_distinct).propagates_null_values());

    // Conjunction never propagates NULL in 3-valued logic
    let children = arena.add_expr_list(&[eq, not_distinct]);
    let conj = arena.add_expression(
        ConjunctionExpr { op: ConjunctionOp::And, children },
        LogicalType::Boolean,
    );
    assert!(!arena.bound_expr(conj).propagates_null_values());

    // Functions: Immutable+Strict vs Stable+CalledOnNull vs Volatile
    let f_pure = arena.bind_function(make_scalar(
        "abs_test",
        Volatility::Immutable,
        NullBehavior::Strict,
        ErrorBehavior::Foldable,
    ));
    let f_stable = arena.bind_function(make_scalar(
        "clock_test",
        Volatility::Stable,
        NullBehavior::CalledOnNull,
        ErrorBehavior::Foldable,
    ));
    let f_volatile = arena.bind_function(make_scalar(
        "rand_test",
        Volatility::Volatile,
        NullBehavior::Strict,
        ErrorBehavior::ExecutionOnly,
    ));

    let k_args = arena.add_expr_list(&[k42]);
    let call_pure =
        arena.add_expression(FunctionExpr { name: f_pure, args: k_args }, LogicalType::BigInt);
    let call_stable =
        arena.add_expression(FunctionExpr { name: f_stable, args: k_args }, LogicalType::BigInt);
    let call_volatile =
        arena.add_expression(FunctionExpr { name: f_volatile, args: k_args }, LogicalType::BigInt);

    assert!(arena.bound_expr(call_pure).is_foldable());
    assert!(arena.bound_expr(call_pure).is_consistent());
    assert!(!arena.bound_expr(call_pure).is_volatile());
    assert!(!arena.bound_expr(call_pure).requires_rebind());
    assert!(arena.bound_expr(call_pure).propagates_null_values());

    assert!(!arena.bound_expr(call_stable).is_foldable());
    assert!(arena.bound_expr(call_stable).is_consistent());
    assert!(!arena.bound_expr(call_stable).is_volatile());
    assert!(arena.bound_expr(call_stable).requires_rebind());
    assert!(!arena.bound_expr(call_stable).propagates_null_values());

    assert!(!arena.bound_expr(call_volatile).is_foldable());
    assert!(!arena.bound_expr(call_volatile).is_consistent());
    assert!(arena.bound_expr(call_volatile).is_volatile());
    assert!(arena.bound_expr(call_volatile).requires_rebind());

    // Aggregate, Window, Lambda detection
    let sum_tok = arena.intern("sum");
    let agg_args = arena.add_expr_list(&[c0]);
    let agg = arena.add_expression(
        AggregateExpr { name: sum_tok, args: agg_args, distinct: false, filter: None },
        LogicalType::BigInt,
    );
    assert!(arena.bound_expr(agg).is_aggregate());
    assert!(!arena.bound_expr(agg).is_scalar());

    let win = arena.add_expression(
        WindowExpr {
            name: sum_tok,
            args: agg_args,
            distinct: false,
            filter: None,
            ignore_nulls: false,
            order: Slice::EMPTY,
        },
        LogicalType::BigInt,
    );
    assert!(arena.bound_expr(win).is_window());
    assert!(!arena.bound_expr(win).is_scalar());

    let p = arena.add_expression(
        LambdaParamExpr { binding: ColumnBinding::new(9, 0) },
        LogicalType::BigInt,
    );
    let pname = arena.intern("x");
    let pnames = arena.add_name_list(&[pname]);
    let lam = arena.add_expression(LambdaExpr { table: 9, params: pnames, body: p }, LogicalType::BigInt);
    assert!(arena.bound_expr(lam).has_lambda());
    assert!(!arena.bound_expr(lam).is_scalar());

    arena.validate()?;
    Ok(())
}

#[test]
fn expression_structural_equality_and_hashing_match_across_refs() {
    let mut arena = ExprArena::default();
    let a1 = arena.add_expression(ColumnExpr { binding: ColumnBinding::new(3, 1) }, LogicalType::BigInt);
    let k1 = arena.add_constant(Value::BigInt(10));
    let cmp1 = arena.add_expression(
        CompareExpr { op: CompareOp::Greater, left: a1, right: k1 },
        LogicalType::Boolean,
    );

    let a2 = arena.add_expression(ColumnExpr { binding: ColumnBinding::new(3, 1) }, LogicalType::BigInt);
    let k2 = arena.add_constant(Value::BigInt(10));
    let cmp2 = arena.add_expression(
        CompareExpr { op: CompareOp::Greater, left: a2, right: k2 },
        LogicalType::Boolean,
    );

    let dyn_access: &dyn ExprAccess = &arena;
    assert!(dyn_access.expression(cmp1).equals(dyn_access.expression(cmp2), dyn_access));
    assert_eq!(arena.bound_expr(cmp1).hash_expr(), arena.bound_expr(cmp2).hash_expr());
    assert!(arena.bound_expr(cmp1).equals(arena.bound_expr(cmp2)));

    // Typed wrapper compares equal to the arena's Expr::Compare node via &dyn Expression
    let typed = CompareExpr { op: CompareOp::Greater, left: a1, right: k1 };
    let typed_dyn: &dyn Expression = &typed;
    assert!(typed_dyn.equals(dyn_access.expression(cmp2), dyn_access));
    assert_eq!(typed_dyn.hash_expr(dyn_access), dyn_access.expression(cmp2).hash_expr(dyn_access));
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CustomBetweenExpr {
    input: ExprRef,
    lower: ExprRef,
    upper: ExprRef,
}

impl Expression for CustomBetweenExpr {
    fn kind_name(&self) -> &'static str {
        "custom_between"
    }

    fn for_each_child(&self, _arena: &dyn ExprAccess, visit: &mut dyn FnMut(ExprRef)) {
        visit(self.input);
        visit(self.lower);
        visit(self.upper);
    }

    fn propagates_null_values(&self, _arena: &dyn ExprAccess) -> bool {
        true
    }

    fn equals(&self, other: &dyn Expression, arena: &dyn ExprAccess) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| {
            arena.same_expr(self.input, rhs.input)
                && arena.same_expr(self.lower, rhs.lower)
                && arena.same_expr(self.upper, rhs.upper)
        })
    }

    fn hash_expr(&self, arena: &dyn ExprAccess) -> u64 {
        let mut h = DefaultHasher::new();
        self.kind_name().hash(&mut h);
        arena.expression(self.input).hash_expr(arena).hash(&mut h);
        arena.expression(self.lower).hash_expr(arena).hash(&mut h);
        arena.expression(self.upper).hash_expr(arena).hash(&mut h);
        h.finish()
    }

    fn validate(&self, _arena: &ExprArena, _reference: ExprRef) -> Result<()> {
        Ok(())
    }

    fn format_expr(
        &self,
        _arena: &dyn ExprAccess,
        _reference: ExprRef,
        out: &mut dyn std::fmt::Write,
    ) -> std::fmt::Result {
        write!(out, "custom_between({}, {}, {})", self.input, self.lower, self.upper)
    }

    fn with_new_children(
        &self,
        _arena: &mut ExprArena,
        children: &[ExprRef],
    ) -> Option<Box<dyn Expression>> {
        if children.len() == 3 {
            Some(Box::new(Self { input: children[0], lower: children[1], upper: children[2] }))
        } else {
            None
        }
    }
}

#[test]
fn custom_extension_expression_stored_in_arena_works_polymorphically() -> Result<()> {
    let mut arena = ExprArena::default();
    let lo = arena.add_constant(Value::BigInt(1));
    let hi = arena.add_constant(Value::BigInt(10));
    let val = arena.add_constant(Value::BigInt(5));
    let col = arena.add_expression_at(
        ColumnExpr { binding: ColumnBinding::new(0, 0) },
        LogicalType::BigInt,
        Span::new(4, 5),
    );

    // Built-in expressions are stored as concrete typed structs and can be downcast directly.
    assert!(arena.expression(col).downcast_ref::<ColumnExpr>().is_some());
    assert!(arena.expression(val).downcast_ref::<ConstantExpr>().is_some());

    // Custom extensions live directly in ExprArena's typed pool (zero per-node heap allocation).
    let ext_foldable = arena.add_expression(
        CustomBetweenExpr { input: val, lower: lo, upper: hi },
        LogicalType::Boolean,
    );
    let ext_foldable_dup = arena.add_expression(
        Box::new(CustomBetweenExpr { input: val, lower: lo, upper: hi }) as Box<dyn Expression>,
        LogicalType::Boolean,
    );
    let ext_col = arena.add_expression(
        CustomBetweenExpr { input: col, lower: lo, upper: hi },
        LogicalType::Boolean,
    );

    assert!(arena.is_expr::<CustomBetweenExpr>(ext_foldable));
    assert!(arena.expression(ext_foldable).downcast_ref::<CustomBetweenExpr>().is_some());
    // Visitor dispatches built-ins to typed visit_* and extensions to visit_extension.
    struct TagVisitor {
        tag: &'static str,
    }
    impl BoundExprVisitor for TagVisitor {
        fn visit_column(&mut self, _: &ColumnExpr) {
            self.tag = "column";
        }
        fn visit_input(&mut self, _: &brew_expr::InputExpr) {}
        fn visit_constant(&mut self, _: &ConstantExpr) {}
        fn visit_cast(&mut self, _: &CastExpr) {}
        fn visit_compare(&mut self, _: &CompareExpr) {}
        fn visit_conjunction(&mut self, _: &ConjunctionExpr) {}
        fn visit_function(&mut self, _: &FunctionExpr) {}
        fn visit_aggregate(&mut self, _: &AggregateExpr) {}
        fn visit_window(&mut self, _: &WindowExpr) {}
        fn visit_case(&mut self, _: &brew_expr::CaseExpr) {}
        fn visit_lambda(&mut self, _: &LambdaExpr) {}
        fn visit_lambda_param(&mut self, _: &LambdaParamExpr) {}
        fn visit_extension(&mut self, expr: &dyn Expression) {
            if expr.downcast_ref::<CustomBetweenExpr>().is_some() {
                self.tag = "custom_between";
            }
        }
    }
    let mut tv = TagVisitor { tag: "" };
    arena.bound_expr(col).accept(&mut tv);
    assert_eq!(tv.tag, "column");
    arena.bound_expr(ext_foldable).accept(&mut tv);
    assert_eq!(tv.tag, "custom_between");

    assert!(arena.bound_expr(ext_foldable).is_foldable());
    assert!(arena.bound_expr(ext_foldable).propagates_null_values());
    assert!(!arena.bound_expr(ext_foldable).can_throw());
    assert!(arena.same_expr(ext_foldable, ext_foldable_dup));
    assert_eq!(
        arena.bound_expr(ext_foldable).hash_expr(),
        arena.bound_expr(ext_foldable_dup).hash_expr()
    );

    assert!(!arena.bound_expr(ext_col).is_foldable());
    assert!(!arena.same_expr(ext_foldable, ext_col));
    assert_eq!(arena.expr_span(ext_col), Span::new(4, 5));
    assert_eq!(arena.collect_columns(ext_col), vec![ColumnBinding::new(0, 0)]);

    // Cloning the arena preserves concrete custom pools and all indices.
    let cloned_arena = arena.clone();
    assert!(cloned_arena.expression(ext_col).downcast_ref::<CustomBetweenExpr>().is_some());
    assert!(cloned_arena.same_expr(ext_foldable, ext_foldable_dup));

    // Rewriting children inside a custom extension uses with_new_children and preserves type/span.
    struct ReplaceCol {
        from: ExprRef,
        to: ExprRef,
    }
    impl brew_expr::ExprRewriter for ReplaceCol {
        fn post_rewrite(&mut self, _arena: &mut ExprArena, expr: ExprRef) -> Result<ExprRef> {
            Ok(if expr == self.from { self.to } else { expr })
        }
    }
    let rewritten =
        brew_expr::rewrite_expr(&mut arena, ext_col, &mut ReplaceCol { from: col, to: val })?;
    assert_ne!(rewritten, ext_col);
    assert!(arena.same_expr(rewritten, ext_foldable));
    assert_eq!(arena.expr_span(rewritten), Span::new(4, 5));

    arena.validate()?;
    Ok(())
}
