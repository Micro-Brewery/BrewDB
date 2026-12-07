//! Polymorphic bound expression contract (`Expression`), `BoundExprVisitor`, and `BoundExpr`.
//!
//! Mirroring [`brew_parser::ParsedExpression`] and `brew_logical_planner::LogicalOperator`, there
//! is no closed `enum Expr` or parallel `ExpressionClass` enum. Each of the 12 built-in bound
//! expression shapes in [`super::expressions`] directly implements [`Expression`] and dispatches
//! to [`BoundExprVisitor`] via static double dispatch (`accept`). Custom extension expressions
//! implement [`Expression`] and route automatically to [`BoundExprVisitor::visit_extension`].

use std::any::Any;
use std::collections::hash_map::DefaultHasher;
use std::fmt::Debug;
use std::hash::{Hash, Hasher};

use brew_common::{Error, LogicalType, Result, Span, Value};

use super::expressions::{
    AggregateExpr, CaseExpr, CastExpr, ColumnExpr, CompareExpr, ConjunctionExpr, ConstantExpr,
    FunctionExpr, InputExpr, LambdaExpr, LambdaParamExpr, WindowExpr,
};
use super::{ExprAccess, ExprArena, ExprRef, Slice};

/// Object-safe cloning, trait-object coercion, and owned arena insertion for [`Expression`]
/// implementations, without requiring per-node heap allocation inside [`ExprArena`].
#[doc(hidden)]
pub trait CloneExpression {
    /// Borrows this concrete expression as `&dyn Expression`.
    fn as_expression(&self) -> &dyn Expression;
    /// Clones this expression behind a boxed trait object (`DuckDB::Copy`).
    fn clone_expression(&self) -> Box<dyn Expression>;
    /// Moves this boxed expression into `arena`'s concrete typed pool.
    fn insert_owned(
        self: Box<Self>,
        arena: &mut ExprArena,
        ty: LogicalType,
        span: Span,
    ) -> ExprRef;
}

impl<T: Expression + Clone> CloneExpression for T {
    fn as_expression(&self) -> &dyn Expression {
        self
    }

    fn clone_expression(&self) -> Box<dyn Expression> {
        Box::new(self.clone())
    }

    fn insert_owned(
        self: Box<Self>,
        arena: &mut ExprArena,
        ty: LogicalType,
        span: Span,
    ) -> ExprRef {
        arena.insert_expression(*self, ty, span)
    }
}

/// Visitor over all 12 built-in bound [`Expression`] structs plus open extension expressions.
///
/// Gives constant evaluators, printers, physical expression compilers, and optimizers
/// compile-time exhaustiveness and zero-`HashMap` static double dispatch across all built-in
/// expression types while keeping [`Self::visit_extension`] open for custom expressions.
pub trait BoundExprVisitor {
    /// Visits a bound column reference (`ColumnExpr`).
    fn visit_column(&mut self, expr: &ColumnExpr);
    /// Visits a physical input slot reference (`InputExpr`).
    fn visit_input(&mut self, expr: &InputExpr);
    /// Visits a bound constant (`ConstantExpr`).
    fn visit_constant(&mut self, expr: &ConstantExpr);
    /// Visits a bound cast (`CastExpr`).
    fn visit_cast(&mut self, expr: &CastExpr);
    /// Visits a bound binary comparison (`CompareExpr`).
    fn visit_compare(&mut self, expr: &CompareExpr);
    /// Visits a bound `AND` / `OR` conjunction (`ConjunctionExpr`).
    fn visit_conjunction(&mut self, expr: &ConjunctionExpr);
    /// Visits a bound scalar function call (`FunctionExpr`).
    fn visit_function(&mut self, expr: &FunctionExpr);
    /// Visits a bound aggregate call (`AggregateExpr`).
    fn visit_aggregate(&mut self, expr: &AggregateExpr);
    /// Visits a bound window call (`WindowExpr`).
    fn visit_window(&mut self, expr: &WindowExpr);
    /// Visits a bound searched `CASE` expression (`CaseExpr`).
    fn visit_case(&mut self, expr: &CaseExpr);
    /// Visits a bound inline lambda (`LambdaExpr`).
    fn visit_lambda(&mut self, expr: &LambdaExpr);
    /// Visits a bound lambda parameter reference (`LambdaParamExpr`).
    fn visit_lambda_param(&mut self, expr: &LambdaParamExpr);
    /// Visits a custom out-of-crate [`Expression`] extension.
    fn visit_extension(&mut self, expr: &dyn Expression);
}

/// Polymorphic contract for a bound expression node (aligned with DuckDB's `Expression`).
///
/// Built-in typed structs (`ColumnExpr`, `CastExpr`, `FunctionExpr`, ...) as well as custom
/// extension expressions implement this trait and are stored contiguously in [`ExprArena`], so
/// binder, optimizer, CSE, and planner passes can query expression semantics uniformly without
/// duplicating variant switches.
pub trait Expression: Any + Debug + Send + Sync + CloneExpression {
    /// Canonical lowercase kind name used in diagnostics and EXPLAIN output.
    fn kind_name(&self) -> &'static str;

    /// Visits each direct child operand expression in semantic order.
    fn for_each_child(&self, arena: &dyn ExprAccess, visit: &mut dyn FnMut(ExprRef));

    /// Dispatches this bound expression to a [`BoundExprVisitor`] via static double dispatch.
    ///
    /// Built-in expressions override this to call their typed `visit_*` method; custom
    /// out-of-crate expressions automatically route to [`BoundExprVisitor::visit_extension`].
    fn accept(&self, visitor: &mut dyn BoundExprVisitor) {
        visitor.visit_extension(self.as_expression());
    }

    /// Whether this expression is or contains an aggregate call (`DuckDB::IsAggregate`).
    fn is_aggregate(&self, arena: &dyn ExprAccess) -> bool {
        let mut found = false;
        self.for_each_child(arena, &mut |child| {
            if !found && arena.expression(child).is_aggregate(arena) {
                found = true;
            }
        });
        found
    }

    /// Whether this expression is or contains a window call (`DuckDB::IsWindow`).
    fn is_window(&self, arena: &dyn ExprAccess) -> bool {
        let mut found = false;
        self.for_each_child(arena, &mut |child| {
            if !found && arena.expression(child).is_window(arena) {
                found = true;
            }
        });
        found
    }

    /// Whether this expression is row-independent: contains no column reference, physical input
    /// slot, lambda, lambda parameter, aggregate, or window (`DuckDB::IsScalar`).
    fn is_scalar(&self, arena: &dyn ExprAccess) -> bool {
        let mut scalar = true;
        self.for_each_child(arena, &mut |child| {
            if scalar && !arena.expression(child).is_scalar(arena) {
                scalar = false;
            }
        });
        scalar
    }

    /// Whether this expression is or contains a lambda or lambda parameter.
    fn has_lambda(&self, arena: &dyn ExprAccess) -> bool {
        let mut found = false;
        self.for_each_child(arena, &mut |child| {
            if !found && arena.expression(child).has_lambda(arena) {
                found = true;
            }
        });
        found
    }

    /// Whether evaluating this expression is non-deterministic or has side effects
    /// (`DuckDB::IsVolatile`).
    fn is_volatile(&self, arena: &dyn ExprAccess) -> bool {
        let mut volatile = false;
        self.for_each_child(arena, &mut |child| {
            if !volatile && arena.expression(child).is_volatile(arena) {
                volatile = true;
            }
        });
        volatile
    }

    /// Whether this expression produces the same result for the same input within one query
    /// execution (`DuckDB::IsConsistent`). Both `Immutable` and `Stable` functions without side
    /// effects are consistent within a query; `Volatile` or side-effecting calls are not.
    fn is_consistent(&self, arena: &dyn ExprAccess) -> bool {
        !self.is_volatile(arena)
    }

    /// Whether a cached prepared statement containing this expression must rebind across
    /// executions (`DuckDB::RequiresRebind`), for example `Stable` session/clock calls or
    /// `Volatile` calls.
    fn requires_rebind(&self, arena: &dyn ExprAccess) -> bool {
        let mut rebind = false;
        self.for_each_child(arena, &mut |child| {
            if !rebind && arena.expression(child).requires_rebind(arena) {
                rebind = true;
            }
        });
        rebind
    }

    /// Whether a `NULL` in any direct operand guarantees a `NULL` result
    /// (`DuckDB::PropagatesNullValues`). Used by outer-join simplification and null rejection.
    fn propagates_null_values(&self, _arena: &dyn ExprAccess) -> bool {
        false
    }

    /// Whether this expression can be constant-folded before execution (`DuckDB::IsFoldable`).
    fn is_foldable(&self, arena: &dyn ExprAccess) -> bool {
        self.is_scalar(arena)
            && !self.is_volatile(arena)
            && !self.requires_rebind(arena)
            && !self.is_aggregate(arena)
            && !self.is_window(arena)
            && !self.has_lambda(arena)
    }

    /// Whether evaluating this expression may raise a runtime error (`DuckDB::CanThrow`).
    fn can_throw(&self, arena: &dyn ExprAccess) -> bool {
        let mut throws = false;
        self.for_each_child(arena, &mut |child| {
            if !throws && arena.expression(child).can_throw(arena) {
                throws = true;
            }
        });
        throws
    }

    /// Structural equality against `other` within `arena` (`DuckDB::Equals`), independent of
    /// `ExprRef` index.
    fn equals(&self, other: &dyn Expression, arena: &dyn ExprAccess) -> bool;

    /// Structural hash consistent with [`Self::equals`] (`DuckDB::Hash`), for CSE and expression
    /// deduplication.
    fn hash_expr(&self, arena: &dyn ExprAccess) -> u64;

    /// Validates local structural and type invariants when stored at `reference` in `arena`.
    ///
    /// # Errors
    ///
    /// Returns an internal error if this expression violates arena invariants.
    fn validate(&self, arena: &ExprArena, reference: ExprRef) -> Result<()>;

    /// Formats this expression for logical `EXPLAIN` output.
    ///
    /// # Errors
    ///
    /// Returns a formatting error if writing to `out` fails.
    fn format_expr(
        &self,
        _arena: &dyn ExprAccess,
        _reference: ExprRef,
        out: &mut dyn std::fmt::Write,
    ) -> std::fmt::Result {
        write!(out, "<{}>", self.kind_name())
    }

    /// Rebuilds this expression with rewritten child references, in the same order emitted by
    /// [`Self::for_each_child`].
    ///
    /// Both built-in composite expressions and custom extension expressions that own child
    /// [`ExprRef`]s implement this so [`rewrite_expr`](super::rewrite_expr) is fully polymorphic.
    fn with_new_children(
        &self,
        _arena: &mut ExprArena,
        _children: &[ExprRef],
    ) -> Option<Box<dyn Expression>> {
        None
    }
}

impl dyn Expression + '_ {
    /// Whether this expression has concrete type `T`.
    #[must_use]
    pub fn is<T: Expression>(&self) -> bool {
        (self as &dyn Any).is::<T>()
    }

    /// Downcasts to concrete expression type `T`.
    #[must_use]
    pub fn downcast_ref<T: Expression>(&self) -> Option<&T> {
        (self as &dyn Any).downcast_ref::<T>()
    }

    /// Downcasts mutably to concrete expression type `T`.
    #[must_use]
    pub fn downcast_mut<T: Expression>(&mut self) -> Option<&mut T> {
        (self as &mut dyn Any).downcast_mut::<T>()
    }
}

impl Clone for Box<dyn Expression> {
    fn clone(&self) -> Self {
        (**self).clone_expression()
    }
}

/// Ergonomic handle pairing a bound [`ExprRef`] with its owning [`ExprAccess`] arena.
///
/// Mirrors DuckDB's `Expression` pointer carrying `return_type`, `query_location` (`span`), and
/// every semantic query (`is_foldable`, `propagates_null_values`, `can_throw`, `equals`,
/// `hash_expr`) without copying or heap allocation.
#[derive(Clone, Copy)]
pub struct BoundExpr<'a> {
    arena: &'a dyn ExprAccess,
    reference: ExprRef,
}

impl Debug for BoundExpr<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BoundExpr")
            .field("reference", &self.reference)
            .field("expr", &self.as_expression())
            .field("return_type", self.return_type())
            .field("span", &self.span())
            .finish()
    }
}

impl<'a> BoundExpr<'a> {
    /// Creates a handle for `reference` inside `arena`.
    #[must_use]
    pub fn new(arena: &'a dyn ExprAccess, reference: ExprRef) -> Self {
        Self { arena, reference }
    }

    /// Arena handle of this bound expression.
    #[must_use]
    pub fn reference(&self) -> ExprRef {
        self.reference
    }

    /// Underlying polymorphic [`Expression`] trait object.
    #[must_use]
    pub fn as_expression(&self) -> &'a dyn Expression {
        self.arena.expression(self.reference)
    }

    /// Whether this expression has concrete type `T`.
    #[must_use]
    pub fn is<T: Expression>(&self) -> bool {
        self.as_expression().is::<T>()
    }

    /// Downcasts to concrete expression type `T`.
    #[must_use]
    pub fn downcast_ref<T: Expression>(&self) -> Option<&'a T> {
        self.as_expression().downcast_ref::<T>()
    }

    /// Dispatches this bound expression to a [`BoundExprVisitor`].
    pub fn accept(&self, visitor: &mut dyn BoundExprVisitor) {
        self.as_expression().accept(visitor);
    }

    /// Evaluated return type (`DuckDB::Expression::GetReturnType`).
    #[must_use]
    pub fn return_type(&self) -> &'a LogicalType {
        self.arena.expr_type(self.reference)
    }

    /// Source span (`DuckDB::BaseExpression::GetQueryLocation`).
    #[must_use]
    pub fn span(&self) -> Span {
        self.arena.expr_span(self.reference)
    }

    /// Canonical lowercase kind name.
    #[must_use]
    pub fn kind_name(&self) -> &'static str {
        self.as_expression().kind_name()
    }

    /// Visits every direct child as a [`BoundExpr`].
    pub fn for_each_child(&self, mut visit: impl FnMut(BoundExpr<'a>)) {
        let arena = self.arena;
        self.as_expression().for_each_child(arena, &mut |child| {
            visit(BoundExpr::new(arena, child));
        });
    }

    /// Whether this expression is or contains an aggregate call.
    #[must_use]
    pub fn is_aggregate(&self) -> bool {
        self.as_expression().is_aggregate(self.arena)
    }

    /// Whether this expression is or contains a window call.
    #[must_use]
    pub fn is_window(&self) -> bool {
        self.as_expression().is_window(self.arena)
    }

    /// Whether this expression is row-independent (`DuckDB::IsScalar`).
    #[must_use]
    pub fn is_scalar(&self) -> bool {
        self.as_expression().is_scalar(self.arena)
    }

    /// Whether this expression is or contains a lambda or lambda parameter.
    #[must_use]
    pub fn has_lambda(&self) -> bool {
        self.as_expression().has_lambda(self.arena)
    }

    /// Whether evaluating this expression is non-deterministic or has side effects.
    #[must_use]
    pub fn is_volatile(&self) -> bool {
        self.as_expression().is_volatile(self.arena)
    }

    /// Whether this expression returns the same value for equal inputs within one query.
    #[must_use]
    pub fn is_consistent(&self) -> bool {
        self.as_expression().is_consistent(self.arena)
    }

    /// Whether a cached prepared plan containing this expression must rebind across executions.
    #[must_use]
    pub fn requires_rebind(&self) -> bool {
        self.as_expression().requires_rebind(self.arena)
    }

    /// Whether a `NULL` in any direct operand guarantees a `NULL` result.
    #[must_use]
    pub fn propagates_null_values(&self) -> bool {
        self.as_expression().propagates_null_values(self.arena)
    }

    /// Whether this expression can be constant-folded before execution.
    #[must_use]
    pub fn is_foldable(&self) -> bool {
        self.as_expression().is_foldable(self.arena)
    }

    /// Whether evaluating this expression may raise a runtime error.
    #[must_use]
    pub fn can_throw(&self) -> bool {
        self.as_expression().can_throw(self.arena)
    }

    /// Full DuckDB-style expression equality: checks both return type and structural shape.
    #[must_use]
    pub fn equals(&self, other: BoundExpr<'_>) -> bool {
        self.return_type() == other.return_type()
            && self.as_expression().equals(other.as_expression(), self.arena)
    }

    /// Structural hash combining return type and expression shape.
    #[must_use]
    pub fn hash_expr(&self) -> u64 {
        let mut hasher = DefaultHasher::new();
        hash_logical_type(self.return_type(), &mut hasher);
        self.as_expression().hash_expr(self.arena).hash(&mut hasher);
        hasher.finish()
    }
}

// ---------------------------------------------------------------------------
// Shared structural helpers used by the 12 built-in expressions
// ---------------------------------------------------------------------------

pub(super) fn same_expr_lists(
    arena: &dyn ExprAccess,
    left_slice: Slice,
    right_slice: Slice,
) -> bool {
    let left_items = arena.expr_list(left_slice);
    let right_items = arena.expr_list(right_slice);
    left_items.len() == right_items.len()
        && left_items.iter().zip(right_items).all(|(&l, &r)| arena.same_expr(l, r))
}

pub(super) fn hash_child(arena: &dyn ExprAccess, reference: ExprRef, hasher: &mut impl Hasher) {
    hash_logical_type(arena.expr_type(reference), hasher);
    arena.expression(reference).hash_expr(arena).hash(hasher);
}

pub(super) fn hash_logical_type(ty: &LogicalType, hasher: &mut impl Hasher) {
    std::mem::discriminant(ty).hash(hasher);
    format!("{ty:?}").hash(hasher);
}

pub(super) fn hash_value(value: &Value, hasher: &mut impl Hasher) {
    std::mem::discriminant(value).hash(hasher);
    match value {
        Value::Null => {}
        Value::Boolean(b) => b.hash(hasher),
        Value::TinyInt(v) => v.hash(hasher),
        Value::SmallInt(v) => v.hash(hasher),
        Value::Integer(v) => v.hash(hasher),
        Value::BigInt(v) => v.hash(hasher),
        Value::HugeInt(v) => v.hash(hasher),
        Value::UTinyInt(v) => v.hash(hasher),
        Value::USmallInt(v) => v.hash(hasher),
        Value::UInteger(v) => v.hash(hasher),
        Value::UBigInt(v) => v.hash(hasher),
        Value::UHugeInt(v) => v.hash(hasher),
        Value::Float(v) => v.to_bits().hash(hasher),
        Value::Double(v) => v.to_bits().hash(hasher),
        Value::Varchar(s) => s.hash(hasher),
        Value::Blob(b) => b.hash(hasher),
        other => format!("{other:?}").hash(hasher),
    }
}

pub(super) fn validate_backwards(owner: ExprRef, operand: ExprRef) -> Result<()> {
    if operand < owner {
        Ok(())
    } else {
        Err(Error::internal(format!(
            "expression {owner} refers to expression {operand}, which is not behind it"
        )))
    }
}
