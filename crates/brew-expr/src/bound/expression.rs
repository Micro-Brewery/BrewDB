//! Polymorphic bound expression contract (aligned with DuckDB's `Expression`).
//!
//! Mirroring [`LogicalOperator`] in the logical planner and [`PhysicalOperator`] in the physical
//! planner, [`Expression`] gives every bound expression node — both the built-in variants stored
//! in [`ExprArena`] and custom extension expressions — one uniform semantic interface:
//! classification, child traversal, aggregate/window/scalar/lambda detection, volatility,
//! query-consistency, rebind requirement, SQL NULL propagation, constant foldability, throwability,
//! structural equality, structural hashing, and validation.

use std::any::Any;
use std::collections::hash_map::DefaultHasher;
use std::fmt::Debug;
use std::hash::{Hash, Hasher};

use brew_common::{Error, LogicalType, Result, Span, Value};

use super::{
    Arm, ColumnBinding, CompareOp, ConjunctionOp, Expr, ExprAccess, ExprArena, ExprRef, Slice,
    SortKey, StrRef, ValueRef,
};
use crate::function::{ErrorBehavior, NullBehavior, Volatility};

/// Coarse expression class (aligned with DuckDB's `ExpressionClass`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ExpressionClass {
    /// Reference to an operator's logical output column (`Expr::Column`).
    BoundColumnRef,
    /// Reference to a physical input batch slot (`Expr::Input`).
    BoundReference,
    /// Literal, folded constant, or bound parameter (`Expr::Constant`).
    BoundConstant,
    /// Type cast (`Expr::Cast`).
    BoundCast,
    /// Binary comparison (`Expr::Compare`).
    BoundComparison,
    /// Multi-way `AND` / `OR` conjunction (`Expr::Conjunction`).
    BoundConjunction,
    /// Scalar function call (`Expr::Function`).
    BoundFunction,
    /// Aggregate function call (`Expr::Aggregate`).
    BoundAggregate,
    /// Window function call (`Expr::Window`).
    BoundWindow,
    /// Searched `CASE` expression (`Expr::Case`).
    BoundCase,
    /// Inline lambda function (`Expr::Lambda`).
    BoundLambda,
    /// Lambda parameter reference (`Expr::LambdaParam`).
    BoundLambdaRef,
    /// Custom or extension expression outside the built-in arena variants.
    Extension,
}

/// Object-safe cloning and owned arena insertion for [`Expression`] implementations, without
/// requiring per-node heap allocation inside [`ExprArena`].
#[doc(hidden)]
pub trait CloneExpression {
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

/// Polymorphic contract for a bound expression node (aligned with DuckDB's `Expression`).
///
/// Built-in typed structs (`ColumnExpr`, `CastExpr`, `FunctionExpr`, ...) as well as custom
/// extension expressions implement this trait and are stored contiguously in [`ExprArena`], so
/// binder, optimizer, CSE, and planner passes can query expression semantics uniformly without
/// duplicating variant switches.
pub trait Expression: Any + Debug + Send + Sync + CloneExpression {
    /// Coarse class identifying the family of this expression.
    fn expression_class(&self) -> ExpressionClass;

    /// Canonical lowercase kind name used in diagnostics and EXPLAIN output.
    fn kind_name(&self) -> &'static str;

    /// Visits each direct child operand expression in semantic order.
    fn for_each_child(&self, arena: &dyn ExprAccess, visit: &mut dyn FnMut(ExprRef));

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

    /// Projects a built-in expression node to its lightweight [`Expr`] enum view.
    ///
    /// Custom extension expressions return `None`, causing [`ExprAccess::expr`] to yield
    /// [`Expr::Extension`].
    fn to_builtin(&self) -> Option<Expr> {
        None
    }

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
    /// Custom extension expressions that own child [`ExprRef`]s should override this so
    /// [`rewrite_expr`](super::rewrite_expr) can rebuild them after child rewrites.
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

    /// Coarse expression class.
    #[must_use]
    pub fn expression_class(&self) -> ExpressionClass {
        self.as_expression().expression_class()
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
// Concrete typed expression structs (aligned with DuckDB's Bound*Expression)
// ---------------------------------------------------------------------------

/// Bound column reference (`DuckDB::BoundColumnRefExpression`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ColumnExpr {
    /// Column identity `(table, column)`.
    pub binding: ColumnBinding,
}

/// Physical input slot reference (`DuckDB::BoundReferenceExpression`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct InputExpr {
    /// Positional slot in the physical input batch.
    pub index: u32,
}

/// Bound constant literal or parameter (`DuckDB::BoundConstantExpression`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ConstantExpr {
    /// Constant value reference in the arena value pool.
    pub value: ValueRef,
}

/// Bound type cast (`DuckDB::BoundCastExpression`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CastExpr {
    /// Input expression being cast.
    pub input: ExprRef,
    /// Whether failed casts yield `NULL` instead of raising an error.
    pub try_cast: bool,
}

/// Bound binary comparison (`DuckDB::BoundComparisonExpression`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CompareExpr {
    /// Comparison operator.
    pub op: CompareOp,
    /// Left operand.
    pub left: ExprRef,
    /// Right operand.
    pub right: ExprRef,
}

/// Bound `AND` / `OR` conjunction (`DuckDB::BoundConjunctionExpression`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ConjunctionExpr {
    /// Conjunction connective.
    pub op: ConjunctionOp,
    /// Two or more operands in the arena expression list pool.
    pub children: Slice,
}

/// Bound scalar function call (`DuckDB::BoundFunctionExpression`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FunctionExpr {
    /// Arena function identity token.
    pub name: StrRef,
    /// Argument slice in the arena expression list pool.
    pub args: Slice,
}

/// Bound aggregate function call (`DuckDB::BoundAggregateExpression`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AggregateExpr {
    /// Arena function identity token.
    pub name: StrRef,
    /// Argument slice in the arena expression list pool.
    pub args: Slice,
    /// Whether duplicate inputs are collapsed.
    pub distinct: bool,
    /// Optional `FILTER (WHERE ...)` predicate.
    pub filter: Option<ExprRef>,
}

/// Bound window function call (`DuckDB::BoundWindowExpression`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WindowExpr {
    /// Arena function identity token.
    pub name: StrRef,
    /// Argument slice in the arena expression list pool.
    pub args: Slice,
    /// Whether duplicate argument tuples are collapsed.
    pub distinct: bool,
    /// Optional `FILTER (WHERE ...)` predicate.
    pub filter: Option<ExprRef>,
    /// Whether `IGNORE NULLS` is set.
    pub ignore_nulls: bool,
    /// In-call `ORDER BY` sort keys slice.
    pub order: Slice,
}

/// Bound searched `CASE` expression (`DuckDB::BoundCaseExpression`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CaseExpr {
    /// `WHEN`/`THEN` arms slice.
    pub arms: Slice,
    /// Optional `ELSE` expression.
    pub otherwise: Option<ExprRef>,
}

/// Bound inline lambda expression (`DuckDB::BoundLambdaExpression`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LambdaExpr {
    /// Table index under which parameters are bound.
    pub table: u32,
    /// Parameter names slice.
    pub params: Slice,
    /// Lambda body expression.
    pub body: ExprRef,
}

/// Bound lambda parameter reference (`DuckDB::BoundLambdaRefExpression`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LambdaParamExpr {
    /// Parameter binding `(table, column)`.
    pub binding: ColumnBinding,
}

impl From<ColumnExpr> for Expr {
    fn from(v: ColumnExpr) -> Self {
        Self::Column(v.binding)
    }
}
impl From<InputExpr> for Expr {
    fn from(v: InputExpr) -> Self {
        Self::Input(v.index)
    }
}
impl From<ConstantExpr> for Expr {
    fn from(v: ConstantExpr) -> Self {
        Self::Constant(v.value)
    }
}
impl From<CastExpr> for Expr {
    fn from(v: CastExpr) -> Self {
        Self::Cast { input: v.input, try_cast: v.try_cast }
    }
}
impl From<CompareExpr> for Expr {
    fn from(v: CompareExpr) -> Self {
        Self::Compare { op: v.op, left: v.left, right: v.right }
    }
}
impl From<ConjunctionExpr> for Expr {
    fn from(v: ConjunctionExpr) -> Self {
        Self::Conjunction { op: v.op, children: v.children }
    }
}
impl From<FunctionExpr> for Expr {
    fn from(v: FunctionExpr) -> Self {
        Self::Function { name: v.name, args: v.args }
    }
}
impl From<AggregateExpr> for Expr {
    fn from(v: AggregateExpr) -> Self {
        Self::Aggregate { name: v.name, args: v.args, distinct: v.distinct, filter: v.filter }
    }
}
impl From<WindowExpr> for Expr {
    fn from(v: WindowExpr) -> Self {
        Self::Window {
            name: v.name,
            args: v.args,
            distinct: v.distinct,
            filter: v.filter,
            ignore_nulls: v.ignore_nulls,
            order: v.order,
        }
    }
}
impl From<CaseExpr> for Expr {
    fn from(v: CaseExpr) -> Self {
        Self::Case { arms: v.arms, otherwise: v.otherwise }
    }
}
impl From<LambdaExpr> for Expr {
    fn from(v: LambdaExpr) -> Self {
        Self::Lambda { table: v.table, params: v.params, body: v.body }
    }
}
impl From<LambdaParamExpr> for Expr {
    fn from(v: LambdaParamExpr) -> Self {
        Self::LambdaParam(v.binding)
    }
}

// ---------------------------------------------------------------------------
// Expression trait implementation for Expr and the 12 typed structs
// ---------------------------------------------------------------------------

macro_rules! impl_typed_expression {
    ($ty:ty) => {
        impl Expression for $ty {
            fn expression_class(&self) -> ExpressionClass {
                Expr::from(*self).expression_class()
            }
            fn kind_name(&self) -> &'static str {
                Expr::from(*self).kind_name()
            }
            fn for_each_child(&self, arena: &dyn ExprAccess, visit: &mut dyn FnMut(ExprRef)) {
                Expr::from(*self).for_each_child(arena, visit);
            }
            fn is_aggregate(&self, arena: &dyn ExprAccess) -> bool {
                Expr::from(*self).is_aggregate(arena)
            }
            fn is_window(&self, arena: &dyn ExprAccess) -> bool {
                Expr::from(*self).is_window(arena)
            }
            fn is_scalar(&self, arena: &dyn ExprAccess) -> bool {
                Expr::from(*self).is_scalar(arena)
            }
            fn has_lambda(&self, arena: &dyn ExprAccess) -> bool {
                Expr::from(*self).has_lambda(arena)
            }
            fn is_volatile(&self, arena: &dyn ExprAccess) -> bool {
                Expr::from(*self).is_volatile(arena)
            }
            fn is_consistent(&self, arena: &dyn ExprAccess) -> bool {
                Expr::from(*self).is_consistent(arena)
            }
            fn requires_rebind(&self, arena: &dyn ExprAccess) -> bool {
                Expr::from(*self).requires_rebind(arena)
            }
            fn propagates_null_values(&self, arena: &dyn ExprAccess) -> bool {
                Expr::from(*self).propagates_null_values(arena)
            }
            fn is_foldable(&self, arena: &dyn ExprAccess) -> bool {
                Expr::from(*self).is_foldable(arena)
            }
            fn can_throw(&self, arena: &dyn ExprAccess) -> bool {
                Expr::from(*self).can_throw(arena)
            }
            fn equals(&self, other: &dyn Expression, arena: &dyn ExprAccess) -> bool {
                if let Some(other_typed) = other.downcast_ref::<Self>() {
                    Expr::from(*self).equals(&Expr::from(*other_typed), arena)
                } else {
                    Expr::from(*self).equals(other, arena)
                }
            }
            fn hash_expr(&self, arena: &dyn ExprAccess) -> u64 {
                Expr::from(*self).hash_expr(arena)
            }
            fn validate(&self, arena: &ExprArena, reference: ExprRef) -> Result<()> {
                Expr::from(*self).validate(arena, reference)
            }
            fn to_builtin(&self) -> Option<Expr> {
                Some(Expr::from(*self))
            }
        }
    };
}

impl_typed_expression!(ColumnExpr);
impl_typed_expression!(InputExpr);
impl_typed_expression!(ConstantExpr);
impl_typed_expression!(CastExpr);
impl_typed_expression!(CompareExpr);
impl_typed_expression!(ConjunctionExpr);
impl_typed_expression!(FunctionExpr);
impl_typed_expression!(AggregateExpr);
impl_typed_expression!(WindowExpr);
impl_typed_expression!(CaseExpr);
impl_typed_expression!(LambdaExpr);
impl_typed_expression!(LambdaParamExpr);

impl Expression for Expr {
    fn expression_class(&self) -> ExpressionClass {
        match self {
            Self::Column(_) => ExpressionClass::BoundColumnRef,
            Self::Input(_) => ExpressionClass::BoundReference,
            Self::Constant(_) => ExpressionClass::BoundConstant,
            Self::Cast { .. } => ExpressionClass::BoundCast,
            Self::Compare { .. } => ExpressionClass::BoundComparison,
            Self::Conjunction { .. } => ExpressionClass::BoundConjunction,
            Self::Function { .. } => ExpressionClass::BoundFunction,
            Self::Aggregate { .. } => ExpressionClass::BoundAggregate,
            Self::Window { .. } => ExpressionClass::BoundWindow,
            Self::Case { .. } => ExpressionClass::BoundCase,
            Self::Lambda { .. } => ExpressionClass::BoundLambda,
            Self::LambdaParam(_) => ExpressionClass::BoundLambdaRef,
            Self::Extension(_) => ExpressionClass::Extension,
        }
    }

    fn kind_name(&self) -> &'static str {
        match self {
            Self::Column(_) => "column",
            Self::Input(_) => "input",
            Self::Constant(_) => "constant",
            Self::Cast { .. } => "cast",
            Self::Compare { .. } => "compare",
            Self::Conjunction { .. } => "conjunction",
            Self::Function { .. } => "function",
            Self::Aggregate { .. } => "aggregate",
            Self::Window { .. } => "window",
            Self::Case { .. } => "case",
            Self::Lambda { .. } => "lambda",
            Self::LambdaParam(_) => "lambda_param",
            Self::Extension(_) => "extension",
        }
    }

    fn for_each_child(&self, arena: &dyn ExprAccess, visit: &mut dyn FnMut(ExprRef)) {
        match *self {
            Self::Column(_) | Self::Input(_) | Self::Constant(_) | Self::LambdaParam(_) => {}
            Self::Extension(reference) => arena.expression(reference).for_each_child(arena, visit),
            Self::Cast { input, .. } | Self::Lambda { body: input, .. } => visit(input),
            Self::Compare { left, right, .. } => {
                visit(left);
                visit(right);
            }
            Self::Conjunction { children, .. } | Self::Function { args: children, .. } => {
                for &child in arena.expr_list(children) {
                    visit(child);
                }
            }
            Self::Aggregate { args, filter, .. } => {
                for &arg in arena.expr_list(args) {
                    visit(arg);
                }
                if let Some(inner) = filter {
                    visit(inner);
                }
            }
            Self::Window { args, filter, order, .. } => {
                for &arg in arena.expr_list(args) {
                    visit(arg);
                }
                if let Some(inner) = filter {
                    visit(inner);
                }
                for key in arena.sort_key_list(order) {
                    visit(key.expr);
                }
            }
            Self::Case { arms, otherwise } => {
                for arm in arena.arm_list(arms) {
                    visit(arm.when);
                    visit(arm.then);
                }
                if let Some(inner) = otherwise {
                    visit(inner);
                }
            }
        }
    }

    fn is_aggregate(&self, arena: &dyn ExprAccess) -> bool {
        if let Self::Extension(reference) = *self {
            return arena.expression(reference).is_aggregate(arena);
        }
        if matches!(self, Self::Aggregate { .. }) {
            return true;
        }
        let mut found = false;
        self.for_each_child(arena, &mut |child| {
            if !found && arena.expression(child).is_aggregate(arena) {
                found = true;
            }
        });
        found
    }

    fn is_window(&self, arena: &dyn ExprAccess) -> bool {
        if let Self::Extension(reference) = *self {
            return arena.expression(reference).is_window(arena);
        }
        if matches!(self, Self::Window { .. }) {
            return true;
        }
        let mut found = false;
        self.for_each_child(arena, &mut |child| {
            if !found && arena.expression(child).is_window(arena) {
                found = true;
            }
        });
        found
    }

    fn is_scalar(&self, arena: &dyn ExprAccess) -> bool {
        match *self {
            Self::Extension(reference) => arena.expression(reference).is_scalar(arena),
            Self::Column(_)
            | Self::Input(_)
            | Self::Aggregate { .. }
            | Self::Window { .. }
            | Self::Lambda { .. }
            | Self::LambdaParam(_) => false,
            Self::Constant(_) => true,
            _ => {
                let mut scalar = true;
                self.for_each_child(arena, &mut |child| {
                    if scalar && !arena.expression(child).is_scalar(arena) {
                        scalar = false;
                    }
                });
                scalar
            }
        }
    }

    fn has_lambda(&self, arena: &dyn ExprAccess) -> bool {
        if let Self::Extension(reference) = *self {
            return arena.expression(reference).has_lambda(arena);
        }
        if matches!(self, Self::Lambda { .. } | Self::LambdaParam(_)) {
            return true;
        }
        let mut found = false;
        self.for_each_child(arena, &mut |child| {
            if !found && arena.expression(child).has_lambda(arena) {
                found = true;
            }
        });
        found
    }

    fn is_volatile(&self, arena: &dyn ExprAccess) -> bool {
        if let Self::Extension(reference) = *self {
            return arena.expression(reference).is_volatile(arena);
        }
        if let Self::Function { name, .. } = *self
            && arena.function(name).is_some_and(|f| {
                f.descriptor().volatility == Volatility::Volatile || f.descriptor().side_effects
            })
        {
            return true;
        }
        let mut volatile = false;
        self.for_each_child(arena, &mut |child| {
            if !volatile && arena.expression(child).is_volatile(arena) {
                volatile = true;
            }
        });
        volatile
    }

    fn requires_rebind(&self, arena: &dyn ExprAccess) -> bool {
        if let Self::Extension(reference) = *self {
            return arena.expression(reference).requires_rebind(arena);
        }
        if let Self::Function { name, .. } = *self
            && arena.is_function_volatile(name)
        {
            return true;
        }
        let mut rebind = false;
        self.for_each_child(arena, &mut |child| {
            if !rebind && arena.expression(child).requires_rebind(arena) {
                rebind = true;
            }
        });
        rebind
    }

    fn propagates_null_values(&self, arena: &dyn ExprAccess) -> bool {
        match *self {
            Self::Extension(reference) => arena.expression(reference).propagates_null_values(arena),
            Self::Cast { .. } => true,
            Self::Compare { op, .. } => {
                !matches!(op, CompareOp::DistinctFrom | CompareOp::NotDistinctFrom)
            }
            Self::Function { name, .. } => arena
                .function(name)
                .is_some_and(|f| f.descriptor().null_behavior == NullBehavior::Strict),
            Self::Column(_)
            | Self::Input(_)
            | Self::Constant(_)
            | Self::Conjunction { .. }
            | Self::Aggregate { .. }
            | Self::Window { .. }
            | Self::Case { .. }
            | Self::Lambda { .. }
            | Self::LambdaParam(_) => false,
        }
    }

    fn is_foldable(&self, arena: &dyn ExprAccess) -> bool {
        if let Self::Extension(reference) = *self {
            return arena.expression(reference).is_foldable(arena);
        }
        if let Self::Function { name, .. } = *self
            && arena.function(name).is_some_and(|f| {
                f.descriptor().volatility != Volatility::Immutable
                    || f.descriptor().side_effects
                    || f.descriptor().errors == ErrorBehavior::ExecutionOnly
            })
        {
            return false;
        }
        self.is_scalar(arena)
            && !self.is_volatile(arena)
            && !self.requires_rebind(arena)
            && !self.is_aggregate(arena)
            && !self.is_window(arena)
            && !self.has_lambda(arena)
    }

    fn can_throw(&self, arena: &dyn ExprAccess) -> bool {
        match *self {
            Self::Extension(reference) => arena.expression(reference).can_throw(arena),
            Self::Column(_) | Self::Input(_) | Self::Constant(_) | Self::LambdaParam(_) => false,
            Self::Cast { input, try_cast } => !try_cast || arena.expression(input).can_throw(arena),
            Self::Function { .. } => true,
            _ => {
                let mut throws = false;
                self.for_each_child(arena, &mut |child| {
                    if !throws && arena.expression(child).can_throw(arena) {
                        throws = true;
                    }
                });
                throws
            }
        }
    }

    fn equals(&self, other: &dyn Expression, arena: &dyn ExprAccess) -> bool {
        if let Self::Extension(reference) = *self {
            return arena.expression(reference).equals(other, arena);
        }
        let Some(other_expr) = other.to_builtin() else {
            return false;
        };
        expr_shape_equals(arena, self, &other_expr)
    }

    fn hash_expr(&self, arena: &dyn ExprAccess) -> u64 {
        if let Self::Extension(reference) = *self {
            return arena.expression(reference).hash_expr(arena);
        }
        let mut hasher = DefaultHasher::new();
        hash_expr_into(arena, self, &mut hasher);
        hasher.finish()
    }

    fn validate(&self, arena: &ExprArena, reference: ExprRef) -> Result<()> {
        if let Self::Extension(inner) = *self {
            return arena.expression(inner).validate(arena, reference);
        }
        validate_expr_node(arena, self, reference)
    }

    fn to_builtin(&self) -> Option<Expr> {
        if matches!(self, Self::Extension(_)) { None } else { Some(*self) }
    }
}

fn expr_shape_equals(arena: &dyn ExprAccess, left: &Expr, right: &Expr) -> bool {
    let same_lists = |left_slice: Slice, right_slice: Slice| {
        let left_items = arena.expr_list(left_slice);
        let right_items = arena.expr_list(right_slice);
        left_items.len() == right_items.len()
            && left_items.iter().zip(right_items).all(|(&l, &r)| arena.same_expr(l, r))
    };
    match (left, right) {
        (Expr::Column(l), Expr::Column(r)) => l == r,
        (Expr::Input(l), Expr::Input(r)) => l == r,
        (Expr::LambdaParam(l), Expr::LambdaParam(r)) => l == r,
        (Expr::Constant(l), Expr::Constant(r)) => arena.value(*l).identical(arena.value(*r)),
        (Expr::Cast { input: l, try_cast: lt }, Expr::Cast { input: r, try_cast: rt }) => {
            lt == rt && arena.same_expr(*l, *r)
        }
        (
            Expr::Compare { op: lo, left: la, right: lb },
            Expr::Compare { op: ro, left: ra, right: rb },
        ) => lo == ro && arena.same_expr(*la, *ra) && arena.same_expr(*lb, *rb),
        (
            Expr::Conjunction { op: lo, children: lc },
            Expr::Conjunction { op: ro, children: rc },
        ) => lo == ro && same_lists(*lc, *rc),
        (Expr::Function { name: ln, args: la }, Expr::Function { name: rn, args: ra }) => {
            let same_fn = arena.string(*ln) == arena.string(*rn)
                || match (arena.function(*ln), arena.function(*rn)) {
                    (Some(lf), Some(rf)) => {
                        lf.version() == rf.version() && lf.descriptor() == rf.descriptor()
                    }
                    _ => false,
                };
            same_fn && same_lists(*la, *ra)
        }
        (
            Expr::Aggregate { name: ln, args: la, distinct: ld, filter: lf },
            Expr::Aggregate { name: rn, args: ra, distinct: rd, filter: rf },
        ) => {
            arena.string(*ln) == arena.string(*rn)
                && ld == rd
                && match (lf, rf) {
                    (None, None) => true,
                    (Some(l), Some(r)) => arena.same_expr(*l, *r),
                    _ => false,
                }
                && same_lists(*la, *ra)
        }
        (
            Expr::Window {
                name: ln,
                args: la,
                distinct: ld,
                filter: lf,
                ignore_nulls: li,
                order: lo,
            },
            Expr::Window {
                name: rn,
                args: ra,
                distinct: rd,
                filter: rf,
                ignore_nulls: ri,
                order: ro,
            },
        ) => {
            let lk = arena.sort_key_list(*lo);
            let rk = arena.sort_key_list(*ro);
            arena.string(*ln) == arena.string(*rn)
                && ld == rd
                && li == ri
                && lk.len() == rk.len()
                && lk.iter().zip(rk).all(|(l, r)| {
                    l.descending == r.descending
                        && l.nulls_first == r.nulls_first
                        && arena.same_expr(l.expr, r.expr)
                })
                && match (lf, rf) {
                    (None, None) => true,
                    (Some(l), Some(r)) => arena.same_expr(*l, *r),
                    _ => false,
                }
                && same_lists(*la, *ra)
        }
        (
            Expr::Case { arms: la, otherwise: lo },
            Expr::Case { arms: ra, otherwise: ro },
        ) => {
            let la = arena.arm_list(*la);
            let ra = arena.arm_list(*ra);
            la.len() == ra.len()
                && la
                    .iter()
                    .zip(ra)
                    .all(|(l, r)| arena.same_expr(l.when, r.when) && arena.same_expr(l.then, r.then))
                && match (lo, ro) {
                    (None, None) => true,
                    (Some(l), Some(r)) => arena.same_expr(*l, *r),
                    _ => false,
                }
        }
        (
            Expr::Lambda { table: lt, params: lp, body: lb },
            Expr::Lambda { table: rt, params: rp, body: rb },
        ) => {
            let lp = arena.name_list(*lp);
            let rp = arena.name_list(*rp);
            lt == rt
                && lp.len() == rp.len()
                && lp.iter().zip(rp).all(|(&l, &r)| arena.string(l) == arena.string(r))
                && arena.same_expr(*lb, *rb)
        }
        _ => false,
    }
}

fn hash_child(arena: &dyn ExprAccess, reference: ExprRef, hasher: &mut impl Hasher) {
    hash_logical_type(arena.expr_type(reference), hasher);
    arena.expression(reference).hash_expr(arena).hash(hasher);
}

fn hash_logical_type(ty: &LogicalType, hasher: &mut impl Hasher) {
    std::mem::discriminant(ty).hash(hasher);
    format!("{ty:?}").hash(hasher);
}

fn hash_value(value: &Value, hasher: &mut impl Hasher) {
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

fn hash_expr_into(arena: &dyn ExprAccess, expr: &Expr, hasher: &mut impl Hasher) {
    expr.expression_class().hash(hasher);
    match *expr {
        Expr::Column(binding) | Expr::LambdaParam(binding) => binding.hash(hasher),
        Expr::Input(index) => index.hash(hasher),
        Expr::Constant(value) => hash_value(arena.value(value), hasher),
        Expr::Cast { input, try_cast } => {
            try_cast.hash(hasher);
            hash_child(arena, input, hasher);
        }
        Expr::Compare { op, left, right } => {
            op.hash(hasher);
            hash_child(arena, left, hasher);
            hash_child(arena, right, hasher);
        }
        Expr::Conjunction { op, children } => {
            op.hash(hasher);
            let list = arena.expr_list(children);
            list.len().hash(hasher);
            for &child in list {
                hash_child(arena, child, hasher);
            }
        }
        Expr::Function { name, args } => {
            if let Some(bound) = arena.function(name) {
                bound.version().hash(hasher);
                bound.descriptor().name.hash(hasher);
            } else {
                arena.string(name).hash(hasher);
            }
            let list = arena.expr_list(args);
            list.len().hash(hasher);
            for &arg in list {
                hash_child(arena, arg, hasher);
            }
        }
        Expr::Aggregate { name, args, distinct, filter } => {
            arena.string(name).hash(hasher);
            distinct.hash(hasher);
            let list = arena.expr_list(args);
            list.len().hash(hasher);
            for &arg in list {
                hash_child(arena, arg, hasher);
            }
            filter.is_some().hash(hasher);
            if let Some(inner) = filter {
                hash_child(arena, inner, hasher);
            }
        }
        Expr::Window { name, args, distinct, filter, ignore_nulls, order } => {
            arena.string(name).hash(hasher);
            distinct.hash(hasher);
            ignore_nulls.hash(hasher);
            let list = arena.expr_list(args);
            list.len().hash(hasher);
            for &arg in list {
                hash_child(arena, arg, hasher);
            }
            filter.is_some().hash(hasher);
            if let Some(inner) = filter {
                hash_child(arena, inner, hasher);
            }
            let keys = arena.sort_key_list(order);
            keys.len().hash(hasher);
            for SortKey { expr, descending, nulls_first } in keys {
                descending.hash(hasher);
                nulls_first.hash(hasher);
                hash_child(arena, *expr, hasher);
            }
        }
        Expr::Case { arms, otherwise } => {
            let list = arena.arm_list(arms);
            list.len().hash(hasher);
            for Arm { when, then } in list {
                hash_child(arena, *when, hasher);
                hash_child(arena, *then, hasher);
            }
            otherwise.is_some().hash(hasher);
            if let Some(inner) = otherwise {
                hash_child(arena, inner, hasher);
            }
        }
        Expr::Lambda { table, params, body } => {
            table.hash(hasher);
            let names = arena.name_list(params);
            names.len().hash(hasher);
            for &name in names {
                arena.string(name).hash(hasher);
            }
            hash_child(arena, body, hasher);
        }
        Expr::Extension(reference) => {
            arena.expression(reference).hash_expr(arena).hash(hasher);
        }
    }
}

pub(super) fn validate_expr_node(
    arena: &ExprArena,
    expr: &Expr,
    reference: ExprRef,
) -> Result<()> {
    let fail = |what: &str| Err(Error::internal(format!("expression {reference} {what}")));
    let backwards = |operand: ExprRef| -> Result<()> {
        if operand < reference {
            Ok(())
        } else {
            Err(Error::internal(format!(
                "expression {reference} refers to expression {operand}, which is not behind it"
            )))
        }
    };
    match *expr {
        Expr::Column(_) | Expr::Input(_) | Expr::LambdaParam(_) => {}
        Expr::Lambda { body, .. } => backwards(body)?,
        Expr::Constant(value) => {
            if value as usize >= arena.value_count() {
                return fail("names a constant that is not in the value table");
            }
            let held = arena.value(value);
            let ty = arena.expr_type(reference);
            let text = matches!(ty, LogicalType::Type | LogicalType::Json | LogicalType::Jsonb)
                && matches!(held, Value::Varchar(_));
            if !held.is_null() && !text && held.logical_type() != *ty {
                return fail("is a constant whose type disagrees with the value it holds");
            }
        }
        Expr::Cast { input, .. } => backwards(input)?,
        Expr::Compare { left, right, .. } => {
            backwards(left)?;
            backwards(right)?;
            if *arena.expr_type(reference) != LogicalType::Boolean {
                return fail("is a comparison that does not produce BOOLEAN");
            }
        }
        Expr::Conjunction { children, .. } => {
            if children.len < 2 {
                return fail("is a conjunction with fewer than two operands");
            }
            for &child in arena.checked_expr_list(children, reference)? {
                backwards(child)?;
            }
            if *arena.expr_type(reference) != LogicalType::Boolean {
                return fail("is a conjunction that does not produce BOOLEAN");
            }
        }
        Expr::Function { name, args }
        | Expr::Aggregate { name, args, .. }
        | Expr::Window { name, args, .. } => {
            if name as usize >= arena.string_count() {
                return fail("names a function that is not in the string table");
            }
            for &arg in arena.checked_expr_list(args, reference)? {
                backwards(arg)?;
            }
            if let Expr::Aggregate { filter: Some(filter), .. }
            | Expr::Window { filter: Some(filter), .. } = *expr
            {
                backwards(filter)?;
                if *arena.expr_type(filter) != LogicalType::Boolean {
                    return fail("has a FILTER that is not BOOLEAN");
                }
            }
            if let Expr::Window { order, .. } = *expr {
                let end = order.start as usize + order.len as usize;
                if end > arena.sort_key_count() {
                    return fail("names an argument order run that is not in the pool");
                }
                for key in arena.sort_key_list(order) {
                    backwards(key.expr)?;
                }
            }
        }
        Expr::Case { arms, otherwise } => {
            if arms.is_empty() {
                return fail("is a CASE with no arms");
            }
            let end = arms.start as usize + arms.len as usize;
            if end > arena.arm_count() {
                return fail("names an arm run that is not in the pool");
            }
            for arm in arena.arm_list(arms) {
                backwards(arm.when)?;
                backwards(arm.then)?;
                if *arena.expr_type(arm.when) != LogicalType::Boolean {
                    return fail("has a WHEN that is not BOOLEAN");
                }
            }
            if let Some(otherwise) = otherwise {
                backwards(otherwise)?;
            }
        }
        Expr::Extension(inner) => {
            arena.expression(inner).validate(arena, reference)?;
        }
    }
    Ok(())
}
