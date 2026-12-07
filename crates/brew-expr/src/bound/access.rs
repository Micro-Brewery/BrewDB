//! Read access to a bound expression arena, independent of relational planning.

use brew_common::{LogicalType, Span, Value};

use super::{
    Arm, BoundExpr, ColumnBinding, ColumnExpr, ExprRef, Expression, LambdaParamExpr, Slice,
    SortKey, StrRef, ValueRef,
};

/// Borrows the existing expression pools without copying trees or constructing a new view.
///
/// Owners can intercept value reads, for example to invalidate a prepared plan that folded a
/// parameter. Generic consumers retain that behavior by reading through this contract.
/// References and slices belong to this owner and must come from its validated arena.
pub trait ExprAccess {
    /// Polymorphic [`Expression`] trait object at `reference`.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    #[must_use]
    fn expression(&self, reference: ExprRef) -> &dyn Expression;

    /// Borrows this owner as a trait object so default trait methods can dispatch polymorphically.
    #[must_use]
    fn as_access(&self) -> &dyn ExprAccess;

    /// Downcasts the expression at `reference` to concrete type `T`.
    #[must_use]
    fn expr_as<T: Expression>(&self, reference: ExprRef) -> Option<&T>
    where
        Self: Sized,
    {
        self.expression(reference).downcast_ref::<T>()
    }

    /// Returns whether the expression at `reference` has concrete type `T`.
    #[must_use]
    fn is_expr<T: Expression>(&self, reference: ExprRef) -> bool
    where
        Self: Sized,
    {
        self.expression(reference).is::<T>()
    }

    /// The type the expression at `reference` evaluates to.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    #[must_use]
    fn expr_type(&self, reference: ExprRef) -> &LogicalType;

    /// The source range carried by an expression.
    #[must_use]
    fn expr_span(&self, reference: ExprRef) -> Span;

    /// The constant at `reference`.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    #[must_use]
    fn value(&self, reference: ValueRef) -> &Value;

    /// The string at `reference`.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    #[must_use]
    fn string(&self, reference: StrRef) -> &str;

    /// The expression run at `slice`.
    ///
    /// # Panics
    ///
    /// If the run is not in the pool.
    #[must_use]
    fn expr_list(&self, slice: Slice) -> &[ExprRef];

    /// The name run at `slice`.
    ///
    /// # Panics
    ///
    /// If the run is not in the pool.
    #[must_use]
    fn name_list(&self, slice: Slice) -> &[StrRef];

    /// The sort key run at `slice`.
    ///
    /// # Panics
    ///
    /// If the run is not in the pool.
    #[must_use]
    fn sort_key_list(&self, slice: Slice) -> &[SortKey];

    /// The `CASE` arm run at `slice`.
    ///
    /// # Panics
    ///
    /// If the run is not in the pool.
    #[must_use]
    fn arm_list(&self, slice: Slice) -> &[Arm];

    /// Read a bound implementation by its arena identity; never resolves a SQL name.
    #[must_use]
    fn function(&self, name: StrRef) -> Option<&crate::function::BoundFunction>;

    /// SQL spelling of a bound function token, preserving its selected implementation identity.
    #[must_use]
    fn function_name(&self, name: StrRef) -> &str {
        self.function(name).map_or_else(|| self.string(name), |f| f.descriptor().name.as_str())
    }

    /// Ergonomic DuckDB-style bound expression handle pairing this arena with `reference`.
    #[must_use]
    fn bound_expr(&self, reference: ExprRef) -> BoundExpr<'_> {
        BoundExpr::new(self.as_access(), reference)
    }

    /// Registry version selected before binding, including calls later folded to constants.
    #[must_use]
    fn function_version(&self) -> Option<u64>;

    /// Whether two expressions of this plan are the same expression, by shape rather than by
    /// reference.
    #[must_use]
    fn same_expr(&self, left: ExprRef, right: ExprRef) -> bool {
        left == right
            || (self.expr_type(left) == self.expr_type(right)
                && self.expression(left).equals(self.expression(right), self.as_access()))
    }

    /// Calls `visit` with every direct operand expression, object-safe for `&dyn ExprAccess`.
    fn visit_operands(&self, reference: ExprRef, visit: &mut dyn FnMut(ExprRef)) {
        self.expression(reference).for_each_child(self.as_access(), visit);
    }

    /// Calls `visit` with every expression one expression is made of, one level down.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    fn for_each_operand(&self, reference: ExprRef, visit: &mut impl FnMut(ExprRef))
    where
        Self: Sized,
    {
        self.visit_operands(reference, visit);
    }

    /// Calls `found` for every column one expression reads, with the reference that reads it.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    fn read_columns(&self, reference: ExprRef, found: &mut impl FnMut(ExprRef, ColumnBinding))
    where
        Self: Sized,
    {
        if let Some(column) = self.expression(reference).downcast_ref::<ColumnExpr>() {
            found(reference, column.binding);
            return;
        }
        self.for_each_operand(reference, &mut |operand| self.read_columns(operand, found));
    }

    /// Calls `found` for every lambda parameter one expression reads.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    fn read_parameters(&self, reference: ExprRef, found: &mut impl FnMut(ColumnBinding))
    where
        Self: Sized,
    {
        if let Some(param) = self.expression(reference).downcast_ref::<LambdaParamExpr>() {
            found(param.binding);
        }
        self.for_each_operand(reference, &mut |operand| self.read_parameters(operand, found));
    }

    /// Whether `reference` is a direct column reference (`ColumnExpr`).
    #[must_use]
    fn is_column(&self, reference: ExprRef) -> bool {
        self.expression(reference).is::<ColumnExpr>()
    }

    /// Whether a bound function token has side effects or non-immutable volatility.
    #[must_use]
    fn is_function_volatile(&self, name: StrRef) -> bool {
        self.function(name).is_some_and(|f| {
            f.descriptor().volatility != crate::function::Volatility::Immutable
                || f.descriptor().side_effects
        })
    }

    /// Whether `reference` or any of its operands calls a volatile or side-effecting bound
    /// function.
    #[must_use]
    fn has_volatile_expr(&self, reference: ExprRef) -> bool {
        let access = self.as_access();
        let node = self.expression(reference);
        node.requires_rebind(access) || node.is_volatile(access)
    }

    /// Whether `reference` evaluates to a row-independent constant value (references no columns,
    /// physical input slots, lambda parameters, aggregates, windows, or volatile functions).
    #[must_use]
    fn is_constant(&self, reference: ExprRef) -> bool {
        let access = self.as_access();
        self.expression(reference).is_scalar(access) && !self.has_volatile_expr(reference)
    }

    /// Collects all distinct column bindings read by `reference` in encounter order.
    #[must_use]
    fn collect_columns(&self, reference: ExprRef) -> Vec<ColumnBinding> {
        let mut columns = Vec::new();
        super::visit_expr(self, reference, &mut |expr| {
            if let Some(column) = self.expression(expr).downcast_ref::<ColumnExpr>()
                && !columns.contains(&column.binding)
            {
                columns.push(column.binding);
            }
            super::VisitControl::Continue
        });
        columns
    }
}

impl dyn ExprAccess + '_ {
    /// Downcasts the expression at `reference` to concrete type `T`.
    #[must_use]
    pub fn expr_as<T: Expression>(&self, reference: ExprRef) -> Option<&T> {
        self.expression(reference).downcast_ref::<T>()
    }

    /// Returns whether the expression at `reference` has concrete type `T`.
    #[must_use]
    pub fn is_expr<T: Expression>(&self, reference: ExprRef) -> bool {
        self.expression(reference).is::<T>()
    }
}
