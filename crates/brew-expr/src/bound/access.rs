//! Read access to a bound expression arena, independent of relational planning.

use brew_common::{LogicalType, Span, Value};

use super::{
    Arm, BoundExpr, ColumnBinding, Expr, ExprRef, Expression, Slice, SortKey, StrRef, ValueRef,
};

/// Borrows the existing expression pools without copying trees or constructing a new view.
///
/// Owners can intercept value reads, for example to invalidate a prepared plan that folded a
/// parameter. Generic consumers retain that behavior by reading through this contract.
/// References and slices belong to this owner and must come from its validated arena.
pub trait ExprAccess {
    /// The expression at `reference`.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    #[must_use]
    fn expr(&self, reference: ExprRef) -> &Expr;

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

    /// Polymorphic [`Expression`] view of the expression at `reference`.
    #[must_use]
    fn expression(&self, reference: ExprRef) -> &dyn Expression {
        self.expr(reference)
    }

    /// Ergonomic DuckDB-style bound expression handle pairing this arena with `reference`.
    #[must_use]
    fn bound_expr(&self, reference: ExprRef) -> BoundExpr<'_>
    where
        Self: Sized,
    {
        BoundExpr::new(self, reference)
    }

    /// Registry version selected before binding, including calls later folded to constants.
    #[must_use]
    fn function_version(&self) -> Option<u64>;

    /// Whether two expressions of this plan are the same expression, by shape rather than by
    /// reference.
    #[must_use]
    fn same_expr(&self, left: ExprRef, right: ExprRef) -> bool {
        if left == right {
            return true;
        }
        if self.expr_type(left) != self.expr_type(right) {
            return false;
        }
        let lists = |left, right| {
            let left: &[ExprRef] = self.expr_list(left);
            let right: &[ExprRef] = self.expr_list(right);
            left.len() == right.len()
                && left.iter().zip(right).all(|(&left, &right)| self.same_expr(left, right))
        };
        match (self.expr(left), self.expr(right)) {
            (Expr::Column(left), Expr::Column(right)) => left == right,
            (Expr::Input(left), Expr::Input(right)) => left == right,
            (Expr::Constant(left), Expr::Constant(right)) => {
                self.value(*left).identical(self.value(*right))
            }
            (
                Expr::Cast { input: left, try_cast: left_try },
                Expr::Cast { input: right, try_cast: right_try },
            ) => left_try == right_try && self.same_expr(*left, *right),
            (
                Expr::Compare { op: left_op, left: left_a, right: left_b },
                Expr::Compare { op: right_op, left: right_a, right: right_b },
            ) => {
                left_op == right_op
                    && self.same_expr(*left_a, *right_a)
                    && self.same_expr(*left_b, *right_b)
            }
            (
                Expr::Conjunction { op: left_op, children: left_children },
                Expr::Conjunction { op: right_op, children: right_children },
            ) => left_op == right_op && lists(*left_children, *right_children),
            (
                Expr::Function { name: left_name, args: left_args },
                Expr::Function { name: right_name, args: right_args },
            ) => {
                let same_function = self.string(*left_name) == self.string(*right_name)
                    || match (self.function(*left_name), self.function(*right_name)) {
                        (Some(left), Some(right)) => {
                            left.version() == right.version()
                                && left.descriptor() == right.descriptor()
                        }
                        _ => false,
                    };
                same_function && lists(*left_args, *right_args)
            }
            (
                Expr::Aggregate {
                    name: left_name,
                    args: left_args,
                    distinct: left_distinct,
                    filter: left_filter,
                },
                Expr::Aggregate {
                    name: right_name,
                    args: right_args,
                    distinct: right_distinct,
                    filter: right_filter,
                },
            ) => {
                self.string(*left_name) == self.string(*right_name)
                    && left_distinct == right_distinct
                    && match (left_filter, right_filter) {
                        (None, None) => true,
                        (Some(left), Some(right)) => self.same_expr(*left, *right),
                        _ => false,
                    }
                    && lists(*left_args, *right_args)
            }
            // The partition, the order and the frame are not compared here and do not need to be.
            // Two window calls are only ever asked about when they are already in the same run,
            // which is what agreeing on all three means.
            (
                Expr::Window {
                    name: left_name,
                    args: left_args,
                    distinct: left_distinct,
                    filter: left_filter,
                    ignore_nulls: left_nulls,
                    order: left_order,
                },
                Expr::Window {
                    name: right_name,
                    args: right_args,
                    distinct: right_distinct,
                    filter: right_filter,
                    ignore_nulls: right_nulls,
                    order: right_order,
                },
            ) => {
                // The keys inside the brackets are compared, unlike the ones in the `OVER`, because
                // two calls in the same run can still read their frame in different orders.
                let left_keys = self.sort_key_list(*left_order);
                let right_keys = self.sort_key_list(*right_order);
                self.string(*left_name) == self.string(*right_name)
                    && left_distinct == right_distinct
                    && left_nulls == right_nulls
                    && left_keys.len() == right_keys.len()
                    && left_keys.iter().zip(right_keys).all(|(left, right)| {
                        left.descending == right.descending
                            && left.nulls_first == right.nulls_first
                            && self.same_expr(left.expr, right.expr)
                    })
                    && match (left_filter, right_filter) {
                        (None, None) => true,
                        (Some(left), Some(right)) => self.same_expr(*left, *right),
                        _ => false,
                    }
                    && lists(*left_args, *right_args)
            }
            (
                Expr::Case { arms: left_arms, otherwise: left_otherwise },
                Expr::Case { arms: right_arms, otherwise: right_otherwise },
            ) => {
                let left_arms = self.arm_list(*left_arms);
                let right_arms = self.arm_list(*right_arms);
                left_arms.len() == right_arms.len()
                    && left_arms.iter().zip(right_arms).all(|(left, right)| {
                        self.same_expr(left.when, right.when)
                            && self.same_expr(left.then, right.then)
                    })
                    && match (left_otherwise, right_otherwise) {
                        (None, None) => true,
                        (Some(left), Some(right)) => self.same_expr(*left, *right),
                        _ => false,
                    }
            }
            _ => false,
        }
    }

    /// Calls `visit` with every direct operand expression, object-safe for `&dyn ExprAccess`.
    fn visit_operands(&self, reference: ExprRef, visit: &mut dyn FnMut(ExprRef)) {
        match *self.expr(reference) {
            Expr::Column(_) | Expr::Input(_) | Expr::Constant(_) | Expr::LambdaParam(_) => {}
            Expr::Cast { input, .. } | Expr::Lambda { body: input, .. } => visit(input),
            Expr::Compare { left, right, .. } => {
                visit(left);
                visit(right);
            }
            Expr::Conjunction { children, .. } | Expr::Function { args: children, .. } => {
                for &child in self.expr_list(children) {
                    visit(child);
                }
            }
            Expr::Aggregate { args, filter, .. } => {
                for &arg in self.expr_list(args) {
                    visit(arg);
                }
                if let Some(inner) = filter {
                    visit(inner);
                }
            }
            Expr::Window { args, filter, order, .. } => {
                for &arg in self.expr_list(args) {
                    visit(arg);
                }
                if let Some(inner) = filter {
                    visit(inner);
                }
                for key in self.sort_key_list(order) {
                    visit(key.expr);
                }
            }
            Expr::Case { arms, otherwise } => {
                for arm in self.arm_list(arms) {
                    visit(arm.when);
                    visit(arm.then);
                }
                if let Some(inner) = otherwise {
                    visit(inner);
                }
            }
        }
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
    /// The reference and not only the binding, because a caller that has to write one of these
    /// columns down somewhere else needs its type and its span, and the plan records both per
    /// expression rather than per binding.
    ///
    /// This lives here rather than in a pass because more than one crate asks the question and
    /// there is one match arm per `Expr` variant, so a variant added and forgotten about should be
    /// a compile error in one file instead of several.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    fn read_columns(&self, reference: ExprRef, found: &mut impl FnMut(ExprRef, ColumnBinding))
    where
        Self: Sized,
    {
        match *self.expr(reference) {
            Expr::Column(binding) => found(reference, binding),
            // A parameter is not a column any operator produces, so nothing below has to keep one.
            Expr::Input(_) | Expr::Constant(_) | Expr::LambdaParam(_) => {}
            Expr::Cast { input, .. } => self.read_columns(input, found),
            // The body is read for every element of the list, and what it reads besides its own
            // parameters are columns of the row the list is in, which the operator has to keep.
            Expr::Lambda { body, .. } => self.read_columns(body, found),
            Expr::Compare { left, right, .. } => {
                self.read_columns(left, found);
                self.read_columns(right, found);
            }
            Expr::Conjunction { children, .. } | Expr::Function { args: children, .. } => {
                for &child in self.expr_list(children) {
                    self.read_columns(child, found);
                }
            }
            Expr::Aggregate { args, filter, .. } => {
                for &arg in self.expr_list(args) {
                    self.read_columns(arg, found);
                }
                if let Some(inner) = filter {
                    self.read_columns(inner, found);
                }
            }
            // The keys a window call reads its frame in are operands like the arguments are, so a
            // caller that walks the children and does not reach them goes on to prune a column the
            // call still needs.
            Expr::Window { args, filter, order, .. } => {
                for &arg in self.expr_list(args) {
                    self.read_columns(arg, found);
                }
                if let Some(inner) = filter {
                    self.read_columns(inner, found);
                }
                for key in self.sort_key_list(order) {
                    self.read_columns(key.expr, found);
                }
            }
            Expr::Case { arms, otherwise } => {
                for arm in self.arm_list(arms) {
                    self.read_columns(arm.when, found);
                    self.read_columns(arm.then, found);
                }
                if let Some(inner) = otherwise {
                    self.read_columns(inner, found);
                }
            }
        }
    }

    /// Calls `found` for every lambda parameter one expression reads.
    ///
    /// The other half of [`Self::read_columns`], which leaves parameters out because no operator
    /// has to keep them. Whatever runs a lambda's body does have to, since a body inside another
    /// body reads the outer one's parameters the way it reads a column.
    ///
    /// # Panics
    ///
    /// If the reference is not in the arena.
    fn read_parameters(&self, reference: ExprRef, found: &mut impl FnMut(ColumnBinding))
    where
        Self: Sized,
    {
        if let Expr::LambdaParam(binding) = *self.expr(reference) {
            found(binding);
        }
        self.for_each_operand(reference, &mut |operand| self.read_parameters(operand, found));
    }

    /// Whether `reference` is a direct column reference (`Expr::Column`).
    #[must_use]
    fn is_column(&self, reference: ExprRef) -> bool {
        matches!(self.expr(reference), Expr::Column(_))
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
        let mut volatile = false;
        super::visit_expr(self, reference, &mut |expr| {
            if let Expr::Function { name, .. } = *self.expr(expr)
                && self.is_function_volatile(name)
            {
                volatile = true;
                super::VisitControl::Stop
            } else {
                super::VisitControl::Continue
            }
        });
        volatile
    }

    /// Whether `reference` evaluates to a row-independent constant value (references no columns,
    /// physical input slots, lambda parameters, aggregates, windows, or volatile functions).
    #[must_use]
    fn is_constant(&self, reference: ExprRef) -> bool {
        let mut constant = true;
        super::visit_expr(self, reference, &mut |expr| match *self.expr(expr) {
            Expr::Column(_)
            | Expr::Input(_)
            | Expr::Lambda { .. }
            | Expr::LambdaParam(_)
            | Expr::Aggregate { .. }
            | Expr::Window { .. } => {
                constant = false;
                super::VisitControl::Stop
            }
            Expr::Function { name, .. } if self.is_function_volatile(name) => {
                constant = false;
                super::VisitControl::Stop
            }
            _ => super::VisitControl::Continue,
        });
        constant
    }

    /// Collects all distinct column bindings read by `reference` in encounter order.
    #[must_use]
    fn collect_columns(&self, reference: ExprRef) -> Vec<ColumnBinding> {
        let mut columns = Vec::new();
        super::visit_expr(self, reference, &mut |expr| {
            if let Expr::Column(binding) = *self.expr(expr)
                && !columns.contains(&binding)
            {
                columns.push(binding);
            }
            super::VisitControl::Continue
        });
        columns
    }
}
