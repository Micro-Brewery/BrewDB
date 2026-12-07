//! Bound constant expression (`DuckDB::BoundConstantExpression`).

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use brew_common::{Error, LogicalType, Result, Value};

use super::super::expression::hash_value;
use super::super::{BoundExprVisitor, ExprAccess, ExprArena, ExprRef, Expression, ValueRef};

/// Literal, folded constant, or bound parameter value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ConstantExpr {
    /// Constant value reference in the arena value pool.
    pub value: ValueRef,
}

impl ConstantExpr {
    /// Creates a constant reference pointing at `value`.
    #[must_use]
    pub const fn new(value: ValueRef) -> Self {
        Self { value }
    }
}

impl Expression for ConstantExpr {
    fn kind_name(&self) -> &'static str {
        "constant"
    }

    fn for_each_child(&self, _arena: &dyn ExprAccess, _visit: &mut dyn FnMut(ExprRef)) {}

    fn accept(&self, visitor: &mut dyn BoundExprVisitor) {
        visitor.visit_constant(self);
    }

    fn is_scalar(&self, _arena: &dyn ExprAccess) -> bool {
        true
    }

    fn can_throw(&self, _arena: &dyn ExprAccess) -> bool {
        false
    }

    fn equals(&self, other: &dyn Expression, arena: &dyn ExprAccess) -> bool {
        other
            .downcast_ref::<Self>()
            .is_some_and(|rhs| arena.value(self.value).identical(arena.value(rhs.value)))
    }

    fn hash_expr(&self, arena: &dyn ExprAccess) -> u64 {
        let mut hasher = DefaultHasher::new();
        self.kind_name().hash(&mut hasher);
        hash_value(arena.value(self.value), &mut hasher);
        hasher.finish()
    }

    fn validate(&self, arena: &ExprArena, reference: ExprRef) -> Result<()> {
        if self.value as usize >= arena.value_count() {
            return Err(Error::internal(format!(
                "expression {reference} names a constant that is not in the value table"
            )));
        }
        let held = arena.value(self.value);
        let ty = arena.expr_type(reference);
        let text = matches!(ty, LogicalType::Type | LogicalType::Json | LogicalType::Jsonb)
            && matches!(held, Value::Varchar(_));
        if !held.is_null() && !text && held.logical_type() != *ty {
            return Err(Error::internal(format!(
                "expression {reference} is a constant whose type disagrees with the value it holds"
            )));
        }
        Ok(())
    }
}
