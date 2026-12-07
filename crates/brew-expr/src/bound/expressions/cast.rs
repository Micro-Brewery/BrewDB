//! Bound type cast expression (`DuckDB::BoundCastExpression`).

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use brew_common::Result;

use super::super::expression::{hash_child, validate_backwards};
use super::super::{BoundExprVisitor, ExprAccess, ExprArena, ExprRef, Expression};

/// Cast to the expression's own arena type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CastExpr {
    /// Input expression being cast.
    pub input: ExprRef,
    /// Whether failed casts yield `NULL` instead of raising an error.
    pub try_cast: bool,
}

impl Expression for CastExpr {
    fn kind_name(&self) -> &'static str {
        "cast"
    }

    fn for_each_child(&self, _arena: &dyn ExprAccess, visit: &mut dyn FnMut(ExprRef)) {
        visit(self.input);
    }

    fn accept(&self, visitor: &mut dyn BoundExprVisitor) {
        visitor.visit_cast(self);
    }

    fn propagates_null_values(&self, _arena: &dyn ExprAccess) -> bool {
        true
    }

    fn can_throw(&self, arena: &dyn ExprAccess) -> bool {
        !self.try_cast || arena.expression(self.input).can_throw(arena)
    }

    fn equals(&self, other: &dyn Expression, arena: &dyn ExprAccess) -> bool {
        other
            .downcast_ref::<Self>()
            .is_some_and(|rhs| self.try_cast == rhs.try_cast && arena.same_expr(self.input, rhs.input))
    }

    fn hash_expr(&self, arena: &dyn ExprAccess) -> u64 {
        let mut hasher = DefaultHasher::new();
        self.kind_name().hash(&mut hasher);
        self.try_cast.hash(&mut hasher);
        hash_child(arena, self.input, &mut hasher);
        hasher.finish()
    }

    fn validate(&self, _arena: &ExprArena, reference: ExprRef) -> Result<()> {
        validate_backwards(reference, self.input)
    }

    fn with_new_children(
        &self,
        _arena: &mut ExprArena,
        children: &[ExprRef],
    ) -> Option<Box<dyn Expression>> {
        let &[input] = children else { return None };
        Some(Box::new(Self { input, try_cast: self.try_cast }))
    }
}
