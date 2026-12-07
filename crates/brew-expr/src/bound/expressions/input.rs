//! Physical input slot reference expression (`DuckDB::BoundReferenceExpression`).

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use brew_common::Result;

use super::super::{BoundExprVisitor, ExprAccess, ExprArena, ExprRef, Expression};

/// Positional column slot in a physical operator's input batch.
///
/// Physical planning resolves logical [`ColumnExpr`](super::ColumnExpr) bindings to these slots.
/// Logical plans reject this form before optimization.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct InputExpr {
    /// Positional slot in the physical input batch.
    pub index: u32,
}

impl InputExpr {
    /// Creates an input slot reference at `index`.
    #[must_use]
    pub const fn new(index: u32) -> Self {
        Self { index }
    }
}

impl Expression for InputExpr {
    fn kind_name(&self) -> &'static str {
        "input"
    }

    fn for_each_child(&self, _arena: &dyn ExprAccess, _visit: &mut dyn FnMut(ExprRef)) {}

    fn accept(&self, visitor: &mut dyn BoundExprVisitor) {
        visitor.visit_input(self);
    }

    fn is_scalar(&self, _arena: &dyn ExprAccess) -> bool {
        false
    }

    fn can_throw(&self, _arena: &dyn ExprAccess) -> bool {
        false
    }

    fn equals(&self, other: &dyn Expression, _arena: &dyn ExprAccess) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self.index == rhs.index)
    }

    fn hash_expr(&self, _arena: &dyn ExprAccess) -> u64 {
        let mut hasher = DefaultHasher::new();
        self.kind_name().hash(&mut hasher);
        self.index.hash(&mut hasher);
        hasher.finish()
    }

    fn validate(&self, _arena: &ExprArena, _reference: ExprRef) -> Result<()> {
        Ok(())
    }
}
