//! Bound column reference expression (`DuckDB::BoundColumnRefExpression`).

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use brew_common::Result;

use super::super::{BoundExprVisitor, ColumnBinding, ExprAccess, ExprArena, ExprRef, Expression};

/// Reference to a column of some operator's logical output.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ColumnExpr {
    /// Column identity `(table, column)`.
    pub binding: ColumnBinding,
}

impl ColumnExpr {
    /// Creates a column reference for `binding`.
    #[must_use]
    pub const fn new(binding: ColumnBinding) -> Self {
        Self { binding }
    }
}

impl Expression for ColumnExpr {
    fn kind_name(&self) -> &'static str {
        "column"
    }

    fn for_each_child(&self, _arena: &dyn ExprAccess, _visit: &mut dyn FnMut(ExprRef)) {}

    fn accept(&self, visitor: &mut dyn BoundExprVisitor) {
        visitor.visit_column(self);
    }

    fn is_scalar(&self, _arena: &dyn ExprAccess) -> bool {
        false
    }

    fn can_throw(&self, _arena: &dyn ExprAccess) -> bool {
        false
    }

    fn equals(&self, other: &dyn Expression, _arena: &dyn ExprAccess) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| self.binding == rhs.binding)
    }

    fn hash_expr(&self, _arena: &dyn ExprAccess) -> u64 {
        let mut hasher = DefaultHasher::new();
        self.kind_name().hash(&mut hasher);
        self.binding.hash(&mut hasher);
        hasher.finish()
    }

    fn validate(&self, _arena: &ExprArena, _reference: ExprRef) -> Result<()> {
        Ok(())
    }
}
