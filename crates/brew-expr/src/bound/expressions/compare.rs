//! Bound binary comparison expression (`DuckDB::BoundComparisonExpression`).

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use brew_common::{Error, LogicalType, Result};

use super::super::expression::{hash_child, validate_backwards};
use super::super::{BoundExprVisitor, CompareOp, ExprAccess, ExprArena, ExprRef, Expression};

/// Binary comparison between two bound expressions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CompareExpr {
    /// Comparison operator.
    pub op: CompareOp,
    /// Left operand.
    pub left: ExprRef,
    /// Right operand.
    pub right: ExprRef,
}

impl Expression for CompareExpr {
    fn kind_name(&self) -> &'static str {
        "compare"
    }

    fn for_each_child(&self, _arena: &dyn ExprAccess, visit: &mut dyn FnMut(ExprRef)) {
        visit(self.left);
        visit(self.right);
    }

    fn accept(&self, visitor: &mut dyn BoundExprVisitor) {
        visitor.visit_compare(self);
    }

    fn propagates_null_values(&self, _arena: &dyn ExprAccess) -> bool {
        !matches!(self.op, CompareOp::DistinctFrom | CompareOp::NotDistinctFrom)
    }

    fn equals(&self, other: &dyn Expression, arena: &dyn ExprAccess) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| {
            self.op == rhs.op
                && arena.same_expr(self.left, rhs.left)
                && arena.same_expr(self.right, rhs.right)
        })
    }

    fn hash_expr(&self, arena: &dyn ExprAccess) -> u64 {
        let mut hasher = DefaultHasher::new();
        self.kind_name().hash(&mut hasher);
        self.op.hash(&mut hasher);
        hash_child(arena, self.left, &mut hasher);
        hash_child(arena, self.right, &mut hasher);
        hasher.finish()
    }

    fn validate(&self, arena: &ExprArena, reference: ExprRef) -> Result<()> {
        validate_backwards(reference, self.left)?;
        validate_backwards(reference, self.right)?;
        if *arena.expr_type(reference) != LogicalType::Boolean {
            return Err(Error::internal(format!(
                "expression {reference} is a comparison that does not produce BOOLEAN"
            )));
        }
        Ok(())
    }

    fn with_new_children(
        &self,
        _arena: &mut ExprArena,
        children: &[ExprRef],
    ) -> Option<Box<dyn Expression>> {
        let &[left, right] = children else { return None };
        Some(Box::new(Self { op: self.op, left, right }))
    }
}
