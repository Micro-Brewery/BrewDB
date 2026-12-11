//! Bound `AND` / `OR` conjunction expression (`DuckDB::BoundConjunctionExpression`).

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use brew_common::{Error, LogicalType, Result};

use super::super::expression::{hash_child, same_expr_lists, validate_backwards};
use super::super::{
    BoundExprVisitor, ConjunctionOp, ExprAccess, ExprArena, ExprRef, Expression, Slice,
};

/// Flat multi-way `AND` or `OR` over two or more boolean operands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ConjunctionExpr {
    /// Conjunction connective.
    pub op: ConjunctionOp,
    /// Two or more operands in the arena expression list pool.
    pub children: Slice,
}

impl Expression for ConjunctionExpr {
    fn kind_name(&self) -> &'static str {
        "conjunction"
    }

    fn for_each_child(&self, arena: &dyn ExprAccess, visit: &mut dyn FnMut(ExprRef)) {
        for &child in arena.expr_list(self.children) {
            visit(child);
        }
    }

    fn accept(&self, visitor: &mut dyn BoundExprVisitor) {
        visitor.visit_conjunction(self);
    }

    fn equals(&self, other: &dyn Expression, arena: &dyn ExprAccess) -> bool {
        other.downcast_ref::<Self>().is_some_and(|rhs| {
            self.op == rhs.op && same_expr_lists(arena, self.children, rhs.children)
        })
    }

    fn hash_expr(&self, arena: &dyn ExprAccess) -> u64 {
        let mut hasher = DefaultHasher::new();
        self.kind_name().hash(&mut hasher);
        self.op.hash(&mut hasher);
        let list = arena.expr_list(self.children);
        list.len().hash(&mut hasher);
        for &child in list {
            hash_child(arena, child, &mut hasher);
        }
        hasher.finish()
    }

    fn validate(&self, arena: &ExprArena, reference: ExprRef) -> Result<()> {
        if self.children.len < 2 {
            return Err(Error::internal(format!(
                "expression {reference} is a conjunction with fewer than two operands"
            )));
        }
        for &child in arena.checked_expr_list(self.children, reference)? {
            validate_backwards(reference, child)?;
        }
        if *arena.expr_type(reference) != LogicalType::Boolean {
            return Err(Error::internal(format!(
                "expression {reference} is a conjunction that does not produce BOOLEAN"
            )));
        }
        Ok(())
    }

    fn with_new_children(
        &self,
        arena: &mut ExprArena,
        children: &[ExprRef],
    ) -> Option<Box<dyn Expression>> {
        let children = arena.add_expr_list(children);
        Some(Box::new(Self { op: self.op, children }))
    }
}
