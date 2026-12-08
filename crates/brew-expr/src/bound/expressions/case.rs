//! Bound searched `CASE` expression (`DuckDB::BoundCaseExpression`).

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use brew_common::{Error, LogicalType, Result};

use super::super::expression::{hash_child, validate_backwards};
use super::super::{Arm, BoundExprVisitor, ExprAccess, ExprArena, ExprRef, Expression, Slice};

/// Searched `CASE WHEN ... THEN ... ELSE ... END` expression.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CaseExpr {
    /// `WHEN`/`THEN` arms slice.
    pub arms: Slice,
    /// Optional `ELSE` expression.
    pub otherwise: Option<ExprRef>,
}

impl Expression for CaseExpr {
    fn kind_name(&self) -> &'static str {
        "case"
    }

    fn for_each_child(&self, arena: &dyn ExprAccess, visit: &mut dyn FnMut(ExprRef)) {
        for arm in arena.arm_list(self.arms) {
            visit(arm.when);
            visit(arm.then);
        }
        if let Some(inner) = self.otherwise {
            visit(inner);
        }
    }

    fn accept(&self, visitor: &mut dyn BoundExprVisitor) {
        visitor.visit_case(self);
    }

    fn equals(&self, other: &dyn Expression, arena: &dyn ExprAccess) -> bool {
        let Some(rhs) = other.downcast_ref::<Self>() else {
            return false;
        };
        let la = arena.arm_list(self.arms);
        let ra = arena.arm_list(rhs.arms);
        la.len() == ra.len()
            && la
                .iter()
                .zip(ra)
                .all(|(l, r)| arena.same_expr(l.when, r.when) && arena.same_expr(l.then, r.then))
            && match (self.otherwise, rhs.otherwise) {
                (None, None) => true,
                (Some(l), Some(r)) => arena.same_expr(l, r),
                _ => false,
            }
    }

    fn hash_expr(&self, arena: &dyn ExprAccess) -> u64 {
        let mut hasher = DefaultHasher::new();
        self.kind_name().hash(&mut hasher);
        let list = arena.arm_list(self.arms);
        list.len().hash(&mut hasher);
        for Arm { when, then } in list {
            hash_child(arena, *when, &mut hasher);
            hash_child(arena, *then, &mut hasher);
        }
        self.otherwise.is_some().hash(&mut hasher);
        if let Some(inner) = self.otherwise {
            hash_child(arena, inner, &mut hasher);
        }
        hasher.finish()
    }

    fn validate(&self, arena: &ExprArena, reference: ExprRef) -> Result<()> {
        if self.arms.is_empty() {
            return Err(Error::internal(format!("expression {reference} is a CASE with no arms")));
        }
        let end = self.arms.start as usize + self.arms.len as usize;
        if end > arena.arm_count() {
            return Err(Error::internal(format!(
                "expression {reference} names an arm run that is not in the pool"
            )));
        }
        for arm in arena.arm_list(self.arms) {
            validate_backwards(reference, arm.when)?;
            validate_backwards(reference, arm.then)?;
            if *arena.expr_type(arm.when) != LogicalType::Boolean {
                return Err(Error::internal(format!(
                    "expression {reference} has a WHEN that is not BOOLEAN"
                )));
            }
        }
        if let Some(otherwise) = self.otherwise {
            validate_backwards(reference, otherwise)?;
        }
        Ok(())
    }

    fn with_new_children(
        &self,
        arena: &mut ExprArena,
        children: &[ExprRef],
    ) -> Option<Box<dyn Expression>> {
        let arm_count = self.arms.len as usize;
        let expected = arm_count * 2 + usize::from(self.otherwise.is_some());
        if children.len() != expected {
            return None;
        }
        let mut arms = Vec::with_capacity(arm_count);
        for i in 0..arm_count {
            arms.push(Arm { when: children[i * 2], then: children[i * 2 + 1] });
        }
        let arms = arena.add_arms(&arms);
        let otherwise = self.otherwise.map(|_| children[arm_count * 2]);
        Some(Box::new(Self { arms, otherwise }))
    }
}
