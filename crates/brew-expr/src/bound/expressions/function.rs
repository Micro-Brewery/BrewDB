//! Bound scalar function call expression (`DuckDB::BoundFunctionExpression`).

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use brew_common::{Error, Result};

use super::super::expression::{hash_child, same_expr_lists, validate_backwards};
use super::super::{BoundExprVisitor, ExprAccess, ExprArena, ExprRef, Expression, Slice, StrRef};
use crate::function::{ErrorBehavior, NullBehavior, Volatility};

/// Scalar function call already resolved to one overload by the binder.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FunctionExpr {
    /// Arena function identity token.
    pub name: StrRef,
    /// Argument slice in the arena expression list pool.
    pub args: Slice,
}

impl Expression for FunctionExpr {
    fn kind_name(&self) -> &'static str {
        "function"
    }

    fn for_each_child(&self, arena: &dyn ExprAccess, visit: &mut dyn FnMut(ExprRef)) {
        for &arg in arena.expr_list(self.args) {
            visit(arg);
        }
    }

    fn accept(&self, visitor: &mut dyn BoundExprVisitor) {
        visitor.visit_function(self);
    }

    fn is_volatile(&self, arena: &dyn ExprAccess) -> bool {
        if arena.function(self.name).is_some_and(|f| {
            f.descriptor().volatility == Volatility::Volatile || f.descriptor().side_effects
        }) {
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
        if arena.is_function_volatile(self.name) {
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
        arena
            .function(self.name)
            .is_some_and(|f| f.descriptor().null_behavior == NullBehavior::Strict)
    }

    fn is_foldable(&self, arena: &dyn ExprAccess) -> bool {
        if arena.function(self.name).is_some_and(|f| {
            f.descriptor().volatility != Volatility::Immutable
                || f.descriptor().side_effects
                || f.descriptor().errors == ErrorBehavior::ExecutionOnly
        }) {
            return false;
        }
        self.is_scalar(arena)
            && !self.is_volatile(arena)
            && !self.requires_rebind(arena)
            && !self.is_aggregate(arena)
            && !self.is_window(arena)
            && !self.has_lambda(arena)
    }

    fn can_throw(&self, _arena: &dyn ExprAccess) -> bool {
        true
    }

    fn equals(&self, other: &dyn Expression, arena: &dyn ExprAccess) -> bool {
        let Some(rhs) = other.downcast_ref::<Self>() else {
            return false;
        };
        let same_fn = arena.string(self.name) == arena.string(rhs.name)
            || match (arena.function(self.name), arena.function(rhs.name)) {
                (Some(lf), Some(rf)) => {
                    lf.version() == rf.version() && lf.descriptor() == rf.descriptor()
                }
                _ => false,
            };
        same_fn && same_expr_lists(arena, self.args, rhs.args)
    }

    fn hash_expr(&self, arena: &dyn ExprAccess) -> u64 {
        let mut hasher = DefaultHasher::new();
        self.kind_name().hash(&mut hasher);
        if let Some(bound) = arena.function(self.name) {
            bound.version().hash(&mut hasher);
            bound.descriptor().name.hash(&mut hasher);
        } else {
            arena.string(self.name).hash(&mut hasher);
        }
        let list = arena.expr_list(self.args);
        list.len().hash(&mut hasher);
        for &arg in list {
            hash_child(arena, arg, &mut hasher);
        }
        hasher.finish()
    }

    fn validate(&self, arena: &ExprArena, reference: ExprRef) -> Result<()> {
        if self.name as usize >= arena.string_count() {
            return Err(Error::internal(format!(
                "expression {reference} names a function that is not in the string table"
            )));
        }
        for &arg in arena.checked_expr_list(self.args, reference)? {
            validate_backwards(reference, arg)?;
        }
        Ok(())
    }

    fn with_new_children(
        &self,
        arena: &mut ExprArena,
        children: &[ExprRef],
    ) -> Option<Box<dyn Expression>> {
        let args = arena.add_expr_list(children);
        Some(Box::new(Self { name: self.name, args }))
    }
}
