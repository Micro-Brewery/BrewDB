//! Bound window function call expression (`DuckDB::BoundWindowExpression`).

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use brew_common::{Error, LogicalType, Result};

use super::super::expression::{hash_child, same_expr_lists, validate_backwards};
use super::super::{
    BoundExprVisitor, ExprAccess, ExprArena, ExprRef, Expression, Slice, SortKey, StrRef,
};

/// Window function call evaluated by its enclosing relational window operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WindowExpr {
    /// Arena function identity token.
    pub name: StrRef,
    /// Argument slice in the arena expression list pool.
    pub args: Slice,
    /// Whether duplicate argument tuples are collapsed.
    pub distinct: bool,
    /// Optional `FILTER (WHERE ...)` predicate.
    pub filter: Option<ExprRef>,
    /// Whether `IGNORE NULLS` is set.
    pub ignore_nulls: bool,
    /// In-call `ORDER BY` sort keys slice.
    pub order: Slice,
}

impl Expression for WindowExpr {
    fn kind_name(&self) -> &'static str {
        "window"
    }

    fn for_each_child(&self, arena: &dyn ExprAccess, visit: &mut dyn FnMut(ExprRef)) {
        for &arg in arena.expr_list(self.args) {
            visit(arg);
        }
        if let Some(inner) = self.filter {
            visit(inner);
        }
        for key in arena.sort_key_list(self.order) {
            visit(key.expr);
        }
    }

    fn accept(&self, visitor: &mut dyn BoundExprVisitor) {
        visitor.visit_window(self);
    }

    fn is_window(&self, _arena: &dyn ExprAccess) -> bool {
        true
    }

    fn is_scalar(&self, _arena: &dyn ExprAccess) -> bool {
        false
    }

    fn equals(&self, other: &dyn Expression, arena: &dyn ExprAccess) -> bool {
        let Some(rhs) = other.downcast_ref::<Self>() else {
            return false;
        };
        let lk = arena.sort_key_list(self.order);
        let rk = arena.sort_key_list(rhs.order);
        arena.string(self.name) == arena.string(rhs.name)
            && self.distinct == rhs.distinct
            && self.ignore_nulls == rhs.ignore_nulls
            && lk.len() == rk.len()
            && lk.iter().zip(rk).all(|(l, r)| {
                l.descending == r.descending
                    && l.nulls_first == r.nulls_first
                    && arena.same_expr(l.expr, r.expr)
            })
            && match (self.filter, rhs.filter) {
                (None, None) => true,
                (Some(l), Some(r)) => arena.same_expr(l, r),
                _ => false,
            }
            && same_expr_lists(arena, self.args, rhs.args)
    }

    fn hash_expr(&self, arena: &dyn ExprAccess) -> u64 {
        let mut hasher = DefaultHasher::new();
        self.kind_name().hash(&mut hasher);
        arena.string(self.name).hash(&mut hasher);
        self.distinct.hash(&mut hasher);
        self.ignore_nulls.hash(&mut hasher);
        let list = arena.expr_list(self.args);
        list.len().hash(&mut hasher);
        for &arg in list {
            hash_child(arena, arg, &mut hasher);
        }
        self.filter.is_some().hash(&mut hasher);
        if let Some(inner) = self.filter {
            hash_child(arena, inner, &mut hasher);
        }
        let keys = arena.sort_key_list(self.order);
        keys.len().hash(&mut hasher);
        for SortKey { expr, descending, nulls_first } in keys {
            descending.hash(&mut hasher);
            nulls_first.hash(&mut hasher);
            hash_child(arena, *expr, &mut hasher);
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
        if let Some(filter) = self.filter {
            validate_backwards(reference, filter)?;
            if *arena.expr_type(filter) != LogicalType::Boolean {
                return Err(Error::internal(format!(
                    "expression {reference} has a FILTER that is not BOOLEAN"
                )));
            }
        }
        let end = self.order.start as usize + self.order.len as usize;
        if end > arena.sort_key_count() {
            return Err(Error::internal(format!(
                "expression {reference} names an argument order run that is not in the pool"
            )));
        }
        for key in arena.sort_key_list(self.order) {
            validate_backwards(reference, key.expr)?;
        }
        Ok(())
    }

    fn with_new_children(
        &self,
        arena: &mut ExprArena,
        children: &[ExprRef],
    ) -> Option<Box<dyn Expression>> {
        let arg_count = self.args.len as usize;
        let filter_count = usize::from(self.filter.is_some());
        let order_count = self.order.len as usize;
        if children.len() != arg_count + filter_count + order_count {
            return None;
        }
        let args = arena.add_expr_list(&children[..arg_count]);
        let filter = self.filter.map(|_| children[arg_count]);
        let order_offset = arg_count + filter_count;
        let order = if order_count == 0 {
            self.order
        } else {
            let keys: Vec<SortKey> = arena
                .sort_key_list(self.order)
                .iter()
                .zip(&children[order_offset..])
                .map(|(orig, &expr)| SortKey { expr, ..*orig })
                .collect();
            arena.add_sort_keys(&keys)
        };
        Some(Box::new(Self {
            name: self.name,
            args,
            distinct: self.distinct,
            filter,
            ignore_nulls: self.ignore_nulls,
            order,
        }))
    }
}
