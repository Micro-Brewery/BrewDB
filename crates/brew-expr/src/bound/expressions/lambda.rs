//! Bound inline lambda and lambda parameter expressions
//! (`DuckDB::BoundLambdaExpression` and `DuckDB::BoundLambdaRefExpression`).

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use brew_common::Result;

use super::super::expression::{hash_child, validate_backwards};
use super::super::{
    BoundExprVisitor, ColumnBinding, ExprAccess, ExprArena, ExprRef, Expression, Slice,
};

/// Inline lambda expression passed to higher-order list functions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LambdaExpr {
    /// Table index under which parameters are bound.
    pub table: u32,
    /// Parameter names slice.
    pub params: Slice,
    /// Lambda body expression.
    pub body: ExprRef,
}

impl Expression for LambdaExpr {
    fn kind_name(&self) -> &'static str {
        "lambda"
    }

    fn for_each_child(&self, _arena: &dyn ExprAccess, visit: &mut dyn FnMut(ExprRef)) {
        visit(self.body);
    }

    fn accept(&self, visitor: &mut dyn BoundExprVisitor) {
        visitor.visit_lambda(self);
    }

    fn is_scalar(&self, _arena: &dyn ExprAccess) -> bool {
        false
    }

    fn has_lambda(&self, _arena: &dyn ExprAccess) -> bool {
        true
    }

    fn equals(&self, other: &dyn Expression, arena: &dyn ExprAccess) -> bool {
        let Some(rhs) = other.downcast_ref::<Self>() else {
            return false;
        };
        let lp = arena.name_list(self.params);
        let rp = arena.name_list(rhs.params);
        self.table == rhs.table
            && lp.len() == rp.len()
            && lp.iter().zip(rp).all(|(&l, &r)| arena.string(l) == arena.string(r))
            && arena.same_expr(self.body, rhs.body)
    }

    fn hash_expr(&self, arena: &dyn ExprAccess) -> u64 {
        let mut hasher = DefaultHasher::new();
        self.kind_name().hash(&mut hasher);
        self.table.hash(&mut hasher);
        let names = arena.name_list(self.params);
        names.len().hash(&mut hasher);
        for &name in names {
            arena.string(name).hash(&mut hasher);
        }
        hash_child(arena, self.body, &mut hasher);
        hasher.finish()
    }

    fn validate(&self, _arena: &ExprArena, reference: ExprRef) -> Result<()> {
        validate_backwards(reference, self.body)
    }

    fn with_new_children(
        &self,
        _arena: &mut ExprArena,
        children: &[ExprRef],
    ) -> Option<Box<dyn Expression>> {
        let &[body] = children else { return None };
        Some(Box::new(Self { table: self.table, params: self.params, body }))
    }
}

/// Reference to a parameter of an enclosing [`LambdaExpr`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct LambdaParamExpr {
    /// Parameter binding `(table, column)`.
    pub binding: ColumnBinding,
}

impl LambdaParamExpr {
    /// Creates a lambda parameter reference for `binding`.
    #[must_use]
    pub const fn new(binding: ColumnBinding) -> Self {
        Self { binding }
    }
}

impl Expression for LambdaParamExpr {
    fn kind_name(&self) -> &'static str {
        "lambda_param"
    }

    fn for_each_child(&self, _arena: &dyn ExprAccess, _visit: &mut dyn FnMut(ExprRef)) {}

    fn accept(&self, visitor: &mut dyn BoundExprVisitor) {
        visitor.visit_lambda_param(self);
    }

    fn is_scalar(&self, _arena: &dyn ExprAccess) -> bool {
        false
    }

    fn has_lambda(&self, _arena: &dyn ExprAccess) -> bool {
        true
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
