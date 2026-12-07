//! Column-slot binding without copying the logical expression arena.

use std::collections::{BTreeMap, BTreeSet};

use brew_common::{Error, LogicalType, Result, Span, Value};
use brew_expr::{
    Arm, Expr, ExprAccess, ExprRef, Expression, InputExpr, Slice, SortKey, StrRef, ValueRef,
};

use crate::Schema;

/// Operator-scoped replacements of logical column leaves with physical input slots.
///
/// All other nodes, constants, types and function leases stay in their original pools. Separate
/// bindings can resolve the same expression against different input layouts without modifying it.
#[derive(Debug, Clone, Default)]
pub struct InputBindings {
    columns: BTreeMap<ExprRef, InputExpr>,
}

impl InputBindings {
    /// Resolve scalar expressions against one operator's input, preserving the source arena.
    ///
    /// # Errors
    /// If a column is missing, has the wrong type, or an expression requires another scope.
    pub fn resolve(source: &impl ExprAccess, roots: &[ExprRef], input: &Schema) -> Result<Self> {
        let mut resolved = Self::default();
        let mut visited = BTreeSet::new();
        for &root in roots {
            resolved.bind(source, root, input, &mut visited)?;
        }
        Ok(resolved)
    }

    fn bind(
        &mut self,
        source: &impl ExprAccess,
        at: ExprRef,
        input: &Schema,
        visited: &mut BTreeSet<ExprRef>,
    ) -> Result<()> {
        if !visited.insert(at) {
            return Ok(());
        }
        match source.expr(at) {
            Expr::Column(binding) => {
                let position = input.position_of(binding).ok_or_else(|| {
                    Error::internal(format!(
                        "column #{}.{} is absent from its physical input layout",
                        binding.table, binding.column
                    ))
                })?;
                if &input.fields()[position].ty != source.expr_type(at) {
                    return Err(Error::internal("physical input column has a different type"));
                }
                let position = u32::try_from(position)
                    .map_err(|_| Error::internal("physical input has too many columns"))?;
                self.columns.insert(at, InputExpr { index: position });
            }
            Expr::Input(_) => {
                return Err(Error::internal("physical binding was given an execution slot"));
            }
            Expr::Aggregate { .. } | Expr::Window { .. } => {
                return Err(Error::internal(
                    "a relational call appeared in a scalar physical node",
                ));
            }
            Expr::Lambda { .. } | Expr::LambdaParam(_) => {}
            _ => {}
        }
        let mut result = Ok(());
        source.for_each_operand(at, &mut |child| {
            if result.is_ok() {
                result = self.bind(source, child, input, visited);
            }
        });
        result
    }

    /// Re-resolve this binding to detect an input-layout change.
    ///
    /// # Errors
    /// If the recorded executable slots no longer agree with the current input.
    pub fn validate(
        &self,
        source: &impl ExprAccess,
        roots: &[ExprRef],
        schema: &Schema,
    ) -> Result<()> {
        validate_inputs(source, roots, schema, self)
    }

    /// Borrow the common expression representation with this operator's slot replacements.
    #[must_use]
    pub fn expressions<'a, E: ExprAccess>(&'a self, source: &'a E) -> InputExpressions<'a, E> {
        InputExpressions { source, bindings: self }
    }
}

/// A physical-stage read view over the same bound expression vocabulary and original pools.
///
/// Its borrow cannot outlive either the operator-scoped binding or the source. Preparation reads
/// through the original ExprAccess, including parameter-read tracking and selected function leases.
#[derive(Debug)]
pub struct InputExpressions<'a, E> {
    source: &'a E,
    bindings: &'a InputBindings,
}

impl<E: ExprAccess> ExprAccess for InputExpressions<'_, E> {
    fn expression(&self, reference: ExprRef) -> &dyn Expression {
        self.bindings
            .columns
            .get(&reference)
            .map_or_else(|| self.source.expression(reference), |input| input as &dyn Expression)
    }

    fn as_access(&self) -> &dyn ExprAccess {
        self
    }

    fn expr_type(&self, reference: ExprRef) -> &LogicalType {
        self.source.expr_type(reference)
    }

    fn expr_span(&self, reference: ExprRef) -> Span {
        self.source.expr_span(reference)
    }

    fn value(&self, reference: ValueRef) -> &Value {
        self.source.value(reference)
    }

    fn string(&self, reference: StrRef) -> &str {
        self.source.string(reference)
    }

    fn expr_list(&self, slice: Slice) -> &[ExprRef] {
        self.source.expr_list(slice)
    }

    fn name_list(&self, slice: Slice) -> &[StrRef] {
        self.source.name_list(slice)
    }

    fn sort_key_list(&self, slice: Slice) -> &[SortKey] {
        self.source.sort_key_list(slice)
    }

    fn arm_list(&self, slice: Slice) -> &[Arm] {
        self.source.arm_list(slice)
    }

    fn function(&self, name: StrRef) -> Option<&brew_expr::function::BoundFunction> {
        self.source.function(name)
    }

    fn function_version(&self) -> Option<u64> {
        self.source.function_version()
    }
}

fn validate_inputs(
    source: &impl ExprAccess,
    roots: &[ExprRef],
    schema: &Schema,
    bindings: &InputBindings,
) -> Result<()> {
    let expected = InputBindings::resolve(source, roots, schema)?;
    let actual = bindings.expressions(source);
    let resolved = expected.expressions(source);
    fn check(
        source: &impl ExprAccess,
        actual: &impl ExprAccess,
        expected: &impl ExprAccess,
        at: ExprRef,
    ) -> Result<()> {
        if actual.expr(at) != expected.expr(at) {
            return Err(Error::internal(
                "physical expression binding is stale for its input layout",
            ));
        }
        let mut result = Ok(());
        source.for_each_operand(at, &mut |child| {
            if result.is_ok() {
                result = check(source, actual, expected, child);
            }
        });
        result
    }
    for &root in roots {
        check(source, &actual, &resolved, root)?;
    }
    Ok(())
}
