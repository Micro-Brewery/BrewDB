//! Phase-specific borrowed function arguments, using the existing Vector representation.
use super::{Signature, Written};
use brew_common::{Error, LogicalType, Result, Value};
use brew_vector::Vector;

/// Inferred expression fact. This is independent of a column's DDL NOT NULL declaration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Nullability {
    Never,
    Nullable,
    #[default]
    Unknown,
}
/// The result field of an expression; borrowed during batch execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReturnField<'a> {
    pub logical_type: &'a LogicalType,
    pub nullability: Nullability,
}
/// Types and optional facts available before overload selection. Empty fact slices mean unknown.
/// Known literals are values, including SQL NULL; None means no known literal.
#[derive(Debug, Clone, Copy)]
pub struct FunctionBindArgs<'a> {
    pub types: &'a [LogicalType],
    pub literals: &'a [Option<Value>],
    pub nullability: &'a [Nullability],
}
impl<'a> FunctionBindArgs<'a> {
    pub const fn types(types: &'a [LogicalType]) -> Self {
        Self { types, literals: &[], nullability: &[] }
    }
    pub fn validate(&self) -> Result<()> {
        if (!self.literals.is_empty() && self.literals.len() != self.types.len())
            || (!self.nullability.is_empty() && self.nullability.len() != self.types.len())
        {
            return Err(Error::internal("function argument facts do not match argument types"));
        }
        Ok(())
    }
    pub fn literal(&self, at: usize) -> Option<&Value> {
        self.literals.get(at).and_then(Option::as_ref)
    }
    pub fn nullable(&self, at: usize) -> Nullability {
        if let Some(value) = self.literal(at) {
            return if value.is_null() { Nullability::Nullable } else { Nullability::Never };
        }
        self.nullability.get(at).copied().unwrap_or_default()
    }
}
/// A chosen signature and the inferred result fact. Literal-aware factories may refine either.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedSignature {
    pub signature: Signature,
    pub nullability: Nullability,
}
/// Preparation has access to the final signature and literals, once per executor.
#[derive(Debug, Clone, Copy)]
pub struct ScalarPrepareArgs<'a> {
    pub signature: &'a Signature,
    pub literals: &'a [Option<Value>],
    pub return_field: ReturnField<'a>,
}
/// One batch, including zero-argument functions and empty batches. No operand cloning or decoding.
#[derive(Clone, Copy)]
pub struct ScalarFunctionArgs<'a> {
    pub arguments: &'a [&'a Vector],
    pub rows: usize,
    pub return_field: ReturnField<'a>,
    pub written: Written<'a>,
}

impl std::fmt::Debug for ScalarFunctionArgs<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScalarFunctionArgs")
            .field("arguments", &self.arguments)
            .field("rows", &self.rows)
            .field("return_field", &self.return_field)
            .field("written", &self.written.is_some())
            .finish()
    }
}

/// Conservative facts from the bound expression itself, without consulting a DDL Field.
pub fn expression_nullability(
    access: &impl crate::ExprAccess,
    expr: crate::ExprRef,
) -> Nullability {
    struct NullabilityVisitor<'a, A: crate::ExprAccess> {
        access: &'a A,
        out: Nullability,
    }
    impl<A: crate::ExprAccess> crate::BoundExprVisitor for NullabilityVisitor<'_, A> {
        fn visit_column(&mut self, _: &crate::ColumnExpr) {}
        fn visit_input(&mut self, _: &crate::InputExpr) {}
        fn visit_constant(&mut self, node: &crate::ConstantExpr) {
            self.out = if self.access.value(node.value).is_null() {
                Nullability::Nullable
            } else {
                Nullability::Never
            };
        }
        fn visit_cast(&mut self, node: &crate::CastExpr) {
            self.out = if node.try_cast {
                Nullability::Nullable
            } else {
                expression_nullability(self.access, node.input)
            };
        }
        fn visit_compare(&mut self, node: &crate::CompareExpr) {
            self.out = match node.op {
                crate::CompareOp::DistinctFrom | crate::CompareOp::NotDistinctFrom => {
                    Nullability::Never
                }
                _ => Nullability::Unknown,
            };
        }
        fn visit_conjunction(&mut self, _: &crate::ConjunctionExpr) {}
        fn visit_function(&mut self, node: &crate::FunctionExpr) {
            self.out = self
                .access
                .function(node.name)
                .map_or(Nullability::Unknown, |f| f.descriptor().return_nullability);
        }
        fn visit_aggregate(&mut self, _: &crate::AggregateExpr) {}
        fn visit_window(&mut self, _: &crate::WindowExpr) {}
        fn visit_case(&mut self, _: &crate::CaseExpr) {}
        fn visit_lambda(&mut self, _: &crate::LambdaExpr) {}
        fn visit_lambda_param(&mut self, _: &crate::LambdaParamExpr) {}
        fn visit_extension(&mut self, _: &dyn crate::Expression) {}
    }
    let mut visitor = NullabilityVisitor { access, out: Nullability::Unknown };
    access.expression(expr).accept(&mut visitor);
    visitor.out
}
