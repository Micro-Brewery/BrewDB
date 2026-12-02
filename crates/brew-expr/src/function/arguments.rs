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
    match *access.expr(expr) {
        crate::Expr::Constant(value) => {
            if access.value(value).is_null() {
                Nullability::Nullable
            } else {
                Nullability::Never
            }
        }
        crate::Expr::Cast { input, try_cast: false } => expression_nullability(access, input),
        crate::Expr::Cast { try_cast: true, .. } => Nullability::Nullable,
        crate::Expr::Function { name, .. } => access
            .function(name)
            .map_or(Nullability::Unknown, |f| f.descriptor().return_nullability),
        crate::Expr::Compare {
            op: crate::CompareOp::DistinctFrom | crate::CompareOp::NotDistinctFrom,
            ..
        } => Nullability::Never,
        _ => Nullability::Unknown,
    }
}
