//! Rich binding facts and batch boundaries work without a relational plan.
use brew_common::{Error, LogicalType, Result, Value};
use brew_expr::function::{
    FunctionDescriptor, Nullability, ScalarFunction, ScalarFunctionArgs, Signature,
};
use brew_expr::{CaseExpr, ExprArena, FunctionExpr};
use brew_functions::registry::{
    FunctionBindArgs, FunctionRegistry, ResolvedSignature, ScalarFunctionBinding,
    ScalarFunctionFactory,
};
use brew_vector::Vector;
use std::sync::Arc;

#[derive(Debug)]
struct Identity;
impl ScalarFunctionFactory for Identity {
    fn resolve_field(&self, args: FunctionBindArgs<'_>) -> Result<Option<ResolvedSignature>> {
        args.validate()?;
        Ok(Some(ResolvedSignature {
            signature: Signature { arguments: args.types.to_vec(), returns: LogicalType::BigInt },
            nullability: args.nullable(0),
        }))
    }
    fn bind(&self, signature: &Signature) -> Result<Option<ScalarFunctionBinding>> {
        Ok(Some(ScalarFunctionBinding {
            descriptor: FunctionDescriptor::scalar(
                "identity",
                signature.arguments.clone(),
                signature.returns.clone(),
            ),
            implementation: Arc::new(Identity),
        }))
    }
}
impl ScalarFunction for Identity {
    fn evaluate(&self, args: ScalarFunctionArgs<'_>) -> Result<Vector> {
        assert_eq!(args.return_field.logical_type, &LogicalType::BigInt);
        Ok(args.arguments[0].clone())
    }
}

#[test]
fn literal_nullability_keeps_independent_expression_leases_and_aliases() {
    let mut registry = FunctionRegistry::default();
    registry
        .register_scalar_definition("identity", &[("alias", "identity")], Arc::new(Identity))
        .unwrap();
    let view = registry.view();
    let types = [LogicalType::BigInt];
    let literal = [Some(Value::BigInt(7))];
    let null = [Some(Value::Null)];
    let bind = |name, literals| {
        view.resolve_with(name, FunctionBindArgs { types: &types, literals, nullability: &[] })
            .unwrap()
            .unwrap()
    };
    let nonnull = bind("ALIAS", &literal);
    let nullable = bind("identity", &null);
    assert_eq!(nonnull.id(), bind("identity", &literal).id());
    assert_eq!(nullable.id(), bind("alias", &null).id());
    assert_eq!(nonnull.return_field().nullability, Nullability::Never);
    assert_eq!(nullable.return_field().nullability, Nullability::Nullable);
    let mut arena = ExprArena::default();
    let first = arena.bind_function(nonnull);
    let second = arena.bind_function(nullable);
    assert_ne!(first, second);
    assert_eq!(arena.function(first).unwrap().return_field().nullability, Nullability::Never);
    assert_eq!(arena.function(second).unwrap().return_field().nullability, Nullability::Nullable);
    assert!(
        view.resolve_with(
            "identity",
            FunctionBindArgs { types: &types, literals: &[None, None], nullability: &[] }
        )
        .is_err()
    );
}

#[derive(Debug)]
struct RowCount;
impl ScalarFunction for RowCount {
    fn evaluate(&self, args: ScalarFunctionArgs<'_>) -> Result<Vector> {
        assert!(args.arguments.is_empty());
        assert_eq!(args.return_field.nullability, Nullability::Never);
        Ok(Vector::constant(
            args.return_field.logical_type.clone(),
            Value::BigInt(args.rows as i64),
            args.rows,
        ))
    }
}
#[test]
fn zero_argument_batches_preserve_logical_row_counts_and_result_fields() {
    let mut registry = FunctionRegistry::default();
    let mut descriptor = FunctionDescriptor::scalar("rows", vec![], LogicalType::BigInt);
    descriptor.return_nullability = Nullability::Never;
    let function = registry.register_scalar(descriptor, Arc::new(RowCount)).unwrap();
    assert_eq!(function.evaluate(&[], 0).unwrap().len(), 0);
    let result = function.evaluate(&[], 11).unwrap();
    assert_eq!(result.len(), 11);
    assert_eq!(result.value_at(10), Value::BigInt(11));
}

#[derive(Debug)]
struct Fails;
impl ScalarFunction for Fails {
    fn evaluate(&self, _: ScalarFunctionArgs<'_>) -> Result<Vector> {
        Err(Error::invalid_input("selected failure"))
    }
}
struct NoLegacy;
impl brew_expr::function::evaluation::ConstantSemantics for NoLegacy {
    fn cast_is_constant(&self, _: &LogicalType, _: &LogicalType) -> bool {
        false
    }
    fn cast(&self, _: &Value, _: &LogicalType, _: &LogicalType, _: bool) -> Result<Value> {
        unreachable!()
    }
    fn compare(&self, _: brew_expr::CompareOp, _: &Value, _: &Value) -> Result<Value> {
        unreachable!()
    }
    fn combine(&self, _: brew_expr::ConjunctionOp, _: &[Value]) -> Result<Value> {
        unreachable!()
    }
    fn folds(&self, _: &str, _: usize, _: bool) -> bool {
        true
    }
    fn call(
        &self,
        _: &str,
        _: &[Value],
        _: &[brew_expr::ExprRef],
        _: &LogicalType,
        _: &impl brew_expr::ExprAccess,
    ) -> Result<Option<Value>> {
        unreachable!()
    }
}
#[test]
fn constant_evaluation_uses_the_arena_and_preserves_case_and_try_errors() {
    use brew_expr::function::evaluation::value_of;
    let mut registry = FunctionRegistry::default();
    let function = registry
        .register_scalar(
            FunctionDescriptor::scalar("fails", vec![], LogicalType::BigInt),
            Arc::new(Fails),
        )
        .unwrap();
    let mut arena = ExprArena::default();
    let name = arena.bind_function(function);
    let fails = arena
        .add_expression(FunctionExpr { name, args: brew_expr::Slice::EMPTY }, LogicalType::BigInt);
    let no = arena.add_constant(Value::Boolean(false));
    let answer = arena.add_constant(Value::BigInt(42));
    let arms = arena.add_arms(&[brew_expr::Arm { when: no, then: fails }]);
    let case =
        arena.add_expression(CaseExpr { arms, otherwise: Some(answer) }, LogicalType::BigInt);
    assert_eq!(value_of(&arena, case, &NoLegacy).unwrap(), Some(Value::BigInt(42)));
    assert!(value_of(&arena, fails, &NoLegacy).is_err());
    let name = arena.intern("try");
    let args = arena.add_expr_list(&[fails]);
    let attempt = arena.add_expression(FunctionExpr { name, args }, LogicalType::BigInt);
    assert_eq!(value_of(&arena, attempt, &NoLegacy).unwrap(), Some(Value::Null));
}
