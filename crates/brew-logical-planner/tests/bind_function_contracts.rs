//! An extension's literal-dependent return field reaches the real SQL binder.
use brew_common::{Error, LogicalType, Result, Session, Value};
use brew_expr::function::{
    FunctionDescriptor, Nullability, ScalarFunction, ScalarFunctionArgs, Signature,
};
use brew_functions::common::{
    FunctionBindArgs, FunctionRegistry, ResolvedSignature, ScalarFunctionBinding,
    ScalarFunctionFactory,
};
use brew_vector::Vector;
use std::sync::Arc;

#[derive(Debug)]
struct LiteralResult;
impl ScalarFunctionFactory for LiteralResult {
    fn resolve_field(&self, args: FunctionBindArgs<'_>) -> Result<Option<ResolvedSignature>> {
        args.validate()?;
        let Some(Value::Varchar(name)) = args.literal(0) else {
            return Err(Error::binder("literal_result requires a literal result kind"));
        };
        let returns = if name == "text" { LogicalType::Varchar } else { LogicalType::BigInt };
        Ok(Some(ResolvedSignature {
            signature: Signature { arguments: vec![LogicalType::Varchar], returns },
            nullability: Nullability::Never,
        }))
    }
    fn bind(&self, signature: &Signature) -> Result<Option<ScalarFunctionBinding>> {
        Ok(Some(ScalarFunctionBinding {
            descriptor: FunctionDescriptor::scalar(
                "literal_result",
                signature.arguments.clone(),
                signature.returns.clone(),
            ),
            implementation: Arc::new(LiteralResult),
        }))
    }
}
impl ScalarFunction for LiteralResult {
    fn evaluate(&self, args: ScalarFunctionArgs<'_>) -> Result<Vector> {
        assert_eq!(args.return_field.nullability, Nullability::Never);
        let value = if args.return_field.logical_type == &LogicalType::Varchar {
            Value::Varchar("seven".into())
        } else {
            Value::BigInt(7)
        };
        Ok(Vector::constant(args.return_field.logical_type.clone(), value, args.rows))
    }
}
#[test]
fn sql_binding_passes_literal_facts_and_retains_the_inferred_return_field() {
    let mut registry = FunctionRegistry::default();
    registry.register_scalar_definition("literal_result", &[], Arc::new(LiteralResult)).unwrap();
    let parameters = brew_logical_planner::bind::Parameters::new();
    let catalog = brew_catalog::Catalog::new();
    let ast =
        brew_parser_duckdb::parse_ast("SELECT literal_result('text'), literal_result('integer')")
            .unwrap();
    let session = Session::default();
    let bind =
        brew_logical_planner::BindContext::new(&catalog, &session).with_functions(registry.view());
    let ctx = brew_logical_planner::StatementContext::new(&bind, &parameters);
    let statements = brew_parser::statement::from_ast(ast);
    let stmt = brew_parser::statement::single_statement(&statements).unwrap();
    let plan = brew_logical_planner::Binder::bind(&ctx, stmt).unwrap().into_query().unwrap();
    let mut found = Vec::new();
    for at in 0..plan.expr_count() {
        let at = at as u32;
        if let Some(&brew_expr::FunctionExpr { name, .. }) =
            plan.expr_as::<brew_expr::FunctionExpr>(at)
            && plan.function(name).is_some()
        {
            found.push(brew_functions::scalar::evaluation::value_of(&plan, at).unwrap().unwrap());
        }
    }
    assert_eq!(found, [Value::Varchar("seven".into()), Value::BigInt(7)]);
}
