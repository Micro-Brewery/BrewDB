//! Integration tests for [`BindContext`], [`StatementContext`], and [`Binder`].

use std::collections::hash_map::DefaultHasher;
use std::fmt::Write as _;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use brew_catalog::{Catalog, QualifiedName};
use brew_common::{Field, LogicalType, Result, Session, Span, Value};
use brew_expr::{ExprAccess, ExprArena, ExprRef, Expression};
use brew_functions::table::{TableFunction, TableFunctionArgs, TableFunctionBindData};
use brew_logical_planner::bind::{
    BindContext, BindDispatchContext, Binder, Bound, ExprBindContext, ExprBinderRule, Parameters,
    StatementContext, new_expr_dispatcher, new_statement_dispatcher,
};
use brew_parser::ast::{self, Ast};
use brew_parser::dialect::ParseMode;
use brew_parser::statement::{
    ScopedStatementDispatcher, ScopedStatementHandler, SqlStatement, StatementKind,
    StatementProperties, from_ast, single_statement,
};
use brew_parser::{ParsedExpression, ast::ExprRef as AstExprRef};
use brew_storage::table_scanner::{
    LocalScanCursor, MorselPlan, ScanCapabilities, ScanHints, ScanRequest, ScanStatus, TableScanner,
};
use brew_vector::Chunk;

#[derive(Debug, Clone)]
struct CustomPingStmt {
    target: Option<String>,
}

impl SqlStatement for CustomPingStmt {
    fn kind(&self) -> StatementKind {
        StatementKind::Custom("ping")
    }

    fn span(&self) -> Span {
        Span::new(0, 4)
    }

    fn source_text(&self) -> &str {
        "PING"
    }

    fn properties(&self) -> StatementProperties {
        StatementProperties::query()
    }

    fn clone_statement(&self) -> Box<dyn SqlStatement> {
        Box::new(self.clone())
    }

    fn deparse(&self) -> String {
        "PING".into()
    }
}

#[derive(Debug)]
struct CustomPingHandler;

impl ScopedStatementHandler<BindDispatchContext, Bound> for CustomPingHandler {
    fn handle(&self, stmt: &dyn SqlStatement, ctx: &mut StatementContext<'_>) -> Result<Bound> {
        let ping = stmt.downcast_ref::<CustomPingStmt>().expect("ping statement");
        assert!(ctx.table_functions().contains("host_custom_table"));
        assert_eq!(ctx.parameters().get("1"), Some(&Value::BigInt(1)));
        ctx.outlined = true;
        Ok(Bound::Checkpoint(ping.target.clone()))
    }
}

#[derive(Debug)]
struct DummyBind(Vec<Field>);
impl TableFunctionBindData for DummyBind {
    fn schema(&self) -> &[Field] {
        &self.0
    }
}

#[derive(Debug)]
struct DummySource(Vec<Field>);
#[derive(Debug)]
struct DummyCursor;
impl LocalScanCursor for DummyCursor {
    fn next_chunk(&mut self, _out: &mut Chunk) -> Result<ScanStatus> {
        Ok(ScanStatus::Finished)
    }
}
impl TableScanner for DummySource {
    fn name(&self) -> &'static str {
        "dummy"
    }
    fn schema(&self) -> &[Field] {
        &self.0
    }
    fn capabilities(&self) -> ScanCapabilities {
        ScanCapabilities::default()
    }
    fn prepare(&self, _hints: &ScanHints) -> Result<MorselPlan> {
        Ok(MorselPlan { morsel_count: Some(0), estimated_rows: Some(0), max_threads: 1 })
    }
    fn init_local(&self) -> Result<Box<dyn LocalScanCursor>> {
        Ok(Box::new(DummyCursor))
    }
}

#[derive(Debug)]
struct HostCustomTable;
impl TableFunction for HostCustomTable {
    fn name(&self) -> &str {
        "host_custom_table"
    }
    fn bind(&self, _args: &TableFunctionArgs) -> Result<Arc<dyn TableFunctionBindData>> {
        Ok(Arc::new(DummyBind(vec![Field::new("id", LogicalType::BigInt)])))
    }
    fn create_scanner(
        &self,
        bind_data: &Arc<dyn TableFunctionBindData>,
        _request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        Ok(Arc::new(DummySource(bind_data.schema().to_vec())))
    }
}

#[test]
fn statement_parameters_can_change_without_copying_the_environment() {
    let catalog = Catalog::new();
    let session = Session::new();
    let bind = BindContext::new(&catalog, &session);
    let outer_values = Parameters::positional(vec![Value::BigInt(1)]);
    let outer = StatementContext::new(&bind, &outer_values);
    {
        let inner_values = Parameters::positional(vec![Value::BigInt(2)]);
        let inner = StatementContext::new(&bind, &inner_values);
        assert!(std::ptr::eq(outer.bind, inner.bind));
        assert!(std::ptr::eq(outer.functions(), inner.functions()));
        assert!(std::ptr::eq(inner.parameters(), &inner_values));
    }
    assert!(std::ptr::eq(outer.parameters(), &outer_values));
}

#[test]
fn binder_binds_sql_with_a_catalog_and_session() -> Result<()> {
    let mut catalog = Catalog::new();
    catalog.create_table(
        QualifiedName::new("memory", "main", "items"),
        vec![Field::new("id", LogicalType::Integer), Field::new("price", LogicalType::BigInt)],
    )?;
    let session = Session::new();
    let functions = brew_functions::builtin_function_view()?;
    let dialect = brew_parser_duckdb::DuckDbDialect::new();
    let env = BindContext::new(&catalog, &session).with_functions(functions).with_dialect(&dialect);
    let parameters = Parameters::new();
    let ctx = StatementContext::new(&env, &parameters);

    let batch = env
        .dialect()
        .parse_statements("SELECT id, price + 1 FROM items WHERE id > 0", ParseMode::Strict)?;
    let bound = Binder::bind(&ctx, single_statement(&batch.statements)?)?;
    let Bound::Query(plan) = bound else {
        panic!("expected Bound::Query");
    };
    plan.validate()?;
    assert!(plan.to_string().contains("TableScan memory.main.items"), "{plan}");
    Ok(())
}

#[test]
fn parser_selects_one_statement_and_bound_checks_for_a_query() -> Result<()> {
    let catalog = Catalog::new();
    let session = Session::new();
    let dialect = brew_parser_duckdb::DuckDbDialect::new();
    let bind = BindContext::new(&catalog, &session).with_dialect(&dialect);
    let params = Parameters::new();
    let ctx = StatementContext::new(&bind, &params);
    for sql in ["", "SELECT 1; SELECT 2"] {
        let batch = bind.dialect().parse_statements(sql, ParseMode::Strict)?;
        assert!(single_statement(&batch.statements).is_err());
    }
    let batch =
        bind.dialect().parse_statements("CREATE TABLE items (id INT)", ParseMode::Strict)?;
    let bound = Binder::bind(&ctx, single_statement(&batch.statements)?)?;
    assert!(matches!(bound, Bound::CreateTable(_)));
    assert!(bound.into_query().is_err());
    Ok(())
}

#[test]
fn bind_context_supplies_custom_dispatcher_and_table_functions() -> Result<()> {
    let catalog = Catalog::new();
    let session = Session::new();
    let mut functions = brew_functions::common::FunctionRegistry::builtins(|_| Ok(()))?;
    functions.register_table_definition(Arc::new(HostCustomTable))?;

    let mut dispatcher: ScopedStatementDispatcher<BindDispatchContext, Bound> =
        new_statement_dispatcher();
    dispatcher.register::<CustomPingStmt>(Arc::new(CustomPingHandler));

    let dialect = brew_parser_duckdb::DuckDbDialect::new();
    let env = BindContext::new(&catalog, &session)
        .with_functions(functions.view())
        .with_dialect(&dialect)
        .with_dispatcher(&dispatcher);

    assert!(env.functions().tables().contains("host_custom_table"));
    assert!(env.functions().tables().contains("range"));
    assert_eq!(env.dialect().name(), "duckdb");

    let parameters = Parameters::new();
    let ctx = StatementContext::new(&env, &parameters);
    for sql in [
        "EXPLAIN SELECT id FROM host_custom_table()",
        "CREATE MACRO from_host() AS TABLE SELECT id FROM host_custom_table()",
    ] {
        let batch = env.dialect().parse_statements(sql, ParseMode::Strict)?;
        Binder::bind(&ctx, single_statement(&batch.statements)?)?;
    }
    let values = Parameters::positional(vec![Value::BigInt(1)]);
    let ctx = StatementContext::new(&env, &values);
    let bound = Binder::bind(&ctx, &CustomPingStmt { target: Some("main".into()) })?;
    assert!(!ctx.outlined);
    assert!(matches!(bound, Bound::Checkpoint(Some(ref db)) if db == "main"));
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CustomBonusParsedExpr {
    child: AstExprRef,
    bonus: i64,
}

impl ParsedExpression for CustomBonusParsedExpr {
    fn name(&self) -> &'static str {
        "custom_bonus"
    }

    fn equals(&self, other: &dyn ParsedExpression) -> bool {
        other.downcast_ref::<Self>() == Some(self)
    }

    fn deparse(&self, ast: &Ast, _expr: AstExprRef, out: &mut String) -> std::fmt::Result {
        let child = brew_parser::deparse::expression(ast, self.child);
        write!(out, "CUSTOM_BONUS({child}, {})", self.bonus)
    }

    fn visit_children(&self, _ast: &Ast, _expr: AstExprRef, f: &mut dyn FnMut(AstExprRef)) {
        f(self.child);
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CustomBonusBoundExpr {
    child: ExprRef,
    bonus: i64,
}

impl Expression for CustomBonusBoundExpr {
    fn kind_name(&self) -> &'static str {
        "custom_bonus"
    }

    fn for_each_child(&self, _arena: &dyn ExprAccess, f: &mut dyn FnMut(ExprRef)) {
        f(self.child);
    }

    fn equals(&self, other: &dyn Expression, _arena: &dyn ExprAccess) -> bool {
        other.downcast_ref::<Self>() == Some(self)
    }

    fn hash_expr(&self, _arena: &dyn ExprAccess) -> u64 {
        let mut h = DefaultHasher::new();
        "custom_bonus".hash(&mut h);
        self.child.hash(&mut h);
        self.bonus.hash(&mut h);
        h.finish()
    }

    fn validate(&self, arena: &ExprArena, _expr: ExprRef) -> Result<()> {
        let _ = arena.expression(self.child);
        Ok(())
    }

    fn format_expr(
        &self,
        _arena: &dyn ExprAccess,
        _expr: ExprRef,
        out: &mut dyn std::fmt::Write,
    ) -> std::fmt::Result {
        write!(out, "custom_bonus({}, {})", self.child, self.bonus)
    }
}

#[derive(Debug)]
struct CustomBonusBinder;

impl ExprBinderRule for CustomBonusBinder {
    fn bind(
        &self,
        expr: &dyn ParsedExpression,
        ctx: &mut ExprBindContext<'_, '_>,
    ) -> Result<ExprRef> {
        let parsed = expr.downcast_ref::<CustomBonusParsedExpr>().expect("custom_bonus parsed");
        let bound_child = ctx.bind_child(parsed.child)?;
        let ty = ctx.plan().expr_type(bound_child).clone();
        Ok(ctx.add_expression(CustomBonusBoundExpr { child: bound_child, bonus: parsed.bonus }, ty))
    }
}

#[test]
fn custom_parsed_expression_binds_via_expr_dispatcher_into_custom_bound_expression() -> Result<()> {
    let mut catalog = Catalog::new();
    catalog.create_table(
        QualifiedName::new("memory", "main", "items"),
        vec![Field::new("price", LogicalType::BigInt)],
    )?;
    let session = Session::new();
    let functions = brew_functions::builtin_function_view()?;

    let mut ast = brew_parser_duckdb::parse_ast("SELECT price FROM items")?;
    let ast::Statement::Query(query) = ast.statements[0] else {
        panic!("expected query");
    };
    let ast::QueryBody::Select(select) = ast.query(query).body else {
        panic!("expected select");
    };
    let target_slice = ast.select(select).targets;
    let target_idx = target_slice.start as usize;
    let child_ref = ast.targets[target_idx].expr;
    let custom_ref =
        ast.push_expr(CustomBonusParsedExpr { child: child_ref, bonus: 7 }, Span::new(7, 12));
    ast.targets[target_idx].expr = custom_ref;

    // Default dispatcher rejects unregistered custom parsed expressions cleanly.
    let default_env = BindContext::new(&catalog, &session).with_functions(functions.clone());
    let parameters = Parameters::new();
    let statements = from_ast(ast);
    let stmt = single_statement(&statements)?;
    let err = Binder::bind(&StatementContext::new(&default_env, &parameters), stmt)
        .expect_err("unregistered custom expression should fail");
    assert!(err.to_string().contains("custom_bonus"), "{err}");

    // Custom dispatcher binds the custom parsed expression end-to-end into a custom bound Expression.
    let mut expr_dispatcher = new_expr_dispatcher();
    assert!(expr_dispatcher.is_empty());
    expr_dispatcher.register::<CustomBonusParsedExpr>(Arc::new(CustomBonusBinder));
    assert!(expr_dispatcher.supports::<CustomBonusParsedExpr>());

    let env = BindContext::new(&catalog, &session)
        .with_functions(functions)
        .with_expr_dispatcher(&expr_dispatcher);
    let plan = Binder::bind(&StatementContext::new(&env, &parameters), stmt)?.into_query()?;
    plan.validate()?;

    let root = plan.root();
    let project = plan
        .node(root)
        .downcast_ref::<brew_logical_planner::Project>()
        .expect("root should be Project");
    let out_expr_ref = plan.expr_list(project.exprs)[0];
    let bound_bonus = plan
        .expression(out_expr_ref)
        .downcast_ref::<CustomBonusBoundExpr>()
        .expect("project expression should be CustomBonusBoundExpr");
    assert_eq!(bound_bonus.bonus, 7);
    assert_eq!(plan.expr_type(out_expr_ref), &LogicalType::BigInt);
    assert_eq!(plan.expr_type(bound_bonus.child), &LogicalType::BigInt);
    Ok(())
}
