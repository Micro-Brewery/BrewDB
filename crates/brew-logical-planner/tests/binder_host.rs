//! Integration tests for [`BinderHost`], [`DefaultBinderHost`], and [`StatementBinder`].

use std::sync::Arc;

use brew_catalog::{Catalog, QualifiedName};
use brew_common::{Field, LogicalType, Result, Session, Span, Value};
use brew_expr::datasource::{
    DataSource, LocalScanCursor, MorselPlan, ScanCapabilities, ScanHints, ScanRequest,
    SourceStatus,
};
use brew_expr::table_function::{
    TableFunction, TableFunctionArgs, TableFunctionBindData, TableFunctionRegistry,
};
use brew_logical_planner::bind::{
    BindDispatchContext, BindRequest, BinderHost, Bound, DefaultBinderHost, Parameters,
    StatementBinder, new_statement_dispatcher,
};
use brew_parser::statement::{
    ScopedStatementDispatcher, ScopedStatementHandler, SqlStatement, StatementKind,
    StatementProperties,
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
    fn handle(&self, stmt: &dyn SqlStatement, req: &mut BindRequest<'_>) -> Result<Bound> {
        let ping = stmt.downcast_ref::<CustomPingStmt>().expect("ping statement");
        assert!(req.table_functions().contains("host_custom_table"));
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
    fn next_chunk(&mut self, _out: &mut Chunk) -> Result<SourceStatus> {
        Ok(SourceStatus::Finished)
    }
}
impl DataSource for DummySource {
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
    fn create_scan(
        &self,
        bind_data: &Arc<dyn TableFunctionBindData>,
        _request: &ScanRequest,
    ) -> Result<Arc<dyn DataSource>> {
        Ok(Arc::new(DummySource(bind_data.schema().to_vec())))
    }
}

#[test]
fn statement_binder_binds_sql_via_default_binder_host() -> Result<()> {
    let mut catalog = Catalog::new();
    catalog.create_table(
        QualifiedName::new("memory", "main", "items"),
        vec![Field::new("id", LogicalType::Integer), Field::new("price", LogicalType::BigInt)],
    )?;
    let session = Session::new();
    let functions = brew_functions::builtin_function_view()?;
    let host = DefaultBinderHost::new(&catalog, &session).with_functions(functions);
    let binder = StatementBinder::new(&host);

    let bound = binder.bind_sql("SELECT id, price + 1 FROM items WHERE id > 0", &Parameters::new())?;
    let Bound::Query(plan) = bound else {
        panic!("expected Bound::Query");
    };
    plan.validate()?;
    assert!(plan.to_string().contains("Get memory.main.items"), "{plan}");
    Ok(())
}

#[test]
fn custom_binder_host_supplies_custom_dispatcher_and_table_functions() -> Result<()> {
    let catalog = Catalog::new();
    let session = Session::new();
    let functions = brew_functions::builtin_function_view()?;
    let tables = TableFunctionRegistry::new();
    brew_functions::register_builtin_table_functions(&tables);
    tables.register(Arc::new(HostCustomTable));

    let mut dispatcher: ScopedStatementDispatcher<BindDispatchContext, Bound> =
        new_statement_dispatcher();
    dispatcher.register::<CustomPingStmt>(Arc::new(CustomPingHandler));

    let host = DefaultBinderHost::new(&catalog, &session)
        .with_functions(functions)
        .with_table_functions(tables.snapshot())
        .with_dispatcher(&dispatcher);

    let dyn_host: &dyn BinderHost = &host;
    assert!(dyn_host.table_functions().contains("host_custom_table"));
    assert!(dyn_host.table_functions().contains("range"));
    assert_eq!(dyn_host.dialect().name(), "duckdb");

    let binder = StatementBinder::new(dyn_host);
    let bound = binder.bind_statement(
        &CustomPingStmt { target: Some("main".into()) },
        &Parameters::positional(vec![Value::BigInt(1)]),
    )?;
    assert!(matches!(bound, Bound::Checkpoint(Some(ref db)) if db == "main"));
    Ok(())
}
