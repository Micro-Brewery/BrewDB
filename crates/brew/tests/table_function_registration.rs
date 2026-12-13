//! End-to-end tests for [`Database::table_functions`] and [`Database::register_table_function`].

use std::sync::Arc;

use brew::functions::{
    DataSource, LocalScanCursor, MorselPlan, ScanCapabilities, ScanHints, ScanRequest,
    SourceStatus, TableFunction, TableFunctionArgs, TableFunctionBindData,
};
use brew::{Chunk, Database, Field, LogicalType, Result};

#[derive(Debug)]
struct CustomBindData {
    schema: Vec<Field>,
}

impl TableFunctionBindData for CustomBindData {
    fn schema(&self) -> &[Field] {
        &self.schema
    }
}

#[derive(Debug)]
struct EmptySource {
    schema: Vec<Field>,
}

#[derive(Debug)]
struct EmptyCursor;

impl LocalScanCursor for EmptyCursor {
    fn next_chunk(&mut self, _out: &mut Chunk) -> Result<SourceStatus> {
        Ok(SourceStatus::Finished)
    }
}

impl DataSource for EmptySource {
    fn name(&self) -> &'static str {
        "custom_empty"
    }
    fn schema(&self) -> &[Field] {
        &self.schema
    }
    fn capabilities(&self) -> ScanCapabilities {
        ScanCapabilities::default()
    }
    fn prepare(&self, _hints: &ScanHints) -> Result<MorselPlan> {
        Ok(MorselPlan { morsel_count: Some(0), estimated_rows: Some(0), max_threads: 1 })
    }
    fn init_local(&self) -> Result<Box<dyn LocalScanCursor>> {
        Ok(Box::new(EmptyCursor))
    }
}

#[derive(Debug)]
struct CustomEchoTableFunction;

impl TableFunction for CustomEchoTableFunction {
    fn name(&self) -> &str {
        "custom_echo_table"
    }
    fn aliases(&self) -> &[&str] {
        &["custom_echo_alias"]
    }
    fn bind(&self, _args: &TableFunctionArgs) -> Result<Arc<dyn TableFunctionBindData>> {
        Ok(Arc::new(CustomBindData { schema: vec![Field::new("v", LogicalType::BigInt)] }))
    }
    fn create_scan(
        &self,
        bind_data: &Arc<dyn TableFunctionBindData>,
        _request: &ScanRequest,
    ) -> Result<Arc<dyn DataSource>> {
        Ok(Arc::new(EmptySource { schema: bind_data.schema().to_vec() }))
    }
}

#[test]
fn database_assembles_builtin_and_format_table_functions_and_accepts_custom_registration() {
    let db = Database::new();
    let initial = db.table_functions();
    for expected in [
        "range",
        "generate_series",
        "duckdb_keywords",
        "duckdb_functions",
        "duckdb_types",
        "read_parquet",
        "parquet_scan",
        "read_csv",
        "read_csv_auto",
    ] {
        assert!(initial.contains(expected), "missing builtin table function `{expected}`");
    }

    assert!(!initial.contains("custom_echo_table"));
    db.register_table_function(Arc::new(CustomEchoTableFunction)).expect("register table function");

    // Existing snapshots remain immutable.
    assert!(!initial.contains("custom_echo_table"));

    let updated = db.table_functions();
    assert!(updated.version() > initial.version());
    assert!(updated.contains("custom_echo_table"));
    assert!(updated.contains("CUSTOM_ECHO_ALIAS"));
}
