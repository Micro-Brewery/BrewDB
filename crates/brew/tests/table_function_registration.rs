//! End-to-end tests for [`Database::table_functions`] and [`Database::register_table_function`].

use std::sync::Arc;

use brew::functions::{
    LocalScanCursor, MorselPlan, ScanCapabilities, ScanHints, ScanRequest, ScanStatus,
    TableFunction, TableFunctionArgs, TableFunctionBindData, TableScanner,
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
struct EmptyScanner {
    schema: Vec<Field>,
}

#[derive(Debug)]
struct EmptyCursor;

impl LocalScanCursor for EmptyCursor {
    fn next_chunk(&mut self, _out: &mut Chunk) -> Result<ScanStatus> {
        Ok(ScanStatus::Finished)
    }
}

impl TableScanner for EmptyScanner {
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
struct CustomEchoTableFunction(&'static str, &'static [&'static str]);

const ECHO: CustomEchoTableFunction =
    CustomEchoTableFunction("custom_echo_table", &["custom_echo_alias"]);

impl TableFunction for CustomEchoTableFunction {
    fn name(&self) -> &str {
        self.0
    }
    fn aliases(&self) -> &[&str] {
        self.1
    }
    fn bind(&self, _args: &TableFunctionArgs) -> Result<Arc<dyn TableFunctionBindData>> {
        Ok(Arc::new(CustomBindData { schema: vec![Field::new("v", LogicalType::BigInt)] }))
    }
    fn create_scanner(
        &self,
        bind_data: &Arc<dyn TableFunctionBindData>,
        _request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        Ok(Arc::new(EmptyScanner { schema: bind_data.schema().to_vec() }))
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
        "read_json",
        "read_json_auto",
        "read_ndjson",
        "read_ndjson_auto",
        "read_json_objects",
        "read_json_objects_auto",
        "read_ndjson_objects",
        "read_single_json_file",
    ] {
        assert!(initial.contains(expected), "missing builtin table function `{expected}`");
    }

    assert!(!initial.contains("custom_echo_table"));
    let before = db.functions().version();
    let id = db.register_table_function(Arc::new(ECHO)).unwrap();
    assert!(db.functions().version() > before);
    let version = db.functions().version();
    assert!(db.register_table_function(Arc::new(ECHO)).is_err());
    assert_eq!(db.functions().version(), version);
    assert_eq!(db.table_functions().id("custom_echo_table"), Some(id));
    assert_eq!(db.table_functions().id("CUSTOM_ECHO_ALIAS"), Some(id));

    // Existing snapshots remain immutable.
    assert!(!initial.contains("custom_echo_table"));

    let updated = db.table_functions();
    assert!(updated.version() > initial.version());
    assert!(updated.contains("custom_echo_table"));
    assert!(updated.contains("CUSTOM_ECHO_ALIAS"));
}

#[test]
fn alias_conflicts_are_atomic_and_catalog_uses_the_binding_snapshot() -> Result<()> {
    let db = Database::new();
    let sql = "SELECT function_name, alias_of FROM duckdb_functions()
               WHERE function_name LIKE 'custom_echo_%' AND function_type = 'table'
               ORDER BY function_name";
    let prepared = db.prepare(sql)?;
    assert_eq!(prepared.execute(&[])?.rows().count(), 0);
    db.register_table_function(Arc::new(ECHO))?;
    let rows = prepared.execute(&[])?;
    assert_eq!(rows.rows().count(), 2);
    assert_eq!(rows.value_at(0, 0), brew::Value::Varchar("custom_echo_alias".into()));
    assert_eq!(rows.value_at(0, 1), brew::Value::Varchar("custom_echo_table".into()));
    assert_eq!(rows.value_at(1, 1), brew::Value::Null);

    let before = db.functions().version();
    for aliases in [
        &["fresh_alias", "CUSTOM_ECHO_ALIAS"][..],
        &["fresh_alias", "read_json_auto"],
        &["fresh_alias", "QUERY_TABLE"],
        &["fresh_alias", "FRESH_ALIAS"],
    ] {
        assert!(
            db.register_table_function(Arc::new(CustomEchoTableFunction("fresh_name", aliases,)))
                .is_err()
        );
        assert!(!db.table_functions().contains("fresh_name"));
        assert!(!db.table_functions().contains("fresh_alias"));
        assert_eq!(db.functions().version(), before);
    }
    Ok(())
}

#[test]
fn concurrent_registration_has_one_winner_and_one_version_change() {
    let db = Database::new();
    let before = db.table_functions().version();
    let winners = std::thread::scope(|scope| {
        let handles: Vec<_> =
            (0..4).map(|_| scope.spawn(|| db.register_table_function(Arc::new(ECHO)))).collect();
        handles.into_iter().map(|h| h.join().unwrap()).filter(Result::is_ok).count()
    });
    assert_eq!(winners, 1);
    assert_eq!(db.table_functions().version(), before + 1);
}

#[cfg(test)]
mod file_readers {
    use super::*;
    use brew::Value;
    use brew_storage::engine::{TxnContext, TxnId};

    fn compare(
        db: &Database,
        reader: &str,
        path: &str,
        sql_options: &str,
        options: &[(&str, Value)],
    ) -> Result<Vec<Vec<Value>>> {
        db.execute("SET threads=1")?;
        let sql = format!("SELECT * FROM {reader}('{path}', {sql_options})");
        let result = db.query(&sql)?;
        let function = db.table_functions().get(reader).expect("registered reader");
        let bound = function.bind(&TableFunctionArgs {
            positional: vec![Value::Varchar(path.to_owned())],
            named: options.iter().map(|(key, value)| (key.to_string(), value.clone())).collect(),
        })?;
        let names = bound.schema().iter().map(|f| f.name.clone()).collect::<Vec<_>>();
        let types = bound.schema().iter().map(|f| f.ty.clone()).collect::<Vec<_>>();
        assert_eq!(names, result.names(), "{sql}");
        assert_eq!(types, result.types(), "{sql}");
        let request = ScanRequest { preserve_order: true, ..Default::default() };
        let rows = collect(function.create_scanner(&bound, &request)?)?;
        assert_eq!(rows, result.rows().collect::<Vec<_>>(), "{sql}");

        // A fresh scanner on the bound storage can reorder physical and virtual columns.
        let storage = bound.storage().expect("file relation");
        let txn = TxnContext::read_only(TxnId(1), 1);
        let reverse = ScanRequest { columns: (0..types.len()).rev().collect(), ..request };
        let reordered = collect(storage.create_scanner(&txn, &reverse)?)?;
        assert_eq!(reordered.len(), rows.len());
        for (row, expected) in reordered.iter().zip(&rows) {
            assert!(row.iter().eq(expected.iter().rev()), "{sql}: {row:?} vs {expected:?}");
        }
        Ok(rows)
    }

    fn collect(scanner: Arc<dyn TableScanner>) -> Result<Vec<Vec<Value>>> {
        scanner.prepare(&ScanHints::default())?;
        let types = scanner.schema().iter().map(|f| f.ty.clone()).collect::<Vec<_>>();
        let mut cursor = scanner.init_local()?;
        let mut out = Chunk::empty(&types);
        let mut rows = Vec::new();
        loop {
            match cursor.next_chunk(&mut out)? {
                ScanStatus::Finished => return Ok(rows),
                ScanStatus::Blocked => panic!("synchronous file scan blocked"),
                ScanStatus::HaveMore => {
                    for row in 0..out.len() {
                        rows.push((0..types.len()).map(|c| out.value_at(row, c)).collect());
                    }
                }
            }
        }
    }

    #[test]
    fn file_metadata_matches_sql_and_skips_unrequested_payloads() -> Result<()> {
        let db = Database::new();
        let root = env!("CARGO_MANIFEST_DIR");
        let parquet = format!("{root}/../brew-formats/testdata/parquet/parts/odd/*.parquet");
        let source = format!("{root}/Cargo.toml");
        for name in [
            "read_text",
            "read_blob",
            "glob",
            "parquet_metadata",
            "parquet_schema",
            "parquet_kv_metadata",
            "parquet_file_metadata",
            "parquet_full_metadata",
        ] {
            let path = if name.starts_with("parquet") { &parquet } else { &source };
            let function = db.table_functions().get(name).expect("registered metadata function");
            let bound = function.bind(&TableFunctionArgs {
                positional: vec![Value::Varchar(path.clone())],
                ..Default::default()
            })?;
            let result = db.query(&format!("SELECT * FROM {name}('{path}')"))?;
            let rows = collect(function.create_scanner(&bound, &ScanRequest::default())?)?;
            assert_eq!(rows, result.rows().collect::<Vec<_>>(), "{name}");
        }
        let function = db.table_functions().get("read_text").unwrap();
        let bound = function.bind(&TableFunctionArgs {
            positional: vec![Value::Varchar(parquet)],
            ..Default::default()
        })?;
        let counts = collect(
            function
                .create_scanner(&bound, &ScanRequest { count_only: true, ..Default::default() })?,
        )?;
        assert!(!counts.is_empty());
        assert!(counts.iter().all(Vec::is_empty));
        assert!(function.create_scanner(&bound, &ScanRequest::default()).is_err());
        Ok(())
    }

    #[test]
    fn parquet_alias_combines_files_and_preserves_virtual_columns() -> Result<()> {
        let path = format!(
            "{}/../brew-formats/testdata/parquet/parts/odd/*.parquet",
            env!("CARGO_MANIFEST_DIR")
        );
        let db = Database::new();
        let rows = compare(
            &db,
            "parquet_scan",
            &path,
            "union_by_name=true, file_row_number=true, filename='source'",
            &[
                ("UNION_BY_NAME", Value::Boolean(true)),
                ("file_row_number", Value::Boolean(true)),
                ("filename", Value::Varchar("source".into())),
            ],
        )?;
        assert!(!rows.is_empty());
        assert!(rows.iter().any(|row| row.contains(&Value::Null)));
        assert_eq!(rows[0][rows[0].len() - 2], Value::BigInt(0));
        Ok(())
    }

    #[test]
    fn csv_and_json_bind_types_and_partitions_like_sql() -> Result<()> {
        let db = Database::new();
        let root = std::env::temp_dir().join(format!("brew-bind-readers-{}", std::process::id()));
        let dir = root.join("part=5");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("a.csv"), "id;tag\n1;x\n").unwrap();
        std::fs::write(dir.join("b.csv"), "id;price\n2;7\n").unwrap();
        std::fs::write(root.join("rows.json"), "{\"id\":7}\n").unwrap();
        let rows = compare(
            &db,
            "read_csv_auto",
            &format!("{}/*/*.csv", root.display()),
            "header=1, delim=';', hive_partitioning=true, union_by_name=true",
            &[
                ("header", Value::Integer(1)),
                ("delim", Value::Varchar(";".into())),
                ("hive_partitioning", Value::Boolean(true)),
                ("union_by_name", Value::Boolean(true)),
            ],
        )?;
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].len(), 4);
        assert_eq!(rows[0][2], Value::Null);
        assert_eq!(rows[1][1], Value::Null);
        let rows = compare(
            &db,
            "read_ndjson_auto",
            &format!("{}/rows.json", root.display()),
            "columns={'id':'INTEGER'}",
            &[("columns", Value::Struct(vec![("id".into(), Value::Varchar("INTEGER".into()))]))],
        )?;
        assert_eq!(rows, vec![vec![Value::Integer(7)]]);
        let empty = compare(
            &db,
            "read_json",
            &format!("{}/missing.json", root.display()),
            "allow_empty=true",
            &[("allow_empty", Value::Boolean(true))],
        )?;
        assert!(empty.is_empty());
        std::fs::remove_dir_all(root).unwrap();
        Ok(())
    }

    #[test]
    fn invalid_calls_fail_before_discovery_with_the_same_diagnostics() {
        let db = Database::new();
        for (name, args, positional, named) in [
            (
                "read_parquet",
                "'missing', wrong=true",
                vec![Value::Varchar("missing".into())],
                vec![("wrong", Value::Boolean(true))],
            ),
            (
                "read_parquet",
                "'missing', binary_as_string=NULL",
                vec![Value::Varchar("missing".into())],
                vec![("binary_as_string", Value::Null)],
            ),
            (
                "read_csv",
                "'missing', auto_detect=false",
                vec![Value::Varchar("missing".into())],
                vec![("auto_detect", Value::Boolean(false))],
            ),
            (
                "read_json",
                "'a', 'b'",
                vec![Value::Varchar("a".into()), Value::Varchar("b".into())],
                vec![],
            ),
            (
                "read_single_json_file",
                "['a']",
                vec![Value::List {
                    element: LogicalType::Varchar,
                    values: vec![Value::Varchar("a".into())],
                }],
                vec![],
            ),
        ] {
            let sql = format!("SELECT * FROM {name}({args})");
            let expected = db.query(&sql).unwrap_err();
            let actual = db
                .table_functions()
                .get(name)
                .unwrap()
                .bind(&TableFunctionArgs {
                    positional,
                    named: named.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
                })
                .unwrap_err();
            assert_eq!(actual.to_string(), expected.to_string(), "{sql}");
        }
    }
}

#[test]
fn snapshot_includes_sql_only_declarations_and_shares_alias_identity() {
    let view = Database::new().table_functions();
    for name in [
        "duckdb_settings",
        "pragma_table_info",
        "query",
        "query_table",
        "test_all_types",
        "test_vector_types",
        "UNNEST",
        "json_each",
        "glob",
        "read_blob",
        "read_text",
        "parquet_schema",
    ] {
        assert!(view.contains(name), "{name}");
        assert!(view.id(name).is_some());
    }
    assert_eq!(view.id("parquet_scan"), view.id("read_parquet"));
    assert!(view.extensions().next().is_none());
    assert_eq!(view.declarations().count(), view.len());
}

#[test]
fn textual_file_scan_uses_the_database_snapshot_without_opening_the_file() -> Result<()> {
    let db = Database::new();
    let functions = db.table_functions();
    let plan = brew_logical_planner::Plan::parse_with_table_functions(
        "TableFunction read_parquet args=['absent.parquet'::VARCHAR] #0 [a::INTEGER, b::BIGINT]",
        &functions,
        Default::default(),
    )?;
    let scan = plan.bound_table_function(0).unwrap();
    assert_eq!(scan.id, functions.id("read_parquet"));
    assert_eq!(scan.request.columns, [0, 1]);
    assert_eq!(scan.storage.input_paths().unwrap(), ["absent.parquet"]);
    assert!(scan.storage.file_access().is_some());
    let plan = brew_logical_planner::Plan::parse_with_table_functions(
        "TableFunction read_text args=['absent.txt'::VARCHAR] #0 [size::BIGINT, filename::VARCHAR]",
        &functions,
        Default::default(),
    )?;
    assert_eq!(plan.bound_table_function(0).unwrap().request.columns, [2, 0]);
    Ok(())
}

#[test]
fn registered_query_macros_expand_in_the_callers_scope() -> Result<()> {
    let db = Database::new();
    db.execute("CREATE TABLE local_source AS SELECT 42 AS x")?;
    for sql in [
        "SELECT x FROM query('SELECT x FROM local_source')",
        "SELECT x FROM query_table('local_source')",
    ] {
        assert_eq!(db.query(sql)?.value_at(0, 0), brew::Value::Integer(42));
    }
    Ok(())
}

#[test]
fn plan_restore_requires_the_reader_in_the_supplied_snapshot() {
    let missing = brew_logical_planner::Plan::parse_with_table_functions(
        "TableFunction read_parquet args=['absent.parquet'::VARCHAR] #0 [a::INTEGER]",
        &brew_functions::builtin_table_function_view(),
        Default::default(),
    )
    .unwrap_err();
    assert!(missing.to_string().contains("missing reader read_parquet"));
}
