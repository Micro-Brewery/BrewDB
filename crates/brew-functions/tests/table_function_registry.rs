//! Integration tests for unified built-in function and table-function registration.

use std::collections::BTreeMap;
use std::sync::Arc;

use brew_common::{LogicalType, Result, Value};
use brew_functions::registry::FunctionRegistry;
use brew_functions::table::TableFunctionArgs;
use brew_functions::{
    builtin_function_view, builtin_table_function_view, register_builtin_table_functions,
};
use brew_storage::table_scanner::{ScanHints, ScanRequest, ScanStatus};
use brew_vector::Chunk;

fn collect_all(source: &dyn brew_storage::table_scanner::TableScanner) -> Result<Vec<Vec<Value>>> {
    source.prepare(&ScanHints::default())?;
    let mut cursor = source.init_local()?;
    let mut out = Chunk::empty(&[]);
    let mut rows = Vec::new();
    while cursor.next_chunk(&mut out)? == ScanStatus::HaveMore {
        rows.extend((0..out.len()).map(|r| out.row(r).collect()));
    }
    Ok(rows)
}

#[test]
fn table_aliases_and_typed_expressions_share_one_identity_space() -> Result<()> {
    let functions = FunctionRegistry::builtins(|_| Ok(()))?;
    let snapshot = functions.view();
    let scalar = snapshot.resolve("abs", &[LogicalType::Integer])?.unwrap();
    let table = snapshot.tables().id("read_parquet").unwrap();
    assert_eq!(snapshot.tables().id("parquet_scan"), Some(table));
    assert_ne!(scalar.id(), table);
    for name in snapshot.tables().names() {
        assert_ne!(snapshot.tables().id(&name), Some(scalar.id()));
    }
    Ok(())
}

#[test]
fn builtin_function_view_assembles_all_families() -> Result<()> {
    let view = builtin_function_view()?;
    assert!(view.version() > 0);
    // Repeated calls return the cached view.
    assert_eq!(view, builtin_function_view()?);
    Ok(())
}

#[test]
fn range_and_generate_series_execute_through_table_function_contract() -> Result<()> {
    let mut registry = FunctionRegistry::default();
    register_builtin_table_functions(&mut registry)?;
    let view = registry.view().tables().clone();

    let range_fn = view.get("range").expect("range registered");
    assert!(range_fn.supports_projection_pushdown());

    let args = TableFunctionArgs {
        positional: vec![Value::BigInt(2), Value::BigInt(10), Value::BigInt(2)],
        named: BTreeMap::new(),
    };
    let bound = range_fn.bind(&args)?;
    assert_eq!(bound.schema().len(), 1);
    assert_eq!(bound.schema()[0].name, "range");
    assert_eq!(bound.schema()[0].ty, LogicalType::BigInt);
    assert_eq!(
        bound.statistics().and_then(|s| s.row_count()).and_then(|s| s.value().copied()),
        Some(4)
    );

    let source = range_fn.create_scanner(&bound, &ScanRequest::default())?;
    assert_eq!(
        collect_all(source.as_ref())?,
        vec![
            vec![Value::BigInt(2)],
            vec![Value::BigInt(4)],
            vec![Value::BigInt(6)],
            vec![Value::BigInt(8)],
        ]
    );

    let limited = range_fn
        .create_scanner(&bound, &ScanRequest { limit: Some(2), ..ScanRequest::default() })?;
    assert_eq!(
        collect_all(limited.as_ref())?,
        vec![vec![Value::BigInt(2)], vec![Value::BigInt(4)]]
    );

    // Inclusive descending generate_series
    let series_fn = view.get("generate_series").expect("generate_series registered");
    let desc_args = TableFunctionArgs {
        positional: vec![Value::BigInt(10), Value::BigInt(1), Value::BigInt(-3)],
        named: BTreeMap::new(),
    };
    let bound = series_fn.bind(&desc_args)?;
    assert_eq!(
        bound.statistics().and_then(|s| s.row_count()).and_then(|s| s.value().copied()),
        Some(4)
    );
    let source = series_fn.create_scanner(&bound, &ScanRequest::default())?;
    assert_eq!(
        collect_all(source.as_ref())?,
        vec![
            vec![Value::BigInt(10)],
            vec![Value::BigInt(7)],
            vec![Value::BigInt(4)],
            vec![Value::BigInt(1)],
        ]
    );

    Ok(())
}

#[test]
fn metadata_table_functions_stream_typed_chunks_with_projection_and_limit() -> Result<()> {
    let view = builtin_table_function_view();
    for (name, expected_cols) in
        [("duckdb_keywords", 2usize), ("duckdb_functions", 21usize), ("duckdb_types", 17usize)]
    {
        let tf = view.get(name).unwrap_or_else(|| panic!("{name} registered"));
        let bound = tf.bind(&TableFunctionArgs::default())?;
        assert_eq!(bound.schema().len(), expected_cols, "{name} column count");
        let total = bound
            .statistics()
            .and_then(|s| s.row_count())
            .and_then(|s| s.value().copied())
            .unwrap_or(0);
        assert!(total > 10, "{name} should expose non-trivial metadata rows");

        let req = ScanRequest { columns: vec![0], limit: Some(5), ..ScanRequest::default() };
        let source = tf.create_scanner(&bound, &req)?;
        assert_eq!(source.schema().len(), 1);
        let rows = collect_all(source.as_ref())?;
        assert_eq!(rows.len(), 5, "{name} limit pushdown");
        let count_only = ScanRequest { count_only: true, limit: Some(5), ..Default::default() };
        let counts = tf.create_scanner(&bound, &count_only)?;
        assert!(counts.schema().is_empty());
        assert_eq!(collect_all(counts.as_ref())?, vec![Vec::<Value>::new(); 5], "{name}");
    }
    Ok(())
}

#[test]
fn series_reject_zero_step_and_count_without_materializing_values() -> Result<()> {
    let view = builtin_table_function_view();
    for name in ["range", "generate_series"] {
        let function = view.get(name).unwrap();
        let mut args = TableFunctionArgs {
            positional: vec![Value::Integer(1), Value::BigInt(10), Value::Integer(0)],
            named: BTreeMap::new(),
        };
        assert_eq!(function.bind(&args).unwrap_err().message(), "interval cannot be 0!");
        args.positional[0] = Value::Null;
        let bound = function.bind(&args)?;
        assert!(
            collect_all(function.create_scanner(&bound, &ScanRequest::default())?.as_ref())?
                .is_empty()
        );

        args.positional = vec![Value::BigInt(i64::MIN), Value::BigInt(i64::MAX)];
        let bound = function.bind(&args)?;
        let request = ScanRequest { count_only: true, limit: Some(3), ..Default::default() };
        let scanner = function.create_scanner(&bound, &request)?;
        assert!(scanner.schema().is_empty());
        assert_eq!(collect_all(scanner.as_ref())?, vec![Vec::<Value>::new(); 3]);
    }
    Ok(())
}

#[test]
fn series_preserve_positions_past_signed_distances() -> Result<()> {
    let view = builtin_table_function_view();
    let function = view.get("generate_series").unwrap();
    let args = TableFunctionArgs {
        positional: vec![
            Value::BigInt(i64::MIN),
            Value::BigInt(i64::MAX),
            Value::BigInt(1_i64 << 50),
        ],
        named: BTreeMap::new(),
    };
    let bound = function.bind(&args)?;
    let scanner = function.create_scanner(&bound, &ScanRequest::default())?;
    let rows = collect_all(scanner.as_ref())?;
    assert_eq!(rows.len(), 16384);
    assert_eq!(rows[8192], [Value::BigInt(0)]);
    assert_eq!(rows[12288], [Value::BigInt(1_i64 << 62)]);
    Ok(())
}

#[test]
fn registered_calendar_series_respects_the_binding_session() -> Result<()> {
    use brew_functions::table::TableFunctionBindContext;
    let view = builtin_table_function_view();
    let mut session = brew_common::Session::new();
    session.set_time_zone("America/New_York");
    let function = view.get("generate_series").unwrap();
    // 2024-03-09 12:00 EST to 2024-03-11 12:00 EDT, spanning the spring clock change.
    let hour = 3_600_000_000_i64;
    let start = 1_710_003_600_000_000_i64;
    let args = TableFunctionArgs {
        positional: vec![
            Value::TimestampTz(start),
            Value::TimestampTz(start + 47 * hour),
            Value::Interval { months: 0, days: 1, micros: 0 },
        ],
        named: BTreeMap::new(),
    };
    let local = function.bind_with_context(&args, TableFunctionBindContext::new(&session))?;
    assert_eq!(local.schema()[0].ty, LogicalType::TimestampTz);
    let request = ScanRequest::default();
    let local_rows = collect_all(function.create_scanner(&local, &request)?.as_ref())?;
    assert_eq!(local_rows, [0, 23, 47].map(|h| vec![Value::TimestampTz(start + h * hour)]));
    let utc = function.bind(&args)?;
    let utc_rows = collect_all(function.create_scanner(&utc, &request)?.as_ref())?;
    assert_eq!(utc_rows, [0, 24].map(|h| vec![Value::TimestampTz(start + h * hour)]));
    Ok(())
}

#[test]
fn table_overloads_use_implicit_cast_cost_and_reject_ties() -> Result<()> {
    use brew_functions::table::{TableFunction, TableFunctionSignature, TableFunctionTypes};

    #[derive(Debug)]
    struct Choices(Vec<TableFunctionSignature>);
    impl TableFunction for Choices {
        fn name(&self) -> &str {
            "choices"
        }
        fn signatures(&self) -> &[TableFunctionSignature] {
            &self.0
        }
    }
    let args = |ty| TableFunctionTypes {
        positional: vec![ty],
        named: [("step".to_owned(), LogicalType::Integer)].into(),
    };
    let implementation = Choices(
        [LogicalType::SmallInt, LogicalType::TinyInt]
            .into_iter()
            .map(|ty| TableFunctionSignature {
                arguments: args(ty.clone()),
                fields: vec![brew_common::Field::new("value", ty)],
            })
            .collect(),
    );
    let mut registry = FunctionRegistry::default();
    registry.register_table_definition(Arc::new(implementation))?;
    let view = registry.view();
    let function = view.tables().get("CHOICES").unwrap();
    let exact = function.signature(&args(LogicalType::TinyInt))?.unwrap();
    assert_eq!(exact.fields[0].ty, LogicalType::TinyInt);
    let mut promoted = args(LogicalType::SmallInt);
    promoted.named.insert("step".into(), LogicalType::TinyInt);
    assert_eq!(
        function.signature(&promoted)?.unwrap().arguments.named["step"],
        LogicalType::Integer
    );
    assert!(
        function.signature(&args(LogicalType::Null)).unwrap_err().to_string().contains("ambiguous")
    );
    assert!(function.signature(&TableFunctionTypes::default()).is_err());
    Ok(())
}
