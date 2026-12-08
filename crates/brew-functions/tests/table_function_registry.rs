//! Integration tests for unified built-in function and table-function registration.

use std::collections::BTreeMap;

use brew_common::{LogicalType, Result, Value};
use brew_storage::datasource::{ScanHints, ScanRequest, SourceStatus};
use brew_storage::table_function::{TableFunctionArgs, TableFunctionRegistry};
use brew_functions::{
    builtin_function_view, builtin_table_function_view, register_builtin_table_functions,
};
use brew_vector::Chunk;

fn collect_all(source: &dyn brew_storage::datasource::DataSource) -> Result<Vec<Vec<Value>>> {
    source.prepare(&ScanHints::default())?;
    let mut cursor = source.init_local()?;
    let mut out = Chunk::empty(&[]);
    let mut rows = Vec::new();
    while cursor.next_chunk(&mut out)? == SourceStatus::HaveMore {
        for r in 0..out.len() {
            let mut row = Vec::with_capacity(out.columns().len());
            for c in 0..out.columns().len() {
                row.push(out.value_at(r, c));
            }
            rows.push(row);
        }
    }
    Ok(rows)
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
    let registry = TableFunctionRegistry::new();
    register_builtin_table_functions(&registry);
    let view = registry.snapshot();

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

    let source = range_fn.create_scan(&bound, &ScanRequest::default())?;
    assert_eq!(
        collect_all(source.as_ref())?,
        vec![
            vec![Value::BigInt(2)],
            vec![Value::BigInt(4)],
            vec![Value::BigInt(6)],
            vec![Value::BigInt(8)],
        ]
    );

    let limited = range_fn.create_scan(&bound, &ScanRequest { limit: Some(2), ..ScanRequest::default() })?;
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
    let source = series_fn.create_scan(&bound, &ScanRequest::default())?;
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
    for (name, expected_cols) in [
        ("duckdb_keywords", 2usize),
        ("duckdb_functions", 21usize),
        ("duckdb_types", 17usize),
    ] {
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
        let source = tf.create_scan(&bound, &req)?;
        assert_eq!(source.schema().len(), 1);
        let rows = collect_all(source.as_ref())?;
        assert_eq!(rows.len(), 5, "{name} limit pushdown");
    }
    Ok(())
}
