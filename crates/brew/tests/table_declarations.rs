//! SQL signatures and catalogs as assembled by the embedding layer.
use brew_common::{Field, LogicalType, Result, Value};
use brew_functions::registry::FunctionRegistry;
use brew_functions::table::*;
use brew_storage::table_scanner::{ScanHints, ScanRequest, ScanStatus};
use brew_system_tables::fields::*;
use brew_vector::Chunk;
use std::sync::OnceLock;

fn tables() -> TableFunctionView {
    static TABLES: OnceLock<TableFunctionView> = OnceLock::new();
    TABLES
        .get_or_init(|| {
            let registry =
                brew_engine::builtin_functions(brew_storage_file::register_builtins).unwrap();
            registry.view().tables().clone()
        })
        .clone()
}
fn lookup(name: &str) -> Option<&'static str> {
    Some(tables().resolve(name)?.descriptor().declaration()?.name)
}
fn declaration(name: &str) -> TableDeclaration {
    tables().resolve(name).unwrap().descriptor().declaration().unwrap()
}
fn spec(name: &str) -> SeriesSpec {
    let TableExecution::Series(spec) = declaration(name).execution else {
        panic!("expected series")
    };
    spec
}
fn resolve_table(name: &str, args: &[LogicalType]) -> Result<ResolvedTable> {
    declaration(name).resolve(tables().get(name).unwrap().as_ref(), name, args, false)
}
fn resolve_pragma(name: &str, args: &[LogicalType]) -> Result<ResolvedTable> {
    declaration(name).resolve(tables().get(name).unwrap().as_ref(), name, args, true)
}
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
    let functions = FunctionRegistry::builtins(brew_storage_file::register_builtins)?;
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
fn metadata_table_functions_stream_typed_chunks_with_projection_and_limit() -> Result<()> {
    let view = tables();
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
fn file_aliases_and_options_come_from_the_selected_reader() {
    let entries = brew_functions::catalog::functions::function_entries_with(&tables());
    let first_arguments = |name: &str| {
        entries
            .iter()
            .filter(|entry| entry.name == name)
            .map(|entry| entry.parameter_types[0].as_str())
            .collect::<Vec<_>>()
    };
    assert_eq!(first_arguments("read_single_json_file"), ["VARCHAR"]);
    for name in
        ["read_json", "read_json_auto", "read_ndjson", "read_json_objects", "read_ndjson_objects"]
    {
        assert_eq!(first_arguments(name), ["ANY[]", "VARCHAR", "VARIANT"], "{name}");
    }
    assert_eq!(first_arguments("glob"), ["VARCHAR", "ANY[]", "VARIANT"]);
    // The two file reader aliases report as their own functions and not as aliases, which is
    // what the pin does with them.
    let scan: Vec<&brew_functions::FunctionEntry> =
        entries.iter().filter(|entry| entry.name == "parquet_scan").collect();
    assert_eq!(scan.len(), 1);
    assert_eq!(scan[0].alias_of, None);
    assert_eq!(scan[0].function_type, "table");
    // A file reader's named options go on the end of its positional argument, which is the
    // shape the pin has and the reason `parameters` is longer than the call is.
    let csv = entries
        .iter()
        .find(|entry| entry.name == "read_csv")
        .expect("the csv reader is a table function");
    assert_eq!(csv.parameters[0], "col0");
    assert_eq!(csv.parameter_types[0], "VARCHAR");
    // They are the reader's own list in its own order, so a parameter added there shows up here
    // without this test being told.
    let named: Vec<&str> =
        declaration("read_csv").parameters.iter().map(|(name, _)| *name).collect();
    assert!(named.contains(&"header"), "{named:?}");
    assert_eq!(csv.parameters[1..], named);
}

/// The fixed columns of a resolved call, which every function that does not read a file has.
fn fixed(resolved: &ResolvedTable) -> &[Field] {
    match &resolved.columns {
        Columns::Fixed(fields) => fields,
        Columns::Storage => {
            panic!("{} resolves to a file", resolved.function)
        }
    }
}

/// A call of `count` integer arguments, which is what every series call looks like.
fn integers(count: usize) -> Vec<LogicalType> {
    vec![LogicalType::BigInt; count]
}

#[test]
fn a_name_that_is_not_a_table_function_says_so_rather_than_binding() {
    let error = resolve_table("read_csv", &integers(1)).unwrap_err();
    assert!(error.to_string().contains("read_csv"), "{error}");
}

#[test]
fn both_names_resolve_and_each_one_names_its_own_column() {
    let range = resolve_table("range", &integers(1)).unwrap();
    assert_eq!(fixed(&range)[0].name, "range");
    let series = resolve_table("GENERATE_SERIES", &integers(3)).unwrap();
    assert_eq!(fixed(&series)[0].name, "generate_series");
    assert_eq!(series.arguments.len(), 3);
}

#[test]
fn no_arguments_and_four_arguments_are_both_the_arity_error() {
    assert!(resolve_table("range", &integers(0)).is_err());
    assert!(resolve_table("range", &integers(4)).is_err());
}

#[test]
fn a_series_call_ignores_the_types_it_was_given_and_casts_them_all_to_bigint() {
    let resolved = resolve_table("range", &[LogicalType::Varchar, LogicalType::Double]).unwrap();
    assert_eq!(resolved.arguments, integers(2));
}

#[test]
fn read_parquet_takes_one_string_and_says_its_columns_are_in_the_file() {
    let resolved = resolve_table("read_parquet", &[LogicalType::Varchar]).unwrap();
    assert_eq!(resolved.function, "read_parquet");
    assert_eq!(resolved.arguments, vec![LogicalType::Varchar]);
    assert_eq!(resolved.columns, Columns::Storage);
}

#[test]
fn parquet_scan_is_the_same_function_under_duckdbs_other_name_for_it() {
    assert_eq!(lookup("parquet_scan"), Some("read_parquet"));
    // And it records itself under the one name, so a plan does not have two spellings in it.
    let resolved = resolve_table("parquet_scan", &[LogicalType::Varchar]).unwrap();
    assert_eq!(resolved.function, "read_parquet");
}

#[test]
fn a_path_that_is_not_a_string_is_the_message_duckdb_gives_for_it() {
    // Measured against v1.4.1 on server3: `read_parquet(3)` does not cast, it fails to match.
    let error = resolve_table("read_parquet", &[LogicalType::Integer]).unwrap_err();
    assert!(
        error.message().starts_with(
            "No function matches the given name and argument types 'read_parquet(INTEGER)'."
        ),
        "{error}"
    );
    assert!(error.message().contains("read_parquet(VARCHAR)"), "{error}");
}

#[test]
fn read_parquet_of_no_arguments_or_two_is_the_same_no_overload_message() {
    let two = resolve_table("read_parquet", &[LogicalType::Varchar, LogicalType::Varchar]);
    assert!(two.unwrap_err().message().contains("read_parquet(VARCHAR, VARCHAR)"));
    let none = resolve_table("read_parquet", &[]);
    assert!(none.unwrap_err().message().contains("read_parquet()"));
}

#[test]
fn range_stops_before_the_end_and_generate_series_stops_on_it() {
    assert_eq!(series(spec("range"), 0, 3, 1).unwrap(), vec![0, 1, 2]);
    assert_eq!(series(spec("generate_series"), 0, 3, 1).unwrap(), vec![0, 1, 2, 3]);
}

#[test]
fn a_step_that_does_not_divide_the_span_stops_before_the_end_of_it() {
    // DuckDB gives 2, 4, 6 for both of these. The seven is not reached by either, which is
    // where the two functions stop being different.
    assert_eq!(series(spec("range"), 2, 7, 2).unwrap(), vec![2, 4, 6]);
    assert_eq!(series(spec("generate_series"), 2, 7, 2).unwrap(), vec![2, 4, 6]);
}

#[test]
fn the_four_categories_come_out_of_the_grammars_five_rules() {
    use brew_common::generated::keywords::{
        COLUMN_NAME, FUNC_NAME, RESERVED, TYPE_NAME, UNRESERVED,
    };
    assert_eq!(keyword_categories(RESERVED), ["reserved"]);
    assert_eq!(keyword_categories(UNRESERVED), ["unreserved"]);
    assert_eq!(keyword_categories(COLUMN_NAME), ["column_name"]);
    // The two rules that are one category. A word usable as a type name is usable as a function
    // name, which is why the grammar has two rules where PostgreSQL has one category, and either
    // rule on its own is still that one category rather than half of it.
    assert_eq!(keyword_categories(FUNC_NAME | TYPE_NAME), ["type_function"]);
    assert_eq!(keyword_categories(TYPE_NAME), ["type_function"]);
    assert_eq!(keyword_categories(FUNC_NAME), ["type_function"]);
    // Both, which is the case that makes one word two rows.
    assert_eq!(keyword_categories(COLUMN_NAME | FUNC_NAME), ["column_name", "type_function"]);
    // A word the grammar spells directly in a rule is in no class, and the pinned binary leaves
    // all fifteen of those out of the table rather than giving them a category of their own.
    assert!(keyword_categories(0).is_empty());
}

#[test]
fn a_metadata_table_given_an_argument_says_it_takes_none() {
    for name in [
        "brew_strategies",
        "duckdb_keywords",
        "duckdb_types",
        "duckdb_functions",
        "duckdb_settings",
        "duckdb_databases",
        "duckdb_schemas",
        "duckdb_tables",
        "duckdb_columns",
    ] {
        let function = lookup(name).expect("a known function");
        let error = resolve_table(name, &[LogicalType::BigInt]).expect_err("takes none");
        assert!(error.to_string().contains(&format!("\"{}\"()", function)), "{error}");
        let resolved = resolve_table(name, &[]).expect("takes none, and none were given");
        assert_eq!(resolved.function, function);
        assert!(matches!(resolved.columns, Columns::Fixed(_)));
    }
}

#[test]
fn duckdb_keywords_has_duckdbs_two_columns_under_that_name() {
    let resolved = resolve_table("DuckDB_Keywords", &[]).expect("a case insensitive name");
    assert_eq!(resolved.function, "duckdb_keywords");
    let Columns::Fixed(fields) = resolved.columns else { panic!("fixed columns") };
    let names: Vec<&str> = fields.iter().map(|field| field.name.as_str()).collect();
    assert_eq!(names, ["keyword_name", "keyword_category"]);
    assert!(fields.iter().all(|field| field.ty == LogicalType::Varchar));
}

#[test]
fn duckdb_types_has_duckdbs_seventeen_columns_under_that_name() {
    let resolved = resolve_table("DuckDB_Types", &[]).expect("a case insensitive name");
    assert_eq!(resolved.function, "duckdb_types");
    let Columns::Fixed(fields) = resolved.columns else { panic!("fixed columns") };
    let names: Vec<&str> = fields.iter().map(|field| field.name.as_str()).collect();
    assert_eq!(names.len(), 17);
    assert_eq!(names[0], "database_name");
    assert_eq!(names[16], "varargs");
    // The one column that is not a varchar, a bigint or a boolean, and the reason this table
    // waited on the map vector.
    let tags = fields.iter().find(|field| field.name == "tags").expect("a tags column");
    assert_eq!(tags.ty, LogicalType::map(LogicalType::Varchar, LogicalType::Varchar));
}

#[test]
fn duckdb_settings_has_duckdbs_seven_columns_under_that_name() {
    let resolved = resolve_table("DuckDB_Settings", &[]).expect("a case insensitive name");
    assert_eq!(resolved.function, "duckdb_settings");
    let Columns::Fixed(fields) = resolved.columns else { panic!("fixed columns") };
    let names: Vec<&str> = fields.iter().map(|field| field.name.as_str()).collect();
    assert_eq!(
        names,
        ["name", "value", "description", "input_type", "scope", "aliases", "typed_value"]
    );
    // The last one is a VARIANT in the pin and brew has no such type, so it is text here.
    assert_eq!(fields[6].ty, LogicalType::Varchar);
}

#[test]
fn a_negative_step_counts_down_and_stops_on_the_same_rule() {
    assert_eq!(series(spec("range"), 5, 1, -2).unwrap(), vec![5, 3]);
    assert_eq!(series(spec("generate_series"), 5, 1, -2).unwrap(), vec![5, 3, 1]);
}

#[test]
fn a_step_going_the_wrong_way_produces_nothing_rather_than_running_forever() {
    assert!(series(spec("range"), 0, 10, -1).unwrap().is_empty());
    assert!(series(spec("range"), 10, 0, 1).unwrap().is_empty());
}

#[test]
fn an_empty_range_and_a_single_value_series_are_the_boundary_between_the_two() {
    assert!(series(spec("range"), 4, 4, 1).unwrap().is_empty());
    assert_eq!(series(spec("generate_series"), 4, 4, 1).unwrap(), vec![4]);
}

#[test]
fn a_step_of_zero_is_the_one_case_that_is_an_error_rather_than_nothing() {
    let error = series(spec("range"), 1, 5, 0).unwrap_err();
    assert!(error.to_string().contains("interval cannot be 0"), "{error}");
}

#[test]
fn a_span_that_does_not_fit_in_an_i64_does_not_overflow_the_length() {
    // Not run, only counted. The point is that the count is worked out in i128, so this comes
    // out as a huge number rather than as a negative one that becomes a capacity panic.
    assert_eq!(series_length(spec("range"), i64::MIN, i64::MAX, 1).unwrap(), usize::MAX);
}

#[test]
fn brew_codec_metrics_takes_no_arguments() {
    let resolved = resolve_table("brew_codec_metrics", &[]).unwrap();
    assert_eq!(resolved.function, "brew_codec_metrics");
    assert_eq!(resolved.columns, Columns::Fixed(codec_metric_fields()));
    assert!(resolve_table("brew_codec_metrics", &[LogicalType::BigInt]).is_err());
}

#[test]
fn brew_statement_metrics_takes_no_arguments() {
    let resolved = resolve_table("brew_statement_metrics", &[]).unwrap();
    assert_eq!(resolved.function, "brew_statement_metrics");
    assert_eq!(resolved.columns, Columns::Fixed(statement_metric_fields()));
    assert!(resolve_table("brew_statement_metrics", &[LogicalType::BigInt]).is_err());
}

#[test]
fn brew_write_metrics_takes_no_arguments() {
    let resolved = resolve_table("brew_write_metrics", &[]).unwrap();
    assert_eq!(resolved.function, "brew_write_metrics");
    assert_eq!(resolved.columns, Columns::Fixed(write_metric_fields()));
    let error = resolve_table("brew_write_metrics", &[LogicalType::BigInt]).unwrap_err();
    assert!(error.to_string().contains("\"brew_write_metrics\"()"), "{error}");
}

#[test]
fn brew_strategies_takes_no_arguments_and_produces_a_fixed_table() {
    let resolved = resolve_table("brew_strategies", &[]).unwrap();
    assert_eq!(resolved.function, "brew_strategies");
    assert!(resolved.arguments.is_empty());
    assert_eq!(fixed(&resolved), strategy_fields());
}

#[test]
fn brew_strategies_with_an_argument_says_it_takes_none() {
    let error = resolve_table("brew_strategies", &[LogicalType::BigInt]).unwrap_err();
    assert!(error.to_string().contains("\"brew_strategies\"()"), "{error}");
    assert!(error.to_string().contains("'brew_strategies(BIGINT)'"), "{error}");
}

#[test]
fn the_two_pragmas_take_a_name_and_nothing_else_does() {
    assert!(declaration("pragma_table_info").takes_a_name());
    assert!(declaration("pragma_show").takes_a_name());
    for other in ["range", "duckdb_tables", "read_parquet"] {
        assert!(!declaration(other).takes_a_name(), "{}", other);
    }
}

#[test]
fn pragma_table_info_answers_in_sqlites_six_columns() {
    let resolved = resolve_table("PRAGMA_Table_Info", &[LogicalType::Varchar])
        .expect("a case insensitive name");
    assert_eq!(resolved.function, "pragma_table_info");
    assert_eq!(resolved.arguments, vec![LogicalType::Varchar]);
    let names: Vec<&str> = fixed(&resolved).iter().map(|field| field.name.as_str()).collect();
    assert_eq!(names, ["cid", "name", "type", "notnull", "dflt_value", "pk"]);
}

#[test]
fn pragma_show_answers_in_the_six_columns_describe_answers_in() {
    let resolved =
        resolve_table("pragma_show", &[LogicalType::Varchar]).expect("one name, one overload");
    assert_eq!(resolved.function, "pragma_show");
    let names: Vec<&str> = fixed(&resolved).iter().map(|field| field.name.as_str()).collect();
    assert_eq!(names, ["column_name", "column_type", "null", "key", "default", "extra"]);
    assert!(fixed(&resolved).iter().all(|field| field.ty == LogicalType::Varchar));
}

#[test]
fn a_null_name_resolves_because_the_catalog_is_what_turns_it_down() {
    let resolved = resolve_table("pragma_table_info", &[LogicalType::Null]).expect("a null");
    assert_eq!(resolved.arguments, vec![LogicalType::Null]);
}

#[test]
fn a_pragma_given_the_wrong_arguments_lists_its_one_overload() {
    for count in [0, 2] {
        let error = resolve_table("pragma_table_info", &integers(count)).expect_err("one name");
        assert!(
            error.message().starts_with(
                "No function matches the given name and argument types 'pragma_table_info("
            ),
            "{error}"
        );
        assert!(error.message().contains("\"pragma_table_info\"(VARCHAR)"), "{error}");
    }
    // A single argument of the wrong type is the same message, because the pin does not cast
    // an integer to a name any more than it casts one to a path.
    let error = resolve_table("pragma_show", &[LogicalType::Integer]).expect_err("a name");
    assert!(error.message().contains("'pragma_show(INTEGER)'"), "{error}");
}

/// The same call written as a statement gets the same complaint spelled the way it was written.
#[test]
fn a_pragma_written_as_a_statement_is_complained_about_as_one() {
    let error = resolve_pragma("pragma_table_info", &integers(2)).expect_err("one name");
    assert!(
        error.message().starts_with(
            "No function matches the given name and argument types 'table_info(BIGINT, \
                 BIGINT)'"
        ),
        "{error}"
    );
    assert!(error.message().contains("\tPRAGMA \"table_info\"(VARCHAR)\n"), "{error}");
    // A pragma that takes nothing prints no parentheses on the candidate line at all, which is
    // the pin's spelling and is not the same as the empty pair the function form prints.
    let error = resolve_pragma("pragma_version", &integers(1)).expect_err("nothing");
    assert!(error.message().contains("'version(BIGINT)'"), "{error}");
    assert!(error.message().ends_with("\tPRAGMA \"version\"\n"), "{error}");
}

/// A call that resolves comes back the same either way, because it is the same function.
#[test]
fn a_pragma_that_resolves_resolves_to_what_the_function_spelling_does() {
    let name = [LogicalType::Varchar];
    let written = resolve_pragma("pragma_table_info", &name).expect("one name");
    let called = resolve_table("pragma_table_info", &name).expect("one name");
    assert_eq!(written.function, called.function);
    assert_eq!(written.arguments, called.arguments);
    let written = resolve_pragma("pragma_version", &[]).expect("nothing");
    assert_eq!(written.function, "pragma_version");
}

#[test]
fn the_four_pragmas_about_the_build_take_nothing_and_name_their_own_columns() {
    let wanted: [(&str, &str, &[&str]); 4] = [
        ("PRAGMA_Version", "pragma_version", &["library_version", "source_id", "codename"]),
        ("pragma_platform", "pragma_platform", &["platform"]),
        ("pragma_user_agent", "pragma_user_agent", &["user_agent"]),
        (
            "pragma_database_size",
            "pragma_database_size",
            &[
                "database_name",
                "database_size",
                "block_size",
                "total_blocks",
                "used_blocks",
                "free_blocks",
                "wal_size",
                "memory_usage",
                "memory_limit",
            ],
        ),
    ];
    for (name, function, columns) in wanted {
        let resolved = resolve_table(name, &[]).expect("takes none, and none were given");
        assert_eq!(resolved.function, function);
        assert!(resolved.arguments.is_empty());
        assert!(!declaration(function).takes_a_name(), "{name}");
        let written: Vec<&str> = fixed(&resolved).iter().map(|field| field.name.as_str()).collect();
        assert_eq!(written, columns);
        let error = resolve_table(name, &[LogicalType::Varchar]).expect_err("takes none");
        assert!(error.to_string().contains(&format!("\"{}\"()", function)), "{error}");
    }
}

#[test]
fn the_four_block_columns_are_the_only_numbers_pragma_database_size_reports() {
    // The pin writes three of the nine as text a person reads rather than as a number, which is
    // worth a test because a client doing arithmetic on `database_size` gets a cast error on
    // both engines and that is the compatible answer rather than a bug in either.
    let fields = database_size_fields();
    let numbers: Vec<&str> = fields
        .iter()
        .filter(|field| field.ty == LogicalType::BigInt)
        .map(|field| field.name.as_str())
        .collect();
    assert_eq!(numbers, ["block_size", "total_blocks", "used_blocks", "free_blocks"]);
    assert!(fields.iter().filter(|field| field.ty == LogicalType::Varchar).count() == 5);
}

#[test]
fn the_device_card_takes_a_path_and_maybe_a_count() {
    let found = resolve_table("brew_device_card", &[LogicalType::Varchar]).unwrap();
    assert_eq!(found.function, "brew_device_card");
    assert_eq!(found.columns, Columns::Fixed(device_card_fields()));
    let counted =
        resolve_table("BREW_DEVICE_CARD", &[LogicalType::Varchar, LogicalType::Integer]).unwrap();
    assert_eq!(counted.arguments, [LogicalType::Varchar, LogicalType::BigInt]);
    for wrong in [
        &[][..],
        &[LogicalType::Integer][..],
        &[LogicalType::Varchar, LogicalType::Varchar][..],
        &[LogicalType::Varchar, LogicalType::BigInt, LogicalType::BigInt][..],
    ] {
        let message = resolve_table("brew_device_card", wrong).unwrap_err().to_string();
        assert!(message.contains("brew_device_card(VARCHAR, BIGINT)"), "{message}");
    }
}
