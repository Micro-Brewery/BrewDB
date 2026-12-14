//! SQL catalog rows for table function overloads.
use crate::TableFunction;
use crate::functioncatalog::{FunctionEntry, positional};
use crate::kernels::json::scan;
use brew_common::LogicalType;
/// Every table function, one row per argument count it takes.
///
/// A table function's named parameters go on the end of `parameters` after its positional ones,
/// which is upstream's shape: its `read_csv` row is `col0` followed by forty seven option names. So
/// brew's is `col0` followed by the six options it acts on, and that list grows as they land rather
/// than being padded out to upstream's length with names nothing reads.
pub(crate) fn catalog_entries() -> Vec<FunctionEntry> {
    let mut entries = Vec::new();
    for function in TableFunction::ALL {
        if !function.reachable_as_a_function() {
            continue;
        }
        for count in positional_counts(*function) {
            let mut parameters = positional(count);
            let mut parameter_types: Vec<String> =
                (0..count).map(|at| positional_type(*function, at).to_string()).collect();
            for (name, ty) in function.parameters() {
                parameters.push((*name).to_string());
                // A parameter that takes any value is held as the null type, and printed as the
                // pin prints it.
                parameter_types.push(if *ty == LogicalType::Null {
                    "ANY".to_string()
                } else {
                    ty.to_string()
                });
            }
            // The JSON readers take a path, a list of them or a variant, and the pin lists their
            // named parameters in its catalog's order rather than in this one's.
            if let Some(kind) = function.json() {
                let mut parameters = positional(1);
                let mut types = vec![String::new()];
                for name in scan::listed(kind) {
                    parameters.push((*name).to_string());
                    let found =
                        function.parameters().iter().find(|(parameter, _)| parameter == name);
                    types.push(match found {
                        Some((_, ty)) if *ty != LogicalType::Null => ty.to_string(),
                        _ => "ANY".to_string(),
                    });
                }
                // The one file reader has the one overload.
                let firsts: &[&str] = if kind == scan::Function::Single {
                    &["VARCHAR"]
                } else {
                    &["ANY[]", "VARCHAR", "VARIANT"]
                };
                for first in firsts {
                    types[0] = (*first).to_string();
                    entries.push(table_entry(*function, parameters.clone(), types.clone()));
                }
                continue;
            }
            // The two whole file readers and `glob` take the same three kinds of path the JSON
            // readers do.
            if function.lists_files() {
                for first in ["VARCHAR", "ANY[]", "VARIANT"] {
                    parameter_types[0] = first.to_string();
                    entries.push(table_entry(
                        *function,
                        parameters.clone(),
                        parameter_types.clone(),
                    ));
                }
                continue;
            }
            // The two document walks take a `JSON` document as well as a `VARCHAR` one, and the
            // pin lists the two as separate rows.
            if matches!(function, TableFunction::JsonEach | TableFunction::JsonTree) {
                let mut json = parameter_types.clone();
                json[0] = "JSON".to_string();
                entries.push(table_entry(*function, parameters.clone(), json));
            }
            entries.push(table_entry(*function, parameters, parameter_types));
        }
    }
    for (alias, function) in TableFunction::ALIASES {
        let rows: Vec<FunctionEntry> = entries
            .iter()
            .filter(|entry| entry.name == function.name())
            // `alias_of` stays null, which is upstream's answer for these two rather than an
            // omission here: `parquet_scan` and `read_csv_auto` are separate registrations there and
            // report as their own functions, where `len` and `mean` report as aliases.
            .map(|entry| FunctionEntry { name: alias, ..entry.clone() })
            .collect();
        entries.extend(rows);
    }
    entries
}

/// One row for a table function taking these parameters.
fn table_entry(
    function: TableFunction,
    parameters: Vec<String>,
    parameter_types: Vec<String>,
) -> FunctionEntry {
    FunctionEntry {
        name: function.name(),
        function_type: "table",
        alias_of: None,
        // Null, and upstream's is null too. A table function produces columns rather than a value,
        // so there is no one type to name, and the columns are in `duckdb_columns()` for a table and
        // in the file for a file reader.
        return_type: None,
        parameters,
        parameter_types,
        varargs: None,
        has_side_effects: None,
        stability: None,
    }
}

/// How many positional arguments a table function takes, one count per row it produces.
fn positional_counts(function: TableFunction) -> Vec<usize> {
    match function {
        TableFunction::Range | TableFunction::GenerateSeries => vec![1, 2, 3],
        TableFunction::BrewDeviceCard | TableFunction::JsonEach | TableFunction::JsonTree => {
            vec![1, 2]
        }
        TableFunction::ParquetBloomProbe => vec![3],
        TableFunction::Unnest
        | TableFunction::ReadParquet
        | TableFunction::ReadCsv
        | TableFunction::ReadJson
        | TableFunction::ReadNdjson
        | TableFunction::ReadJsonObjects
        | TableFunction::ReadNdjsonObjects
        | TableFunction::ReadSingleJsonFile
        | TableFunction::ReadText
        | TableFunction::ReadBlob
        | TableFunction::Glob
        | TableFunction::ParquetMetadata
        | TableFunction::ParquetSchema
        | TableFunction::ParquetKvMetadata
        | TableFunction::ParquetFileMetadata
        | TableFunction::ParquetFullMetadata
        | TableFunction::PragmaTableInfo
        | TableFunction::PragmaShow
        | TableFunction::PragmaStorageInfo => vec![1],
        TableFunction::BrewStrategies
        | TableFunction::BrewLinks
        | TableFunction::BrewWriteMetrics
        | TableFunction::BrewCodecMetrics
        | TableFunction::BrewStatementMetrics
        | TableFunction::DuckdbKeywords
        | TableFunction::DuckdbTypes
        | TableFunction::DuckdbFunctions
        | TableFunction::DuckdbSettings
        | TableFunction::DuckdbDatabases
        | TableFunction::DuckdbSchemas
        | TableFunction::DuckdbTables
        | TableFunction::DuckdbViews
        | TableFunction::DuckdbTriggers
        | TableFunction::DuckdbSequences
        | TableFunction::DuckdbIndexes
        | TableFunction::DuckdbDependencies
        | TableFunction::DuckdbConstraints
        | TableFunction::DuckdbColumns
        | TableFunction::DuckdbExtensions
        | TableFunction::DuckdbOptimizers
        | TableFunction::DuckdbDialects
        | TableFunction::DuckdbGrammarExtensions
        | TableFunction::DuckdbVariables
        | TableFunction::DuckdbPreparedStatements
        | TableFunction::PragmaVersion
        | TableFunction::PragmaPlatform
        | TableFunction::PragmaUserAgent
        | TableFunction::PragmaDatabaseSize
        | TableFunction::PragmaShowTables
        | TableFunction::PragmaShowDatabases
        | TableFunction::PragmaShowTablesExpanded => vec![0],
    }
}

/// The type a table function's positional argument at `at` takes.
const fn positional_type(function: TableFunction, at: usize) -> &'static str {
    match function {
        TableFunction::BrewDeviceCard if at == 0 => "VARCHAR",
        TableFunction::Unnest => "ANY",
        TableFunction::ParquetBloomProbe if at == 2 => "ANY",
        TableFunction::ParquetBloomProbe => "VARCHAR",
        TableFunction::ReadParquet
        | TableFunction::ReadCsv
        | TableFunction::ReadJson
        | TableFunction::ReadNdjson
        | TableFunction::ReadJsonObjects
        | TableFunction::ReadNdjsonObjects
        | TableFunction::ReadSingleJsonFile
        | TableFunction::ReadText
        | TableFunction::ReadBlob
        | TableFunction::Glob
        | TableFunction::ParquetMetadata
        | TableFunction::ParquetSchema
        | TableFunction::ParquetKvMetadata
        | TableFunction::ParquetFileMetadata
        | TableFunction::ParquetFullMetadata
        | TableFunction::JsonEach
        | TableFunction::JsonTree
        | TableFunction::PragmaTableInfo
        | TableFunction::PragmaShow
        | TableFunction::PragmaStorageInfo => "VARCHAR",
        _ => "BIGINT",
    }
}
