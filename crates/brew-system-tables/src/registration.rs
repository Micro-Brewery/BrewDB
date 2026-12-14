//! SQL declarations owned by the runtime system table provider.
use brew_common::{Error, Field, LogicalType, Result};
use brew_functions::entrycatalog::*;
use brew_functions::registry::FunctionRegistry;
use brew_functions::table::{
    Columns, Describe, ResolvedTable, SystemInput, TableDeclaration, TableExecution, TableFunction,
};
use brew_functions::table::{describe_fields, storage_info_fields, table_info_fields};
use brew_functions::{
    codec_metric_fields, database_size_fields, device_card_fields, dialect_fields,
    extension_fields, grammar_extension_fields, link_fields, optimizer_fields, platform_fields,
    prepared_statement_fields, setting_fields, statement_metric_fields, strategy_fields,
    user_agent_fields, variable_fields, version_fields, write_metric_fields,
};
use std::sync::Arc;

#[derive(Debug)]
struct SystemTable {
    declaration: TableDeclaration,
    fields: fn() -> Vec<Field>,
}
impl TableFunction for SystemTable {
    fn name(&self) -> &str {
        self.declaration.name
    }
    fn declaration(&self) -> Option<TableDeclaration> {
        Some(self.declaration)
    }
    fn resolve_sql(&self, _: &str, arguments: &[LogicalType]) -> Result<ResolvedTable> {
        let function = self.declaration.name;
        if self.declaration.takes_a_name() {
            if !matches!(arguments, [LogicalType::Varchar | LogicalType::Null]) {
                return Err(one_name(function, arguments));
            }
        } else if !arguments.is_empty() {
            return Err(nothing_at_all(function, arguments));
        }
        Ok(ResolvedTable {
            function,
            arguments: arguments.to_vec(),
            columns: Columns::Fixed((self.fields)()),
        })
    }
}
#[derive(Debug)]
struct DeviceCard;
impl TableFunction for DeviceCard {
    fn name(&self) -> &str {
        "brew_device_card"
    }
    fn declaration(&self) -> Option<TableDeclaration> {
        Some(TableDeclaration {
            overloads: &[&["VARCHAR"], &["VARCHAR", "BIGINT"]],
            ..TableDeclaration::new(
                "brew_device_card",
                TableExecution::System(SystemInput::Constants),
            )
        })
    }
    fn resolve_sql(&self, _: &str, arguments: &[LogicalType]) -> Result<ResolvedTable> {
        device_card(arguments)
    }
}
fn device_card(arguments: &[LogicalType]) -> Result<ResolvedTable> {
    let function = "brew_device_card";
    let path = matches!(arguments.first(), Some(LogicalType::Varchar | LogicalType::Null));
    let count = arguments.get(1).is_none_or(LogicalType::is_integer);
    if !path || !count || arguments.len() > 2 {
        return Err(Error::binder(format!(
            "No function matches the given name and argument types '{}({})'. You might need to \
             add explicit type casts.\n\tCandidate functions:\n\t{0}(VARCHAR)\n\t{0}(VARCHAR, \
             BIGINT)\n",
            function,
            arguments.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ")
        )));
    }
    let mut wanted = vec![arguments[0].clone()];
    if arguments.len() == 2 {
        wanted.push(LogicalType::BigInt);
    }
    Ok(ResolvedTable { function, arguments: wanted, columns: Columns::Fixed(device_card_fields()) })
}
/// The same message for a pragma, which has one overload and prints its own name quoted.
///
/// The quoting is upstream's and is not a mistake being copied for its own sake. A pragma is
/// registered under a name the parser also spells as a statement, so the binary writes the
/// candidate through its identifier rule and gets `"pragma_table_info"(VARCHAR)` where
/// `read_parquet` gets no quotes. A client that matches on the line has to see the quotes.
fn one_name(function: &'static str, arguments: &[LogicalType]) -> Error {
    let written: Vec<String> = arguments.iter().map(ToString::to_string).collect();
    let name = function;
    Error::binder(format!(
        "No function matches the given name and argument types '{name}({})'. You might need to \
         add explicit type casts.\n\tCandidate functions:\n\t\"{name}\"(VARCHAR)\n",
        written.join(", ")
    ))
}

/// The same message again for a table function whose one overload takes nothing at all.
///
/// Every metadata table is one of these and upstream quotes all of their names, not only the ones
/// the parser also spells as a statement, so `"duckdb_extensions"()` reads the same way
/// `"pragma_version"()` does. Saying how many arguments were given instead would be a shorter
/// sentence and a worse one, because a client that reads the candidate line to find out what it may
/// call learns nothing from a count.
fn nothing_at_all(function: &'static str, arguments: &[LogicalType]) -> Error {
    let written: Vec<String> = arguments.iter().map(ToString::to_string).collect();
    let name = function;
    Error::binder(format!(
        "No function matches the given name and argument types '{name}({})'. You might need to \
         add explicit type casts.\n\tCandidate functions:\n\t\"{name}\"()\n",
        written.join(", ")
    ))
}

/// Publish SQL bindings for the metadata provider.
pub fn register_builtins(registry: &mut FunctionRegistry) -> Result<()> {
    use brew_functions::table::{
        DuckdbFunctionsTableFunction, DuckdbKeywordsTableFunction, DuckdbTypesTableFunction,
    };
    registry.register_table_definition(Arc::new(DuckdbKeywordsTableFunction))?;
    registry.register_table_definition(Arc::new(DuckdbFunctionsTableFunction))?;
    registry.register_table_definition(Arc::new(DuckdbTypesTableFunction))?;
    registry.register_table_definition(Arc::new(DeviceCard))?;
    let mut add = |name,
                   fields: fn() -> Vec<Field>,
                   input,
                   describe: Option<Describe>,
                   pragma_only|
     -> Result<()> {
        let mut declaration = TableDeclaration::new(name, TableExecution::System(input));
        declaration.pragma_only = pragma_only;
        declaration.describe = describe;
        if declaration.takes_a_name() {
            declaration.overloads = &[&["VARCHAR"]];
        }
        registry.register_table_definition(Arc::new(SystemTable { declaration, fields }))?;
        Ok(())
    };
    add("brew_strategies", strategy_fields, SystemInput::Strategies, None, false)?;
    add("brew_links", link_fields, SystemInput::None, None, false)?;
    add("brew_write_metrics", write_metric_fields, SystemInput::None, None, false)?;
    add("brew_codec_metrics", codec_metric_fields, SystemInput::None, None, false)?;
    add("brew_statement_metrics", statement_metric_fields, SystemInput::None, None, false)?;
    add("duckdb_settings", setting_fields, SystemInput::None, None, false)?;
    add("duckdb_databases", database_fields, SystemInput::None, None, false)?;
    add("duckdb_schemas", schema_fields, SystemInput::None, None, false)?;
    add("duckdb_tables", table_fields, SystemInput::None, None, false)?;
    add("duckdb_views", view_fields, SystemInput::None, None, false)?;
    add("duckdb_triggers", trigger_fields, SystemInput::None, None, false)?;
    add("duckdb_sequences", sequence_fields, SystemInput::None, None, false)?;
    add("duckdb_indexes", index_fields, SystemInput::None, None, false)?;
    add("duckdb_dependencies", dependency_fields, SystemInput::None, None, false)?;
    add("duckdb_constraints", constraint_fields, SystemInput::None, None, false)?;
    add("duckdb_columns", column_fields, SystemInput::None, None, false)?;
    add("duckdb_extensions", extension_fields, SystemInput::None, None, false)?;
    add("duckdb_optimizers", optimizer_fields, SystemInput::None, None, false)?;
    add("duckdb_dialects", dialect_fields, SystemInput::None, None, false)?;
    add("duckdb_grammar_extensions", grammar_extension_fields, SystemInput::None, None, false)?;
    add("duckdb_variables", variable_fields, SystemInput::None, None, false)?;
    add("duckdb_prepared_statements", prepared_statement_fields, SystemInput::None, None, false)?;
    add("pragma_version", version_fields, SystemInput::None, None, false)?;
    add("pragma_platform", platform_fields, SystemInput::None, None, false)?;
    add("pragma_user_agent", user_agent_fields, SystemInput::None, None, false)?;
    add("pragma_database_size", database_size_fields, SystemInput::None, None, false)?;
    add("pragma_show_tables", show_table_fields, SystemInput::None, None, true)?;
    add("pragma_show_databases", show_database_fields, SystemInput::None, None, true)?;
    add("pragma_show_tables_expanded", show_expanded_fields, SystemInput::None, None, true)?;
    add(
        "pragma_table_info",
        table_info_fields,
        SystemInput::None,
        Some(Describe::TableInfo),
        false,
    )?;
    add("pragma_show", describe_fields, SystemInput::None, Some(Describe::Columns), false)?;
    add("pragma_storage_info", storage_info_fields, SystemInput::TableName, None, false)?;
    Ok(())
}
