//! Bind the schema and the row producer together when installing a system table.
use super::{
    database_size, device_card, engine_info, entries, functions, keywords, links, metrics,
    settings, storage_info, strategies, types,
};
use crate::fields::*;
use brew_catalog::Catalog;
use brew_common::{Error, Field, LogicalType, Result};
use brew_functions::common::FunctionRegistry;
use brew_functions::table::entries::*;
use brew_functions::table::{
    Columns, Describe, ResolvedTable, SystemInput, TableDeclaration, TableExecution, TableFunction,
    TableFunctionArgs, TableFunctionBindData, bind_metadata, create_static_scan,
};
use brew_functions::{function_fields, setting_fields, type_fields};
use brew_storage::system_table::SystemTableRows;
use brew_storage::table_scanner::{ScanRequest, TableScanner};
use brew_storage::{SystemTableContext, TableResolver};
use std::sync::Arc;

type RuntimeRows = fn(Option<&str>, SystemTableContext<'_>) -> Result<SystemTableRows>;
type CatalogRows = for<'a> fn(
    &Catalog,
    &dyn TableResolver<'a>,
    Option<&str>,
    SystemTableContext<'_>,
) -> Result<SystemTableRows>;
type StaticRows = fn() -> Result<SystemTableRows>;

#[derive(Clone, Copy, Debug)]
enum Rows {
    Runtime(RuntimeRows),
    Catalog(CatalogRows),
    Describe(Describe),
}

#[derive(Clone, Copy, Debug)]
pub(super) struct SystemTable {
    sql: TableDeclaration,
    fields: fn() -> Vec<Field>,
    rows: Rows,
    standalone: Option<StaticRows>,
}
impl SystemTable {
    const fn new(name: &'static str, fields: fn() -> Vec<Field>, rows: Rows) -> Self {
        Self {
            sql: TableDeclaration::new(name, TableExecution::System(SystemInput::None)),
            fields,
            rows,
            standalone: None,
        }
    }
    const fn with_input(mut self, input: SystemInput) -> Self {
        self.sql.execution = TableExecution::System(input);
        self
    }
    const fn standalone(mut self, produce: StaticRows) -> Self {
        self.standalone = Some(produce);
        self
    }
    const fn capture_catalog(mut self) -> Self {
        self.sql.capture_catalog = true;
        self
    }
    const fn pragma(mut self) -> Self {
        self.sql.pragma_only = true;
        self
    }
    pub(super) fn runtime(
        &self,
        arg: Option<&str>,
        context: SystemTableContext<'_>,
    ) -> Result<Option<SystemTableRows>> {
        if let Rows::Runtime(produce) = self.rows {
            return produce(arg, context).map(Some);
        }
        Ok(None)
    }
    pub(super) fn query<'a>(
        &self,
        catalog: &Catalog,
        resolver: &dyn TableResolver<'a>,
        arg: Option<&str>,
        context: SystemTableContext<'_>,
    ) -> Result<Option<SystemTableRows>> {
        if let Rows::Catalog(produce) = self.rows {
            return produce(catalog, resolver, arg, context).map(Some);
        }
        self.runtime(arg, context)
    }
}
impl TableFunction for SystemTable {
    fn name(&self) -> &str {
        self.sql.name
    }
    fn declaration(&self) -> Option<TableDeclaration> {
        let mut sql = self.sql;
        if let Rows::Describe(mode) = self.rows {
            sql.describe = Some(mode);
        }
        if sql.takes_a_name() {
            sql.overloads = &[&["VARCHAR"]];
        }
        if sql.execution == TableExecution::System(SystemInput::Constants) {
            sql.overloads = &[&["VARCHAR"], &["VARCHAR", "BIGINT"]];
        }
        Some(sql)
    }
    fn resolve_sql(&self, _: &str, arguments: &[LogicalType]) -> Result<ResolvedTable> {
        let function = self.sql.name;
        if self.sql.execution == TableExecution::System(SystemInput::Constants) {
            return device_card_call(arguments);
        }
        if matches!(self.rows, Rows::Describe(_)) || self.sql.takes_a_name() {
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
    fn supports_projection_pushdown(&self) -> bool {
        self.standalone.is_some()
    }
    fn bind(&self, args: &TableFunctionArgs) -> Result<Arc<dyn TableFunctionBindData>> {
        let produce = self
            .standalone
            .ok_or_else(|| Error::not_implemented(format!("{} requires a session", self.name())))?;
        if !args.positional.is_empty() || !args.named.is_empty() {
            return Err(Error::invalid_input(format!("{} takes no arguments", self.name())));
        }
        let (schema, rows) = produce()?;
        bind_metadata(schema, &rows)
    }
    fn create_scanner(
        &self,
        data: &Arc<dyn TableFunctionBindData>,
        request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        create_static_scan(self.sql.name, data, request)
    }
}
fn device_card_call(arguments: &[LogicalType]) -> Result<ResolvedTable> {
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

static TABLES: &[SystemTable] = &[
    SystemTable::new(
        "brew_device_card",
        device_card_fields,
        Rows::Runtime(|arg, context| {
            if context.arguments.is_empty() {
                device_card::device_card_arg(arg)
            } else {
                device_card::device_card_from_values(context.arguments)
            }
        }),
    )
    .with_input(SystemInput::Constants),
    SystemTable::new(
        "brew_strategies",
        strategy_fields,
        Rows::Runtime(|_, context| strategies::strategies(context.strategies)),
    )
    .with_input(SystemInput::Strategies),
    SystemTable::new(
        "brew_write_metrics",
        write_metric_fields,
        Rows::Runtime(|_, _| metrics::write_metrics()),
    ),
    SystemTable::new(
        "brew_codec_metrics",
        codec_metric_fields,
        Rows::Runtime(|_, _| metrics::codec_metrics()),
    ),
    SystemTable::new(
        "brew_statement_metrics",
        statement_metric_fields,
        Rows::Runtime(|_, _| metrics::statement_metrics()),
    ),
    SystemTable::new("duckdb_keywords", keyword_fields, Rows::Runtime(|_, _| keywords::keywords()))
        .standalone(keywords::keywords),
    SystemTable::new(
        "duckdb_settings",
        setting_fields,
        Rows::Runtime(|_, context| settings::settings(context.session)),
    ),
    SystemTable::new(
        "duckdb_variables",
        variable_fields,
        Rows::Runtime(|_, context| settings::variables(context.session)),
    ),
    SystemTable::new(
        "duckdb_prepared_statements",
        prepared_statement_fields,
        Rows::Runtime(|_, context| settings::prepared_statements(context.session)),
    ),
    SystemTable::new(
        "duckdb_extensions",
        extension_fields,
        Rows::Runtime(|_, _| engine_info::extensions()),
    ),
    SystemTable::new(
        "duckdb_optimizers",
        optimizer_fields,
        Rows::Runtime(|_, context| engine_info::optimizers(context.optimizers)),
    ),
    SystemTable::new(
        "duckdb_dialects",
        dialect_fields,
        Rows::Runtime(|_, _| engine_info::dialects()),
    ),
    SystemTable::new(
        "duckdb_grammar_extensions",
        grammar_extension_fields,
        Rows::Runtime(|_, _| engine_info::grammar_extensions()),
    ),
    SystemTable::new(
        "pragma_version",
        version_fields,
        Rows::Runtime(|_, _| engine_info::version()),
    ),
    SystemTable::new(
        "pragma_platform",
        platform_fields,
        Rows::Runtime(|_, _| engine_info::platform()),
    ),
    SystemTable::new(
        "pragma_user_agent",
        user_agent_fields,
        Rows::Runtime(|_, _| engine_info::user_agent()),
    ),
    SystemTable::new(
        "brew_links",
        link_fields,
        Rows::Catalog(|catalog, resolver, _, context| {
            links::links(context.session, catalog, resolver)
        }),
    ),
    SystemTable::new(
        "duckdb_types",
        type_fields,
        Rows::Catalog(|catalog, _, _, _| types::typenames(catalog)),
    )
    .standalone(|| types::typenames(&Catalog::new())),
    SystemTable::new(
        "duckdb_functions",
        function_fields,
        Rows::Catalog(|catalog, _, _, context| {
            functions::functionnames(catalog, context.table_functions)
        }),
    )
    .capture_catalog()
    .standalone(|| functions::functionnames(&Catalog::new(), None)),
    SystemTable::new(
        "duckdb_databases",
        database_fields,
        Rows::Catalog(|catalog, _, _, _| entries::databasenames(catalog)),
    ),
    SystemTable::new(
        "duckdb_schemas",
        schema_fields,
        Rows::Catalog(|catalog, _, _, _| entries::schemanames(catalog)),
    ),
    SystemTable::new(
        "duckdb_tables",
        table_fields,
        Rows::Catalog(|catalog, resolver, _, _| entries::tablenames(catalog, resolver)),
    ),
    SystemTable::new(
        "duckdb_views",
        view_fields,
        Rows::Catalog(|catalog, _, _, _| entries::viewnames(catalog)),
    ),
    SystemTable::new(
        "duckdb_triggers",
        trigger_fields,
        Rows::Catalog(|catalog, _, _, _| entries::triggernames(catalog)),
    ),
    SystemTable::new(
        "duckdb_sequences",
        sequence_fields,
        Rows::Catalog(|catalog, _, _, _| entries::sequencenames(catalog)),
    ),
    SystemTable::new(
        "duckdb_indexes",
        index_fields,
        Rows::Catalog(|catalog, _, _, _| entries::indexnames(catalog)),
    ),
    SystemTable::new(
        "duckdb_dependencies",
        dependency_fields,
        Rows::Catalog(|catalog, _, _, context| {
            entries::dependencies(&brew_catalog::NameResolver::for_session(
                catalog,
                context.session,
            ))
        }),
    ),
    SystemTable::new(
        "duckdb_constraints",
        constraint_fields,
        Rows::Catalog(|catalog, _, _, _| entries::constraintnames(catalog)),
    ),
    SystemTable::new(
        "duckdb_columns",
        column_fields,
        Rows::Catalog(|catalog, _, _, _| entries::columnnames(catalog)),
    ),
    SystemTable::new(
        "pragma_database_size",
        database_size_fields,
        Rows::Catalog(|catalog, _, _, context| database_size(catalog, context.memory)),
    ),
    SystemTable::new(
        "pragma_show_tables",
        show_table_fields,
        Rows::Catalog(|catalog, _, _, context| {
            entries::showtables(&brew_catalog::NameResolver::for_session(catalog, context.session))
        }),
    )
    .pragma(),
    SystemTable::new(
        "pragma_show_databases",
        show_database_fields,
        Rows::Catalog(|catalog, _, _, _| entries::showdatabases(catalog)),
    )
    .pragma(),
    SystemTable::new(
        "pragma_show_tables_expanded",
        show_expanded_fields,
        Rows::Catalog(|catalog, _, _, _| entries::showtablesexpanded(catalog)),
    )
    .pragma(),
    SystemTable::new(
        "pragma_storage_info",
        storage_info_fields,
        Rows::Catalog(|catalog, resolver, arg, context| {
            storage_info::storage_info(
                &brew_catalog::NameResolver::for_session(catalog, context.session),
                resolver,
                arg.ok_or_else(|| {
                    Error::internal("pragma_storage_info() requires a table name argument")
                })?,
            )
        }),
    )
    .with_input(SystemInput::TableName),
    SystemTable::new("pragma_table_info", table_info_fields, Rows::Describe(Describe::TableInfo)),
    SystemTable::new("pragma_show", describe_fields, Rows::Describe(Describe::Columns)),
];

/// Resolve direct provider requests by name. SQL plans carry their selected implementation.
pub(super) fn selected<'a>(name: &str, context: SystemTableContext<'a>) -> Option<&'a SystemTable> {
    if let Some(selected) = context.implementation {
        return selected.downcast_ref::<SystemTable>();
    }
    TABLES.iter().find(|table| table.sql.name == name)
}

/// Publish the SQL bindings and the row producers in one registration.
pub fn register_builtins(registry: &mut FunctionRegistry) -> Result<()> {
    for &table in TABLES {
        registry.register_table_definition(Arc::new(table))?;
    }
    Ok(())
}
