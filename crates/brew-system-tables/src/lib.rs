//! Virtual system metadata tables (`duckdb_*`, `pragma_*`, `brew_*`).
#![forbid(unsafe_code)]

mod registration;
pub use registration::register_builtins;
mod device_card;
mod engine_info;
mod entries;
mod functions;
mod keywords;
mod links;
mod metrics;
mod settings;
mod storage_info;
mod strategies;
mod types;

use brew_catalog::Catalog;
use brew_common::{Error, Field, Memory, Result, Value, human};
use brew_functions::database_size_fields;
use brew_storage::{SystemTableContext, SystemTableProvider, TableResolver};

pub use device_card::{device_card, device_card_from_values};
pub use links::{declared_links, known_links};

/// Helper converting a string slice into a [`Value::Varchar`].
#[must_use]
pub(crate) fn text(value: &str) -> Value {
    Value::Varchar(value.to_owned())
}

/// Evaluates a catalog-free runtime/diagnostic virtual system table (`duckdb_settings`,
/// `duckdb_keywords`, `duckdb_optimizers`, `brew_strategies`, `brew_device_card`,
/// `brew_write_metrics`, `pragma_version`, etc.), returning `Ok(None)` if `name` is not
/// a runtime system table.
///
/// # Errors
///
/// Returns an error if a required argument is missing or invalid (such as the directory path
/// for `brew_device_card`), or if probing device metrics fails.
#[expect(clippy::type_complexity, reason = "matches SystemTableProvider::query_rows")]
pub fn query_runtime_rows(
    name: &str,
    arg: Option<&str>,
    context: SystemTableContext<'_>,
) -> Result<Option<(Vec<Field>, Vec<Vec<Value>>)>> {
    let rows = match name {
        "brew_device_card" => device_card::device_card_arg(arg)?,
        "brew_strategies" => strategies::strategies(context.strategies)?,
        "brew_write_metrics" => metrics::write_metrics()?,
        "brew_codec_metrics" => metrics::codec_metrics()?,
        "brew_statement_metrics" => metrics::statement_metrics()?,
        "duckdb_keywords" => keywords::keywords()?,
        "duckdb_settings" => settings::settings(context.session)?,
        "duckdb_variables" => settings::variables(context.session)?,
        "duckdb_prepared_statements" => settings::prepared_statements(context.session)?,
        "duckdb_extensions" => engine_info::extensions()?,
        "duckdb_optimizers" => engine_info::optimizers(context.optimizers)?,
        "duckdb_dialects" => engine_info::dialects()?,
        "duckdb_grammar_extensions" => engine_info::grammar_extensions()?,
        "pragma_version" => engine_info::version()?,
        "pragma_platform" => engine_info::platform()?,
        "pragma_user_agent" => engine_info::user_agent()?,
        _ => return Ok(None),
    };
    Ok(Some(rows))
}

/// Evaluates a virtual system metadata table (`duckdb_*`, `pragma_*`, `brew_*`) against
/// `catalog`, `resolver`, and `context`, falling through to [`query_runtime_rows`] for
/// catalog-free runtime/diagnostic tables, and returning `Ok(None)` if `name` is not a
/// recognized system table.
///
/// # Errors
///
/// Returns an error if a required argument is missing (such as the table name for
/// `pragma_storage_info` or directory path for `brew_device_card`), if the named table cannot
/// be resolved, or if reading stored or runtime metadata fails.
#[expect(clippy::type_complexity, reason = "matches SystemTableProvider::query_rows")]
pub fn query_rows<'a>(
    catalog: &Catalog,
    resolver: &dyn TableResolver<'a>,
    name: &str,
    arg: Option<&str>,
    context: SystemTableContext<'_>,
) -> Result<Option<(Vec<Field>, Vec<Vec<Value>>)>> {
    let rows = match name {
        "pragma_storage_info" => {
            let written = arg.ok_or_else(|| {
                Error::internal("pragma_storage_info() requires a table name argument")
            })?;
            storage_info::storage_info(catalog, resolver, written)?
        }
        "brew_links" => links::links(context.session, catalog, resolver)?,
        "duckdb_types" => types::typenames(catalog)?,
        "duckdb_functions" => functions::functionnames(catalog, context.table_functions)?,
        "duckdb_databases" => entries::databasenames(catalog)?,
        "duckdb_schemas" => entries::schemanames(catalog)?,
        "duckdb_tables" => entries::tablenames(catalog, resolver)?,
        "duckdb_views" => entries::viewnames(catalog)?,
        "duckdb_triggers" => entries::triggernames(catalog)?,
        "duckdb_sequences" => entries::sequencenames(catalog)?,
        "duckdb_indexes" => entries::indexnames(catalog)?,
        "duckdb_dependencies" => entries::dependencies(catalog)?,
        "duckdb_constraints" => entries::constraintnames(catalog)?,
        "duckdb_columns" => entries::columnnames(catalog)?,
        "pragma_database_size" => database_size(catalog, context.memory)?,
        "pragma_show_tables" => entries::showtables(catalog)?,
        "pragma_show_databases" => entries::showdatabases(catalog)?,
        "pragma_show_tables_expanded" => entries::showtablesexpanded(catalog)?,
        _ => return query_runtime_rows(name, arg, context),
    };
    Ok(Some(rows))
}

/// Convenient [`SystemTableProvider`] wrapper pairing a [`Catalog`] with a [`TableResolver`].
#[derive(Debug, Clone, Copy)]
pub struct SystemTables<'a> {
    catalog: &'a Catalog,
    resolver: &'a dyn TableResolver<'a>,
}

impl<'a> SystemTables<'a> {
    /// Creates a new [`SystemTables`] provider backed by `catalog` and `resolver`.
    #[must_use]
    pub fn new(catalog: &'a Catalog, resolver: &'a dyn TableResolver<'a>) -> Self {
        Self { catalog, resolver }
    }
}

impl SystemTableProvider for SystemTables<'_> {
    fn query_rows(
        &self,
        name: &str,
        arg: Option<&str>,
        context: SystemTableContext<'_>,
    ) -> Result<Option<(Vec<Field>, Vec<Vec<Value>>)>> {
        query_rows(self.catalog, self.resolver, name, arg, context)
    }
}

/// `pragma_database_size()` rows reporting memory usage across non-internal databases.
fn database_size(catalog: &Catalog, memory: &Memory) -> Result<(Vec<Field>, Vec<Vec<Value>>)> {
    let limit = memory.limit().map_or_else(|| "unlimited".to_string(), human);
    let used = human(memory.used());
    let nothing = human(0);
    let mut rows = Vec::new();
    for database in catalog.databases() {
        if database.internal() {
            continue;
        }
        rows.push(vec![
            text(database.name()),
            text(&nothing),
            Value::BigInt(0),
            Value::BigInt(0),
            Value::BigInt(0),
            Value::BigInt(0),
            text(&nothing),
            text(&used),
            text(&limit),
        ]);
    }
    Ok((database_size_fields(), rows))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use brew_catalog::{Catalog, QualifiedName, View};
    use brew_common::seam::{Determinism, Provenance, SeamId, StrategyRow};
    use brew_common::{Error, Field, LogicalType, Memory, Result, Session, Value};
    use brew_storage::engine::TableStorage;
    use brew_storage::memory_engine::MemoryTableStorage;
    use brew_storage::{MemoryTable, SystemTableContext, SystemTableProvider, TableResolver};

    use super::{SystemTables, query_rows, query_runtime_rows, text};

    #[derive(Debug, Default)]
    struct StubResolver {
        tables: BTreeMap<(String, String, String), MemoryTableStorage>,
    }

    impl StubResolver {
        fn insert(&mut self, name: &QualifiedName, storage: MemoryTableStorage) {
            self.tables.insert(
                (
                    name.catalog.to_ascii_lowercase(),
                    name.schema.to_ascii_lowercase(),
                    name.table.to_ascii_lowercase(),
                ),
                storage,
            );
        }
    }

    impl<'a> TableResolver<'a> for &'a StubResolver {
        fn resolve_table(
            &self,
            catalog: &str,
            schema: &str,
            table: &str,
        ) -> Result<&'a dyn TableStorage> {
            self.tables
                .get(&(
                    catalog.to_ascii_lowercase(),
                    schema.to_ascii_lowercase(),
                    table.to_ascii_lowercase(),
                ))
                .map(|storage| storage as &'a dyn TableStorage)
                .ok_or_else(|| Error::catalog(format!("Table with name {table} does not exist!")))
        }

        fn share(&self) -> Arc<dyn TableResolver<'a> + 'a> {
            Arc::new(*self)
        }
    }

    fn test_fixture() -> (Catalog, StubResolver) {
        let mut catalog = Catalog::new();
        let mut resolver = StubResolver::default();

        let t = QualifiedName::new("memory", "main", "t");
        let t_cols =
            vec![Field::new("x", LogicalType::Integer), Field::new("s", LogicalType::Varchar)];
        catalog.create_table(t.clone(), t_cols.clone()).expect("fresh table t");
        let mut t_mem = MemoryTable::new(vec![LogicalType::Integer, LogicalType::Varchar]);
        t_mem
            .append_rows(&[
                vec![Value::Integer(3), Value::Varchar("a".to_string())],
                vec![Value::Integer(1), Value::Null],
                vec![Value::Integer(2), Value::Varchar("c".to_string())],
                vec![Value::Integer(1), Value::Varchar("a".to_string())],
            ])
            .expect("four rows of t");
        resolver.insert(&t, MemoryTableStorage::from_table(t_cols, t_mem));

        let empty = QualifiedName::new("memory", "main", "empty");
        let empty_cols = vec![Field::new("x", LogicalType::Integer)];
        catalog.create_table(empty.clone(), empty_cols.clone()).expect("fresh table empty");
        resolver.insert(&empty, MemoryTableStorage::new(empty_cols));

        catalog
            .create_view(View::new(
                QualifiedName::new("memory", "main", "v"),
                "SELECT x, s FROM t".to_string(),
                "CREATE VIEW v AS SELECT x, s FROM t;".to_string(),
                Vec::new(),
                vec![Field::new("x", LogicalType::Integer), Field::new("s", LogicalType::Varchar)],
            ))
            .expect("fresh view v");

        (catalog, resolver)
    }

    fn project(fields: &[Field], rows: &[Vec<Value>], wanted: &[&str]) -> Vec<Vec<Value>> {
        let indices: Vec<usize> = wanted
            .iter()
            .map(|name| {
                fields
                    .iter()
                    .position(|f| f.name == *name)
                    .unwrap_or_else(|| panic!("missing column {name}"))
            })
            .collect();
        rows.iter().map(|row| indices.iter().map(|&idx| row[idx].clone()).collect()).collect()
    }

    fn run(name: &str, wanted: &[&str]) -> Vec<Vec<Value>> {
        let (catalog, resolver) = test_fixture();
        let session = Session::new();
        let memory = Memory::default();
        let context = SystemTableContext::new(&session, &memory);
        let resolver_ref = &resolver;
        let (fields, rows) = query_rows(&catalog, &resolver_ref, name, None, context)
            .expect("system table query succeeds")
            .expect("recognized system table");
        project(&fields, &rows, wanted)
    }

    #[test]
    fn duckdb_databases_lists_default_catalogs() {
        let rows =
            run("duckdb_databases", &["database_name", "path", "type", "readonly", "internal"]);
        assert_eq!(rows.len(), 3);
        assert_eq!(
            rows[0],
            vec![
                text("memory"),
                Value::Null,
                text("duckdb"),
                Value::Boolean(false),
                Value::Boolean(false),
            ]
        );
        assert_eq!(rows[1][0], text("system"));
        assert_eq!(rows[1][4], Value::Boolean(true));
        assert_eq!(rows[2][0], text("temp"));
        assert_eq!(rows[2][4], Value::Boolean(true));
    }

    #[test]
    fn duckdb_schemas_links_to_database_oids() {
        let databases = run("duckdb_databases", &["database_name", "database_oid"]);
        let schemas = run(
            "duckdb_schemas",
            &["oid", "database_name", "database_oid", "schema_name", "internal"],
        );
        assert_eq!(schemas.len(), 5);
        assert_eq!(schemas[0][1], text("memory"));
        assert_eq!(schemas[0][2], databases[0][1]);
        assert_eq!(schemas[0][3], text("main"));
        assert_eq!(schemas[0][4], Value::Boolean(true));
        for schema in &schemas[1..] {
            let db = databases
                .iter()
                .find(|row| row[1] == schema[2])
                .expect("every schema belongs to a reported database");
            assert_eq!(schema[1], db[0]);
        }
        assert_ne!(schemas[0][0], schemas[0][2]);
    }

    #[test]
    fn duckdb_tables_reports_column_and_row_counts() {
        let rows = run(
            "duckdb_tables",
            &["table_name", "column_count", "estimated_size", "index_count", "sql"],
        );
        let t = rows.iter().find(|row| row[0] == text("t")).expect("table t");
        assert_eq!(t[1], Value::BigInt(2));
        assert_eq!(t[2], Value::BigInt(4));
        assert_eq!(t[3], Value::BigInt(0));
        assert_eq!(t[4], text("CREATE TABLE t(x INTEGER, s VARCHAR);"));

        let empty = rows.iter().find(|row| row[0] == text("empty")).expect("table empty");
        assert_eq!(empty[2], Value::BigInt(0));
    }

    #[test]
    fn duckdb_views_reports_user_view_metadata() {
        let rows =
            run("duckdb_views", &["view_name", "column_count", "sql", "is_bound", "internal"]);
        let v = rows.iter().find(|row| row[0] == text("v")).expect("view v");
        assert_eq!(v[1], Value::BigInt(2));
        assert_eq!(v[2], text("CREATE VIEW v AS SELECT x, s FROM t;"));
        assert_eq!(v[3], Value::Boolean(true));
        assert_eq!(v[4], Value::Boolean(false));
    }

    #[test]
    fn duckdb_columns_lists_table_and_view_columns() {
        let rows = run(
            "duckdb_columns",
            &[
                "table_name",
                "column_name",
                "column_index",
                "is_nullable",
                "data_type",
                "data_type_id",
                "numeric_precision",
                "numeric_precision_radix",
            ],
        );
        let mut t_cols: Vec<&Vec<Value>> = rows.iter().filter(|row| row[0] == text("t")).collect();
        t_cols.sort_by_key(|row| match row[2] {
            Value::Integer(at) => at,
            _ => panic!("expected integer column_index"),
        });
        assert_eq!(t_cols.len(), 2);
        assert_eq!(t_cols[0][1], text("x"));
        assert_eq!(t_cols[0][2], Value::Integer(1));
        assert_eq!(t_cols[0][3], Value::Boolean(true));
        assert_eq!(t_cols[0][4], text("INTEGER"));
        assert_eq!(t_cols[0][5], Value::BigInt(13));
        assert_eq!(t_cols[0][6], Value::Integer(32));
        assert_eq!(t_cols[0][7], Value::Integer(2));
        assert_eq!(t_cols[1][1], text("s"));
        assert_eq!(t_cols[1][5], Value::BigInt(25));
        assert_eq!(t_cols[1][6], Value::Null);

        let v_cols: Vec<&Vec<Value>> = rows.iter().filter(|row| row[0] == text("v")).collect();
        assert_eq!(v_cols.len(), 2);
        assert_eq!(v_cols[0][1], text("x"));
        assert_eq!(v_cols[1][1], text("s"));
    }

    #[test]
    fn duckdb_types_reports_type_catalog_and_sizes() {
        let (catalog, _) = test_fixture();
        let rows = run("duckdb_types", &["type_name", "type_oid", "type_size", "type_category"]);
        assert_eq!(rows.len(), 99 * catalog.databases().len());
        assert!(rows[99..].iter().all(|row| row[1] == Value::Null));
        let first_db = &rows[..99];
        let carried = first_db.iter().filter(|row| row[1] != Value::Null).count();
        assert_eq!(carried, 37);
        let size = |name: &str| {
            first_db.iter().find(|row| row[0] == text(name)).map(|row| row[2].clone()).expect(name)
        };
        assert_eq!(size("bigint"), Value::BigInt(8));
        assert_eq!(size("varchar"), Value::BigInt(16));
        assert_eq!(size("decimal"), Value::Null);
    }

    #[test]
    fn duckdb_functions_lists_sorted_builtin_functions() {
        let rows = run("duckdb_functions", &["function_name", "function_type", "return_type"]);
        assert!(rows.len() > 100);
        let names: Vec<String> = rows
            .iter()
            .map(|row| match &row[0] {
                Value::Varchar(name) => name.clone(),
                other => panic!("expected function name, got {other:?}"),
            })
            .collect();
        let mut sorted = names.clone();
        sorted.sort();
        assert_eq!(names, sorted);
        for row in rows.iter().filter(|row| row[1] == text("table")) {
            assert_eq!(row[2], Value::Null);
        }
    }

    #[test]
    fn pragma_database_size_and_show_tables_work() {
        let size_rows = run("pragma_database_size", &["database_name", "memory_limit"]);
        assert_eq!(size_rows.len(), 1);
        assert_eq!(size_rows[0][0], text("memory"));
        assert_eq!(size_rows[0][1], text("unlimited"));

        let show_rows = run("pragma_show_tables", &["name"]);
        assert_eq!(show_rows, vec![vec![text("empty")], vec![text("t")], vec![text("v")]]);
    }

    #[test]
    fn unknown_table_returns_none_and_wrapper_implements_provider() {
        let (catalog, resolver) = test_fixture();
        let session = Session::new();
        let memory = Memory::default();
        let context = SystemTableContext::new(&session, &memory);
        let resolver_ref = &resolver;
        let provider = SystemTables::new(&catalog, &resolver_ref);

        assert!(
            provider
                .query_rows("not_a_system_table", None, context)
                .expect("unknown table should not error")
                .is_none()
        );
        let (fields, rows) = provider
            .query_rows("pragma_show_tables", None, context)
            .expect("provider query succeeds")
            .expect("pragma_show_tables is recognized");
        assert_eq!(fields.len(), 1);
        assert_eq!(rows.len(), 3);

        // Catalog-backed provider automatically falls through to runtime system tables.
        let (ver_fields, ver_rows) = provider
            .query_rows("pragma_version", None, context)
            .expect("pragma_version fallthrough succeeds")
            .expect("pragma_version is recognized");
        assert_eq!(ver_fields.len(), 3);
        assert_eq!(ver_rows.len(), 1);
    }

    #[test]
    fn runtime_keywords_and_settings_and_session_tables() {
        let mut session = Session::new();
        session.set("threads", "4");
        let memory = Memory::default();
        let context = SystemTableContext::new(&session, &memory);

        let (kw_fields, kw_rows) = query_runtime_rows("duckdb_keywords", None, context)
            .expect("duckdb_keywords succeeds")
            .expect("duckdb_keywords is recognized");
        assert_eq!(kw_fields.len(), 2);
        assert!(kw_rows.len() > 400);
        assert!(kw_rows.iter().any(|row| row[0] == text("select")));

        let (set_fields, set_rows) = query_runtime_rows("duckdb_settings", None, context)
            .expect("duckdb_settings succeeds")
            .expect("duckdb_settings is recognized");
        assert_eq!(set_fields.len(), 7);
        let threads =
            set_rows.iter().find(|row| row[0] == text("threads")).expect("threads setting");
        assert_eq!(threads[1], text("4"));
        assert_eq!(threads[6], text("4"));

        let (var_fields, var_rows) = query_runtime_rows("duckdb_variables", None, context)
            .expect("duckdb_variables succeeds")
            .expect("duckdb_variables is recognized");
        assert_eq!(var_fields.len(), 3);
        assert!(var_rows.is_empty());

        let (prep_fields, prep_rows) =
            query_runtime_rows("duckdb_prepared_statements", None, context)
                .expect("duckdb_prepared_statements succeeds")
                .expect("duckdb_prepared_statements is recognized");
        assert_eq!(prep_fields.len(), 4);
        assert!(prep_rows.is_empty());
    }

    #[test]
    fn runtime_optimizers_and_strategies_read_context() {
        let session = Session::new();
        let memory = Memory::default();
        let registered = [StrategyRow {
            seam: SeamId::ALL[0],
            name: "ref_impl",
            describe: "reference implementation",
            provenance: Provenance::Reference,
            determinism: Determinism::Exact,
            is_reference: true,
            is_default: true,
        }];
        let context = SystemTableContext::new(&session, &memory)
            .with_optimizers(&["filter_pushdown"])
            .with_strategies(&registered);

        let (opt_fields, opt_rows) = query_runtime_rows("duckdb_optimizers", None, context)
            .expect("duckdb_optimizers succeeds")
            .expect("duckdb_optimizers is recognized");
        assert_eq!(opt_fields.len(), 1);
        assert_eq!(opt_rows, vec![vec![text("filter_pushdown")]]);

        let (strat_fields, strat_rows) = query_runtime_rows("brew_strategies", None, context)
            .expect("brew_strategies succeeds")
            .expect("brew_strategies is recognized");
        assert_eq!(strat_fields.len(), 9);
        assert_eq!(strat_rows.len(), SeamId::ALL.len());
        assert_eq!(strat_rows[0][0], text(SeamId::ALL[0].name()));
        assert_eq!(strat_rows[0][3], text("ref_impl"));
        assert_eq!(strat_rows[0][7], Value::Boolean(true));
        assert_eq!(strat_rows[0][8], Value::Boolean(true));
        if SeamId::ALL.len() > 1 {
            assert_eq!(strat_rows[1][3], Value::Null);
        }
    }

    #[test]
    fn runtime_engine_info_metrics_device_card_and_unknown() {
        let session = Session::new();
        let memory = Memory::default();
        let context = SystemTableContext::new(&session, &memory);

        let (ver_fields, ver_rows) = query_runtime_rows("pragma_version", None, context)
            .expect("pragma_version succeeds")
            .expect("pragma_version is recognized");
        assert_eq!(ver_fields.len(), 3);
        assert_eq!(ver_rows.len(), 1);
        assert_eq!(ver_rows[0][0], text(&format!("v{}", env!("CARGO_PKG_VERSION"))));

        let (plat_fields, plat_rows) = query_runtime_rows("pragma_platform", None, context)
            .expect("pragma_platform succeeds")
            .expect("pragma_platform is recognized");
        assert_eq!(plat_fields.len(), 1);
        assert_eq!(plat_rows.len(), 1);

        let (ua_fields, ua_rows) = query_runtime_rows("pragma_user_agent", None, context)
            .expect("pragma_user_agent succeeds")
            .expect("pragma_user_agent is recognized");
        assert_eq!(ua_fields.len(), 1);
        assert_eq!(ua_rows.len(), 1);

        let (ext_fields, ext_rows) = query_runtime_rows("duckdb_extensions", None, context)
            .expect("duckdb_extensions succeeds")
            .expect("duckdb_extensions is recognized");
        assert_eq!(ext_fields.len(), 10);
        assert_eq!(ext_rows.len(), 31);

        let (_, dialect_rows) = query_runtime_rows("duckdb_dialects", None, context)
            .expect("duckdb_dialects succeeds")
            .expect("duckdb_dialects is recognized");
        assert_eq!(dialect_rows, vec![vec![text("duckdb")]]);

        let (_, grammar_rows) = query_runtime_rows("duckdb_grammar_extensions", None, context)
            .expect("duckdb_grammar_extensions succeeds")
            .expect("duckdb_grammar_extensions is recognized");
        assert!(grammar_rows.is_empty());

        let (wm_fields, _) = query_runtime_rows("brew_write_metrics", None, context)
            .expect("brew_write_metrics succeeds")
            .expect("brew_write_metrics is recognized");
        assert_eq!(wm_fields.len(), 13);

        let (sm_fields, _) = query_runtime_rows("brew_statement_metrics", None, context)
            .expect("brew_statement_metrics succeeds")
            .expect("brew_statement_metrics is recognized");
        assert!(!sm_fields.is_empty());

        let (cm_fields, cm_rows) = query_runtime_rows("brew_codec_metrics", None, context)
            .expect("brew_codec_metrics succeeds")
            .expect("brew_codec_metrics is recognized");
        assert_eq!(cm_fields.len(), 7);
        assert!(!cm_rows.is_empty());

        let err = query_runtime_rows("brew_device_card", None, context)
            .expect_err("brew_device_card without path must error");
        assert!(err.to_string().contains("brew_device_card() needs the path of a directory"));

        assert!(
            query_runtime_rows("not_a_runtime_table", None, context)
                .expect("unknown table should not error")
                .is_none()
        );
    }
}
