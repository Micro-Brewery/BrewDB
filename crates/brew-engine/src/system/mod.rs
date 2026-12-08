//! Catalog-backed virtual system metadata tables (`duckdb_*`, `pragma_*`, `brew_links`)
//! implementing [`brew_storage::SystemTableProvider`] and [`brew_exec_vectorized::TableResolver`].

pub(crate) mod entrynames;
pub(crate) mod functionnames;
pub(crate) mod links;
pub(crate) mod storagenames;
pub(crate) mod typenames;

use brew_catalog::{Catalog, QualifiedName};
use brew_common::{Error, Field, Memory, Result, Value, human};
use brew_functions::database_size_fields;
use brew_storage::engine::TableStorage;
use brew_storage::{SystemTableContext, SystemTableProvider};

/// Helper converting a string slice into a [`Value::Varchar`].
#[must_use]
pub(crate) fn text(value: &str) -> Value {
    Value::Varchar(value.to_owned())
}

/// Engine-owned catalog view bridging `brew-catalog::Catalog` into `brew-exec-vectorized` via
/// [`TableStorage`] and [`SystemTableProvider`], keeping `brew-exec-vectorized` completely free of
/// `brew-catalog`.
#[derive(Debug, Clone, Copy)]
pub struct EngineCatalog<'a>(pub &'a Catalog);

impl<'a> EngineCatalog<'a> {
    /// Wraps a catalog reference for vectorized execution.
    #[must_use]
    pub const fn new(catalog: &'a Catalog) -> Self {
        Self(catalog)
    }
}

impl SystemTableProvider for EngineCatalog<'_> {
    fn query_rows(
        &self,
        name: &str,
        arg: Option<&str>,
        context: SystemTableContext<'_>,
    ) -> Result<Option<(Vec<Field>, Vec<Vec<Value>>)>> {
        let rows = match name {
            "pragma_storage_info" => {
                let written = arg.ok_or_else(|| {
                    Error::internal("pragma_storage_info() requires a table name argument")
                })?;
                storagenames::storage_info(self.0, written)?
            }
            "brew_links" => links::links(context.session, self.0)?,
            "duckdb_types" => typenames::typenames(self.0)?,
            "duckdb_functions" => functionnames::functionnames(self.0)?,
            "duckdb_databases" => entrynames::databasenames(self.0)?,
            "duckdb_schemas" => entrynames::schemanames(self.0)?,
            "duckdb_tables" => entrynames::tablenames(self.0)?,
            "duckdb_views" => entrynames::viewnames(self.0)?,
            "duckdb_triggers" => entrynames::triggernames(self.0)?,
            "duckdb_sequences" => entrynames::sequencenames(self.0)?,
            "duckdb_indexes" => entrynames::indexnames(self.0)?,
            "duckdb_dependencies" => entrynames::dependencies(self.0)?,
            "duckdb_constraints" => entrynames::constraintnames(self.0)?,
            "duckdb_columns" => entrynames::columnnames(self.0)?,
            "pragma_database_size" => database_size(self.0, context.memory)?,
            "pragma_show_tables" => entrynames::showtables(self.0)?,
            "pragma_show_databases" => entrynames::showdatabases(self.0)?,
            "pragma_show_tables_expanded" => entrynames::showtablesexpanded(self.0)?,
            _ => return Ok(None),
        };
        Ok(Some(rows))
    }
}

impl<'a> brew_exec_vectorized::TableResolver<'a> for EngineCatalog<'a> {
    fn resolve_table(
        &self,
        catalog: &str,
        schema: &str,
        table: &str,
    ) -> Result<&'a dyn TableStorage> {
        self.0
            .table(&QualifiedName::new(catalog, schema, table))
            .map(|table| table as &'a dyn TableStorage)
    }

    fn system_tables(&self) -> Option<&dyn SystemTableProvider> {
        Some(self)
    }

    fn share(&self) -> std::sync::Arc<dyn brew_exec_vectorized::TableResolver<'a> + 'a> {
        std::sync::Arc::new(*self)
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
    use brew_catalog::{Catalog, QualifiedName, View};
    use brew_common::{Cancel, Field, LogicalType, Value};
    use brew_logical_planner::Plan;
    use brew_pipeline::Pool;

    use super::{EngineCatalog, text};

    fn test_catalog() -> Catalog {
        let mut catalog = Catalog::new();
        let t = QualifiedName::new("memory", "main", "t");
        catalog
            .create_table(
                t.clone(),
                vec![Field::new("x", LogicalType::Integer), Field::new("s", LogicalType::Varchar)],
            )
            .expect("a fresh table");
        catalog
            .table_mut(&t)
            .expect("the table just created")
            .rows_mut()
            .append_rows(&[
                vec![Value::Integer(3), Value::Varchar("a".to_string())],
                vec![Value::Integer(1), Value::Null],
                vec![Value::Integer(2), Value::Varchar("c".to_string())],
                vec![Value::Integer(1), Value::Varchar("a".to_string())],
            ])
            .expect("four rows of the table's own types");
        let empty = QualifiedName::new("memory", "main", "empty");
        catalog
            .create_table(empty, vec![Field::new("x", LogicalType::Integer)])
            .expect("a fresh table");
        catalog
            .create_view(View::new(
                QualifiedName::new("memory", "main", "v"),
                "SELECT x, s FROM t".to_string(),
                "CREATE VIEW v AS SELECT x, s FROM t;".to_string(),
                Vec::new(),
                vec![Field::new("x", LogicalType::Integer), Field::new("s", LogicalType::Varchar)],
            ))
            .expect("a fresh view");
        catalog
    }

    fn run(plan_text: &str) -> Vec<Vec<Value>> {
        let catalog = test_catalog();
        let plan = Plan::parse(plan_text).expect("a well formed plan");
        plan.validate().expect("the plan holds together");
        let query = brew_exec_vectorized::build(&plan, &EngineCatalog(&catalog))
            .expect("the query builds");
        let chunks = query.collect(&Cancel::new(), &Pool::default()).expect("the query runs");
        let mut rows = Vec::new();
        for chunk in &chunks {
            for row in 0..chunk.len() {
                rows.push(chunk.row(row).collect());
            }
        }
        rows
    }

    #[test]
    fn the_types_table_is_one_row_per_name_and_modifier_signature() {
        let rows =
            run("TableFunction duckdb_types args=[] #0 [type_name::VARCHAR, type_oid::BIGINT]");
        assert_eq!(rows.len(), 99 * test_catalog().databases().len());
        assert!(rows[99..].iter().all(|row| row[1] == Value::Null), "one database has the oids");
        let rows = &rows[..99];
        let mut names: Vec<&Value> = rows.iter().map(|row| &row[0]).collect();
        names.dedup();
        assert_eq!(names.len(), 79);
        let carried = rows.iter().filter(|row| row[1] != Value::Null).count();
        assert_eq!(carried, 37);
    }

    #[test]
    fn the_types_table_says_what_this_engine_stores_rather_than_what_the_pin_does() {
        let rows = run(
            "TableFunction duckdb_types args=[] #0 [type_name::VARCHAR, type_size::BIGINT, \
             type_category::VARCHAR]",
        );
        let rows = &rows[..99];
        let size = |name: &str| {
            rows.iter().find(|row| row[0] == text(name)).map(|row| row[1].clone()).expect(name)
        };
        assert_eq!(size("bigint"), Value::BigInt(8));
        assert_eq!(size("varchar"), Value::BigInt(16));
        assert_eq!(size("decimal"), Value::Null);
        assert_eq!(size("row"), Value::BigInt(0));
        let mut uncategorised: Vec<String> = rows
            .iter()
            .filter(|row| row[2] == Value::Null)
            .map(|row| match &row[0] {
                Value::Varchar(name) => name.clone(),
                other => panic!("a type name, not {other:?}"),
            })
            .collect();
        uncategorised.dedup();
        assert_eq!(
            uncategorised,
            [
                "bignum",
                "binary",
                "bit",
                "bitstring",
                "blob",
                "bytea",
                "enum",
                "guid",
                "null",
                "uuid",
                "varbinary",
                "varint"
            ]
        );
    }

    #[test]
    fn the_functions_table_is_one_row_per_name_and_argument_count() {
        let rows = run(
            "TableFunction duckdb_functions args=[] #0 [function_name::VARCHAR, \
             function_type::VARCHAR, return_type::VARCHAR]",
        );
        assert!(rows.len() > 100, "{} rows", rows.len());
        let name_of = |row: &Vec<Value>| match &row[0] {
            Value::Varchar(name) => name.clone(),
            other => panic!("a function name, not {other:?}"),
        };
        let names: Vec<String> = rows.iter().map(name_of).collect();
        let mut sorted = names.clone();
        sorted.sort();
        assert_eq!(names, sorted);
        for row in rows.iter().filter(|row| row[1] == text("table")) {
            assert_eq!(row[2], Value::Null, "{:?}", row[0]);
        }
        let mut kinds: Vec<String> = rows
            .iter()
            .map(|row| match &row[1] {
                Value::Varchar(kind) => kind.clone(),
                other => panic!("a function kind, not {other:?}"),
            })
            .collect();
        kinds.sort();
        kinds.dedup();
        assert_eq!(kinds, ["aggregate", "scalar", "table", "window"]);
    }

    #[test]
    fn the_functions_table_declares_a_promoted_argument_with_the_type_variable() {
        let rows = run(
            "TableFunction duckdb_functions args=[] #0 [function_name::VARCHAR, \
             parameter_types::VARCHAR[], return_type::VARCHAR, alias_of::VARCHAR]",
        );
        let plus: Vec<&Vec<Value>> = rows.iter().filter(|row| row[0] == text("+")).collect();
        assert_eq!(plus.len(), 2);
        let types = |values: &Value| match values {
            Value::List { values, .. } => values.clone(),
            other => panic!("a list of type names, not {other:?}"),
        };
        assert_eq!(types(&plus[1][1]), vec![text("T"), text("T")]);
        assert_eq!(plus[1][2], text("ANY"));
        let len = rows.iter().find(|row| row[0] == text("len")).expect("the alias for length");
        assert_eq!(len[3], text("length"));
        assert_eq!(types(&len[1]), vec![text("VARCHAR")]);
    }

    #[test]
    fn the_databases_table_is_the_catalogs_the_test_harness_built() {
        let rows = run(
            "TableFunction duckdb_databases args=[] #0 [database_name::VARCHAR, path::VARCHAR, \
             type::VARCHAR, readonly::BOOLEAN, internal::BOOLEAN]",
        );
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0][0], text("memory"));
        assert_eq!(rows[0][1], Value::Null);
        assert_eq!(rows[0][2], text("duckdb"));
        assert_eq!(rows[0][3], Value::Boolean(false));
        assert_eq!(rows[0][4], Value::Boolean(false));
        assert_eq!(rows[1][0], text("system"));
        assert_eq!(rows[1][4], Value::Boolean(true));
        assert_eq!(rows[2][0], text("temp"));
        assert_eq!(rows[2][4], Value::Boolean(true));
    }

    #[test]
    fn the_schemas_table_carries_the_oid_the_databases_table_gave_its_database() {
        let databases = run(
            "TableFunction duckdb_databases args=[] #0 [database_name::VARCHAR, database_oid::BIGINT]",
        );
        let schemas = run(
            "TableFunction duckdb_schemas args=[] #0 [oid::BIGINT, database_name::VARCHAR, \
             database_oid::BIGINT, schema_name::VARCHAR, internal::BOOLEAN]",
        );
        assert_eq!(schemas.len(), 5);
        assert_eq!(schemas[0][1], text("memory"));
        assert_eq!(schemas[0][2], databases[0][1]);
        assert_eq!(schemas[0][3], text("main"));
        assert_eq!(schemas[0][4], Value::Boolean(true));
        for schema in &schemas[1..] {
            let database = databases
                .iter()
                .find(|row| row[1] == schema[2])
                .expect("every schema is in a database the other table reports");
            assert!(schema[1] == database[0], "{:?} against {:?}", schema[1], database[0]);
        }
        assert_ne!(schemas[0][0], schemas[0][2]);
    }

    #[test]
    fn the_tables_table_counts_the_columns_and_the_rows_of_what_was_created() {
        let rows = run(
            "TableFunction duckdb_tables args=[] #0 [table_name::VARCHAR, column_count::BIGINT, \
             estimated_size::BIGINT, index_count::BIGINT, sql::VARCHAR]",
        );
        let t = rows.iter().find(|row| row[0] == text("t")).expect("the table the harness built");
        assert_eq!(t[1], Value::BigInt(2));
        assert_eq!(t[2], Value::BigInt(4));
        assert_eq!(t[3], Value::BigInt(0));
        assert_eq!(t[4], text("CREATE TABLE t(x INTEGER, s VARCHAR);"));
        let empty = rows.iter().find(|row| row[0] == text("empty")).expect("the empty table");
        assert_eq!(empty[2], Value::BigInt(0));
    }

    #[test]
    fn a_view_lists_the_columns_the_binder_last_wrote_down_for_it() {
        let rows = run(
            "TableFunction duckdb_columns args=[] #0 [table_name::VARCHAR, table_oid::BIGINT, \
             column_name::VARCHAR, column_index::INTEGER, is_nullable::BOOLEAN, data_type::VARCHAR, \
             column_default::VARCHAR]",
        );
        let own: Vec<&Vec<Value>> = rows.iter().filter(|row| row[0] == text("v")).collect();
        assert_eq!(own.len(), 2, "the view has two columns");
        assert_eq!(own[0][2], text("x"));
        assert_eq!(own[0][3], Value::Integer(1));
        assert_eq!(own[0][4], Value::Boolean(true));
        assert_eq!(own[0][5], text("INTEGER"));
        assert_eq!(own[0][6], Value::Null);
        assert_eq!(own[1][2], text("s"));
        assert_eq!(own[1][3], Value::Integer(2));
        let oid = test_catalog()
            .view(&QualifiedName::new("memory", "main", "v"))
            .expect("the view the harness built")
            .oid();
        assert_eq!(own[0][1], Value::BigInt(oid));
        assert_eq!(own[1][1], Value::BigInt(oid));
        let table = rows.iter().find(|row| row[0] == text("t")).expect("the table");
        assert_ne!(own[0][1], table[1]);
    }

    #[test]
    fn the_columns_table_numbers_from_one_and_reports_bits_as_the_precision() {
        let rows = run(
            "TableFunction duckdb_columns args=[] #0 [table_name::VARCHAR, column_name::VARCHAR, \
             column_index::INTEGER, is_nullable::BOOLEAN, data_type::VARCHAR, data_type_id::BIGINT, \
             numeric_precision::INTEGER, numeric_precision_radix::INTEGER]",
        );
        let mut own: Vec<&Vec<Value>> = rows.iter().filter(|row| row[0] == text("t")).collect();
        own.sort_by_key(|row| match row[2] {
            Value::Integer(at) => at,
            _ => panic!("a column index"),
        });
        assert_eq!(own.len(), 2);
        assert_eq!(own[0][1], text("x"));
        assert_eq!(own[0][2], Value::Integer(1));
        assert_eq!(own[0][3], Value::Boolean(true));
        assert_eq!(own[0][4], text("INTEGER"));
        assert_eq!(own[0][5], Value::BigInt(13));
        assert_eq!(own[0][6], Value::Integer(32));
        assert_eq!(own[0][7], Value::Integer(2));
        assert_eq!(own[1][1], text("s"));
        assert_eq!(own[1][5], Value::BigInt(25));
        assert_eq!(own[1][6], Value::Null);
    }
}
