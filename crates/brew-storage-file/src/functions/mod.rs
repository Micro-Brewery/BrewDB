//! File declarations bind to immutable relations. Each execution opens a new scanner.
pub(crate) mod bind;
mod metadata;

use crate::scan::FileTableStorage;
use brew_common::{Error, Field, LogicalType, Result, SessionTimeZone, Value};
mod declaration;
use brew_functions::registry::FunctionRegistry;
use brew_functions::table::{
    NamedParameter, ReadBindArgs, TableFunction, TableFunctionArgs, TableFunctionBindData,
};
use brew_functions::table::{ResolvedTable, TableDeclaration};
use brew_storage::engine::TableStorage;
use brew_storage::table_scanner::{ScanRequest, TableScanner, TableStatistics};
use declaration::{FileDefinition, FileKind};
use std::sync::Arc;

#[derive(Debug)]
struct Reader(FileDefinition);

impl Reader {
    fn storage(
        &self,
        args: &TableFunctionArgs,
        sql: Option<&ReadBindArgs<'_>>,
    ) -> Result<Arc<FileTableStorage>> {
        let mut named = sql.map_or_else(Vec::new, |sql| sql.options.to_vec());
        for (name, value) in &args.named {
            let parameter = NamedParameter::lookup(self.0.declaration(), self.name(), name)?;
            let normalized = bind::normalize(
                self.0,
                parameter,
                value.clone(),
                &value.logical_type(),
                false,
                &mut LogicalType::parse,
            )?;
            named.push((parameter.name, normalized));
        }
        if sql.is_none() {
            let types = args.positional.iter().map(Value::logical_type).collect::<Vec<_>>();
            self.0.resolve(self.name(), &types)?;
        }
        let [argument] = args.positional.as_slice() else {
            return Err(Error::binder("file reader requires one path argument"));
        };
        let mut read = |text: &str| match sql.and_then(|s| s.catalog) {
            Some(catalog) => catalog.read_type(text),
            None => LogicalType::parse(text),
        };
        let target = sql.and_then(|s| s.target).map(<[Field]>::to_vec);
        let binding =
            bind::FileBinding::prepare(self.0, argument.clone(), named, target, &mut read)?;
        let mut outline = None;
        if let Some(sql) = sql
            && let Some((paths @ [path], binary)) = binding.mirror_input()
        {
            if let Some(fields) =
                sql.catalog.and_then(|catalog| catalog.mirror_schema(paths, binary))
            {
                return Ok(Arc::new(FileTableStorage::bind(
                    bind::format_for(self.0),
                    self.0.name(),
                    None,
                    paths.to_vec(),
                    fields.to_vec(),
                    sql.options,
                )?));
            }
            if sql.outlined {
                let candidate = brew_formats::file::PARQUET.parquet_outline(path)?;
                if candidate.rows.is_known() {
                    outline = Some(candidate);
                }
            }
        }
        Ok(Arc::new(binding.finish(outline, &mut read)?))
    }
}

#[derive(Debug)]
struct BoundFile(Arc<FileTableStorage>);
impl TableFunctionBindData for BoundFile {
    fn schema(&self) -> &[Field] {
        self.0.schema()
    }
    fn storage(&self) -> Option<Arc<dyn TableStorage>> {
        Some(self.0.clone())
    }
    fn statistics(&self) -> Option<&dyn TableStatistics> {
        Some(self.0.as_ref())
    }
}

impl TableFunction for Reader {
    fn resolve_sql(&self, spelled: &str, arguments: &[LogicalType]) -> Result<ResolvedTable> {
        self.0.resolve(spelled, arguments)
    }
    fn declaration(&self) -> Option<TableDeclaration> {
        Some(self.0.declaration())
    }

    fn name(&self) -> &str {
        self.0.name()
    }
    fn aliases(&self) -> &[&str] {
        self.0.aliases
    }
    fn format_keys(&self) -> &[&str] {
        self.0.formats
    }
    fn bind_write(
        &self,
        args: &brew_functions::table::WriteBindArgs<'_>,
    ) -> Result<Arc<dyn TableStorage>> {
        crate::write::bind_write(self.format_keys(), args)
    }

    fn description(&self) -> &str {
        match self.0.kind {
            FileKind::Parquet => "Read one or more Parquet files",
            FileKind::Csv => "Read one or more CSV files",
            _ => "Read JSON documents from files",
        }
    }
    fn supports_filter_pushdown(&self) -> bool {
        self.0.kind == FileKind::Parquet
    }
    fn supports_projection_pushdown(&self) -> bool {
        true
    }
    fn normalize_option(
        &self,
        parameter: NamedParameter,
        value: Value,
        given: &LogicalType,
        copy: bool,
        read: &mut dyn FnMut(&str) -> Result<LogicalType>,
    ) -> Result<Value> {
        bind::normalize(self.0, parameter, value, given, copy, read)
    }
    fn bind(&self, args: &TableFunctionArgs) -> Result<Arc<dyn TableFunctionBindData>> {
        Ok(Arc::new(BoundFile(self.storage(args, None)?)))
    }
    fn bind_read(self: Arc<Self>, args: &ReadBindArgs<'_>) -> Result<Arc<dyn TableStorage>> {
        Ok(self.storage(args.arguments, Some(args))?)
    }
    fn restore_read(
        self: Arc<Self>,
        args: &[Value],
        fields: &[Field],
        settings: &[(&str, Value)],
        _zone: SessionTimeZone,
    ) -> Result<Arc<dyn TableStorage>> {
        let paths = args
            .iter()
            .map(|value| match value {
                Value::Varchar(path) => Ok(path.clone()),
                _ => Err(Error::internal("file plan requires string paths")),
            })
            .collect::<Result<_>>()?;
        Ok(Arc::new(FileTableStorage::bind(
            bind::format_for(self.0),
            self.0.name(),
            self.0.json(),
            paths,
            fields.to_vec(),
            settings,
        )?))
    }
    fn create_scanner(
        &self,
        data: &Arc<dyn TableFunctionBindData>,
        request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        let bound = data
            .downcast_ref::<BoundFile>()
            .filter(|b| b.0.table_name() == self.name())
            .ok_or_else(|| Error::internal("mismatched file binding"))?;
        Ok(Arc::new(bound.0.scan(request, None)?))
    }
}

/// Register SQL readers and the default implementation of each file format.
///
/// # Errors
/// Returns an error on conflicting declarations.
pub fn register_builtins(registry: &mut FunctionRegistry) -> Result<()> {
    for &function in declaration::READERS {
        registry.register_table_definition(Arc::new(Reader(function)))?;
    }
    for &function in declaration::METADATA {
        registry.register_table_definition(Arc::new(metadata::FileMetadataFunction(function)))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use brew_storage::table_scanner::{PartitionScanner, ScanHints, ScanStatus};
    use brew_vector::Chunk;
    use std::collections::BTreeMap;
    use std::fs::File;
    use std::sync::atomic::{AtomicU64, Ordering};

    use brew_vector::Vector;
    use brew_vector::compress::Codec;

    use super::*;
    use brew_formats::ParquetTableScanner;
    use brew_formats::parquet::Writer as ParquetWriter;

    fn reader(name: &str) -> Reader {
        Reader(*declaration::READERS.iter().find(|r| r.name == name).unwrap())
    }
    fn temp_path(suffix: &str) -> std::path::PathBuf {
        let mut p = std::env::temp_dir();
        let pid = std::process::id();
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        p.push(format!("brew_formats_adapter_{pid}_{n}_{suffix}"));
        p
    }

    #[test]
    fn registers_builtin_formats() {
        let mut registry = FunctionRegistry::default();
        register_builtins(&mut registry).unwrap();
        let view = registry.view();
        let tables = view.tables();
        assert!(tables.get("read_parquet").is_some());
        assert!(tables.get("parquet_scan").is_some());
        assert!(tables.get("read_csv").is_some());
        assert!(tables.get("read_csv_auto").is_some());
        let snapshot = tables.clone();
        assert!(snapshot.contains("parquet_scan"));
        assert!(snapshot.contains("read_csv_auto"));
    }

    #[test]
    fn registered_json_reopens_projected_fields() -> Result<()> {
        let path = temp_path("rows.json");
        std::fs::write(&path, "{ \"id\": 1, \"v\": 7 }\n{ \"id\": 2, \"v\": 8 }\n")
            .map_err(|e| Error::io(e.to_string()))?;
        let mut registry = FunctionRegistry::default();
        register_builtins(&mut registry)?;
        let view = registry.view();
        let tables = view.tables();
        let reader = tables.get("read_ndjson_auto").unwrap();
        let bound = reader.bind(&TableFunctionArgs {
            positional: vec![Value::Varchar(path.to_string_lossy().into_owned())],
            named: BTreeMap::new(),
        })?;
        assert!(bound.storage().unwrap().as_any().is::<FileTableStorage>());
        for _ in 0..2 {
            let request = ScanRequest { columns: vec![1], ..Default::default() };
            let scanner = reader.create_scanner(&bound, &request)?;
            assert_eq!(scanner.schema()[0].name, "v");
            let mut cursor = scanner.init_local()?;
            let mut chunk = Chunk::empty(&[]);
            assert_eq!(cursor.next_chunk(&mut chunk)?, ScanStatus::HaveMore);
            assert_eq!(chunk.len(), 2);
            assert_eq!(chunk.value_at(1, 0), Value::BigInt(8));
            assert_eq!(cursor.next_chunk(&mut chunk)?, ScanStatus::Finished);
        }
        let _ = std::fs::remove_file(path);
        Ok(())
    }

    #[test]
    fn parquet_projection_distinguishes_same_named_physical_columns() -> Result<()> {
        let path = temp_path("duplicate.parquet");
        let schema = vec![Field::new("x", LogicalType::BigInt); 2];
        let chunk = Chunk::new(vec![
            Vector::from_values(LogicalType::BigInt, &[Value::BigInt(10)])?,
            Vector::from_values(LogicalType::BigInt, &[Value::BigInt(20)])?,
        ])?;
        let file = File::create(&path).map_err(|e| Error::io(e.to_string()))?;
        let mut writer = ParquetWriter::new(file, &schema, Codec::Snappy, "brewdb")?;
        writer.write_group(&[chunk])?;
        writer.finish()?;

        let paths = vec![path.to_string_lossy().into_owned()];
        for columns in [vec![0], vec![1], vec![0, 1], vec![1, 0], vec![1, 1]] {
            let request = ScanRequest { columns, ..Default::default() };
            let scanner = ParquetTableScanner::open(&paths, &schema, &request)?;
            let mut out = Chunk::empty(&[]);
            assert_eq!(scanner.init_local()?.next_chunk(&mut out)?, ScanStatus::HaveMore);
            for (at, &id) in request.columns.iter().enumerate() {
                assert_eq!(out.value_at(0, at), Value::BigInt([10, 20][id]));
            }
        }

        let files = FileTableStorage::bind(
            &brew_formats::file::PARQUET,
            "read_parquet",
            None,
            paths,
            schema,
            &[("union_by_name", Value::Boolean(true))],
        )?;
        let error = files.scan(&ScanRequest::default(), None).unwrap_err();
        assert!(error.message().contains("ambiguous"));
        let _ = std::fs::remove_file(path);
        Ok(())
    }

    #[test]
    fn missing_later_file_yields_one_terminal_error_partition() -> Result<()> {
        let good =
            concat!(env!("CARGO_MANIFEST_DIR"), "/../brew-formats/testdata/parquet/mixed.parquet");
        let missing = temp_path("missing.parquet").to_string_lossy().into_owned();
        let files = FileTableStorage::bind(
            &brew_formats::file::PARQUET,
            "read_parquet",
            None,
            vec![good.into(), missing.clone(), good.into()],
            vec![],
            &[],
        )?;
        let scanner = files.scan(&ScanRequest { count_only: true, ..Default::default() }, None)?;
        let (first, _) = scanner.partition().unwrap();
        let (error, _) =
            std::iter::from_fn(|| scanner.partition()).find(|&(_, count)| count == 0).unwrap();
        assert_eq!(scanner.partition(), None);
        let mut out = Chunk::empty(&[]);
        assert_eq!(scanner.read_partition(first, &mut out)?, ScanStatus::HaveMore);
        assert!(scanner.read_partition(error, &mut out).unwrap_err().message().contains(&missing));
        assert_eq!(scanner.partition(), None);
        Ok(())
    }

    #[test]
    fn parquet_table_function_round_trip() -> Result<()> {
        let path = temp_path("roundtrip.parquet");

        let schema =
            vec![Field::new("id", LogicalType::BigInt), Field::new("name", LogicalType::Varchar)];
        let chunk = Chunk::new(vec![
            Vector::from_values(
                LogicalType::BigInt,
                &[Value::BigInt(10), Value::BigInt(20), Value::BigInt(30)],
            )?,
            Vector::from_values(
                LogicalType::Varchar,
                &[Value::Varchar("alpha".into()), Value::Null, Value::Varchar("gamma".into())],
            )?,
        ])?;

        let file = File::create(&path).map_err(|e| Error::io(e.to_string()))?;
        let mut writer = ParquetWriter::new(file, &schema, Codec::Snappy, "brewdb")?;
        writer.write_group(&[chunk])?;
        writer.finish()?;

        let args = TableFunctionArgs {
            positional: vec![Value::Varchar(path.to_string_lossy().into_owned())],
            named: BTreeMap::new(),
        };
        let bound = reader("read_parquet").bind(&args)?;
        assert_eq!(bound.schema().len(), 2);
        assert_eq!(
            bound.statistics().and_then(|s| s.row_count()).and_then(|s| s.value().copied()),
            Some(3)
        );

        use brew_common::bounds::{Bound, Op, Test};
        let req = ScanRequest {
            columns: vec![1, 0],
            filters: vec![Test { column: 0, op: Op::Greater, value: Bound::Int(1000) }],
            ..Default::default()
        };
        let scanner = reader("read_parquet").create_scanner(&bound, &req)?;
        assert_eq!(
            reader("read_parquet").filter_pushdown(&req.filters[0]),
            brew_storage::table_scanner::FilterPushdown::Inexact
        );
        let mut out = Chunk::empty(&[]);
        assert_eq!(scanner.init_local()?.next_chunk(&mut out)?, ScanStatus::Finished);
        let req = ScanRequest { count_only: true, ..Default::default() };
        let scanner = reader("read_parquet").create_scanner(&bound, &req)?;
        assert!(scanner.schema().is_empty());
        assert_eq!(scanner.init_local()?.next_chunk(&mut out)?, ScanStatus::HaveMore);
        assert_eq!(out.len(), 3);

        let req = ScanRequest { columns: vec![1, 0], limit: Some(2), ..ScanRequest::default() };
        let source = reader("read_parquet").create_scanner(&bound, &req)?;
        assert_eq!(source.schema()[0].name, "name");
        assert_eq!(source.schema()[1].name, "id");

        let plan = source.prepare(&ScanHints { max_threads: 2, ..ScanHints::default() })?;
        assert_eq!(plan.estimated_rows, Some(2));
        let mut cursor = source.init_local()?;
        let mut out = Chunk::empty(&[]);
        let mut rows = Vec::new();
        while cursor.next_chunk(&mut out)? == ScanStatus::HaveMore {
            for r in 0..out.len() {
                rows.push((out.value_at(r, 0), out.value_at(r, 1)));
            }
        }
        assert_eq!(
            rows,
            vec![
                (Value::Varchar("alpha".into()), Value::BigInt(10)),
                (Value::Null, Value::BigInt(20)),
            ]
        );

        let _ = std::fs::remove_file(&path);
        Ok(())
    }

    #[test]
    fn csv_table_function_round_trip() -> Result<()> {
        let path = temp_path("roundtrip.csv");
        // Projecting a real column with the virtual ordinal's name must preserve its data.
        std::fs::write(&path, "id;file_row_number\n1;\"hello;world\"\n2;ok\n")
            .map_err(|e| Error::io(e.to_string()))?;

        let mut named = BTreeMap::new();
        named.insert("delim".into(), Value::Varchar(";".into()));
        named.insert("header".into(), Value::Boolean(true));
        let args = TableFunctionArgs {
            positional: vec![Value::Varchar(path.to_string_lossy().into_owned())],
            named,
        };
        let bound = reader("read_csv").bind(&args)?;
        assert_eq!(bound.schema().len(), 2);

        let req = ScanRequest { columns: vec![1], ..ScanRequest::default() };
        let source = reader("read_csv").create_scanner(&bound, &req)?;
        source.prepare(&ScanHints::default())?;
        let mut cursor = source.init_local()?;
        let mut out = Chunk::empty(&[]);
        let mut notes = Vec::new();
        while cursor.next_chunk(&mut out)? == ScanStatus::HaveMore {
            for r in 0..out.len() {
                notes.push(out.value_at(r, 0));
            }
        }
        assert_eq!(notes, vec![Value::Varchar("hello;world".into()), Value::Varchar("ok".into())]);

        let _ = std::fs::remove_file(&path);
        Ok(())
    }
}
