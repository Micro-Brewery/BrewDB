//! SQL and direct table-function callers use the same file storage and work queue.
use crate::csv::Given;
use crate::file::{DefaultFormatInspector, parquet_footers};
use brew_common::{Error, Field, LogicalType, Result, Stat, Value};
use brew_functions::file_bind::FileBinding;
use brew_functions::file_scan::{FileTableScanner, FileTableStorage};
use brew_functions::table::NamedParameter;
use brew_functions::table_function::{
    TableFunction, TableFunctionArgs, TableFunctionBindData, TableFunctionRegistry,
};
use brew_storage::engine::TableStorage;
use brew_storage::table_scanner::{
    LocalScanCursor, MorselPlan, ScanCapabilities, ScanHints, ScanRequest, TableScanner,
    TableStatistics,
};
use std::sync::Arc;

fn bind_reader(
    function: brew_functions::TableFunction,
    args: &TableFunctionArgs,
) -> Result<Arc<FileTableStorage>> {
    let inspector = &DefaultFormatInspector;
    let mut named = Vec::with_capacity(args.named.len());
    for (name, value) in &args.named {
        let parameter = NamedParameter::lookup(function, function.name(), name)?;
        let value = parameter.normalize(
            inspector,
            value.clone(),
            &value.logical_type(),
            false,
            &mut LogicalType::parse,
        )?;
        named.push((parameter.name, value));
    }
    let types = args.positional.iter().map(Value::logical_type).collect::<Vec<_>>();
    function.resolve(function.name(), &types)?;
    let [argument] = args.positional.as_slice() else {
        return Err(Error::internal("resolved file reader requires one argument"));
    };
    let binding = FileBinding::prepare(
        inspector,
        function,
        argument.clone(),
        named,
        None,
        &mut LogicalType::parse,
    )?;
    let (storage, _) = binding.finish(None, &mut LogicalType::parse)?;
    Ok(Arc::new(storage))
}

// Bind data retains the immutable relation, never a reader or a work queue.
macro_rules! file_binding {
    ($binding:ident) => {
        #[derive(Debug)]
        pub struct $binding(Arc<FileTableStorage>);

        impl $binding {
            /// Paths expanded by this invocation.
            #[must_use]
            pub fn paths(&self) -> &[String] {
                self.0.paths()
            }
        }

        impl TableFunctionBindData for $binding {
            fn schema(&self) -> &[Field] {
                self.0.schema()
            }
            fn storage(&self) -> Option<Arc<dyn TableStorage>> {
                Some(self.0.clone())
            }
            fn statistics(&self) -> Option<&dyn TableStatistics> {
                Some(self.0.statistics())
            }
        }
    };
}

file_binding!(ParquetBindData);
file_binding!(CsvBindData);
file_binding!(JsonBindData);

// Compatibility constructors retain the public standalone API. They delegate all
// work distribution, decoding, projection and pruning to the SQL scanner.
macro_rules! file_scanner {
    ($scanner:ident, $name:literal) => {
        #[derive(Debug)]
        pub struct $scanner(FileTableScanner);

        impl TableScanner for $scanner {
            fn name(&self) -> &'static str {
                $name
            }
            fn schema(&self) -> &[Field] {
                self.0.schema()
            }
            fn capabilities(&self) -> ScanCapabilities {
                ScanCapabilities { limit_pushdown: true, ..self.0.capabilities() }
            }
            fn prepare(&self, hints: &ScanHints) -> Result<MorselPlan> {
                self.0.prepare(hints)
            }
            fn init_local(&self) -> Result<Box<dyn LocalScanCursor>> {
                self.0.init_local()
            }
        }
    };
}

file_scanner!(ParquetTableScanner, "parquet_scan");
file_scanner!(CsvTableScanner, "csv_scan");

impl ParquetTableScanner {
    /// # Errors
    /// Reports an unreadable footer or invalid projection.
    pub fn open(paths: &[String], schema: &[Field], request: &ScanRequest) -> Result<Self> {
        let rows = parquet_footers(paths)?.rows;
        Self::from_binding(paths, schema, rows, request)
    }

    fn from_binding(
        paths: &[String],
        schema: &[Field],
        rows: Stat<u64>,
        request: &ScanRequest,
    ) -> Result<Self> {
        let mut storage = FileTableStorage::bind(
            &DefaultFormatInspector,
            brew_functions::TableFunction::ReadParquet,
            paths.to_vec(),
            schema.to_vec(),
            &[],
        )?;
        storage.rows = rows;
        storage.scan(request, None).map(Self)
    }
}

impl CsvTableScanner {
    /// # Errors
    /// Reports an unreadable CSV or invalid projection.
    pub fn new(
        paths: Vec<String>,
        given: Given,
        schema: &[Field],
        request: &ScanRequest,
    ) -> Result<Self> {
        FileTableStorage::csv(&DefaultFormatInspector, paths, schema.to_vec(), given)?
            .scan(request, None)
            .map(Self)
    }
}

/// Built-in Parquet scan table function (`read_parquet`).
#[derive(Debug, Default, Clone, Copy)]
pub struct ParquetTableFunction;

impl TableFunction for ParquetTableFunction {
    fn name(&self) -> &str {
        "read_parquet"
    }

    fn aliases(&self) -> &[&str] {
        brew_functions::TableFunction::ReadParquet.aliases()
    }

    fn description(&self) -> &str {
        "Read one or more Parquet files"
    }

    fn supports_filter_pushdown(&self) -> bool {
        // Footer statistics can exclude groups. A residual still checks individual rows.
        true
    }

    fn supports_projection_pushdown(&self) -> bool {
        true
    }

    fn bind(&self, args: &TableFunctionArgs) -> Result<Arc<dyn TableFunctionBindData>> {
        Ok(Arc::new(ParquetBindData(bind_reader(
            brew_functions::TableFunction::ReadParquet,
            args,
        )?)))
    }

    fn create_scan(
        &self,
        bind_data: &Arc<dyn TableFunctionBindData>,
        request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        let bound = bind_data.downcast_ref::<ParquetBindData>().ok_or_else(|| {
            Error::internal("read_parquet received mismatched TableFunctionBindData")
        })?;
        Ok(Arc::new(ParquetTableScanner(bound.0.scan(request, None)?)))
    }
}

/// Built-in CSV scan table function (`read_csv`).
#[derive(Debug, Default, Clone, Copy)]
pub struct CsvTableFunction;

impl TableFunction for CsvTableFunction {
    fn name(&self) -> &str {
        "read_csv"
    }

    fn aliases(&self) -> &[&str] {
        brew_functions::TableFunction::ReadCsv.aliases()
    }

    fn description(&self) -> &str {
        "Read one or more CSV files"
    }

    fn supports_projection_pushdown(&self) -> bool {
        true
    }

    fn bind(&self, args: &TableFunctionArgs) -> Result<Arc<dyn TableFunctionBindData>> {
        Ok(Arc::new(CsvBindData(bind_reader(brew_functions::TableFunction::ReadCsv, args)?)))
    }

    fn create_scan(
        &self,
        bind_data: &Arc<dyn TableFunctionBindData>,
        request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        let bound = bind_data
            .downcast_ref::<CsvBindData>()
            .ok_or_else(|| Error::internal("read_csv received mismatched TableFunctionBindData"))?;
        Ok(Arc::new(CsvTableScanner(bound.0.scan(request, None)?)))
    }
}

#[derive(Debug)]
struct JsonTableFunction(brew_functions::TableFunction);

impl TableFunction for JsonTableFunction {
    fn name(&self) -> &str {
        self.0.name()
    }

    fn aliases(&self) -> &[&str] {
        self.0.aliases()
    }

    fn description(&self) -> &str {
        "Read JSON documents from files"
    }

    fn supports_projection_pushdown(&self) -> bool {
        true
    }

    fn bind(&self, args: &TableFunctionArgs) -> Result<Arc<dyn TableFunctionBindData>> {
        Ok(Arc::new(JsonBindData(bind_reader(self.0, args)?)))
    }

    fn create_scan(
        &self,
        bind_data: &Arc<dyn TableFunctionBindData>,
        request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        let bound = bind_data
            .downcast_ref::<JsonBindData>()
            .ok_or_else(|| Error::internal("expected JSON binding"))?;
        Ok(Arc::new(bound.0.scan(request, None)?))
    }
}

/// Registers built-in external format table functions into the engine registry.
///
/// # Errors
/// Returns a registration error on a conflicting file reader.
pub fn register_builtins(table_functions: &TableFunctionRegistry) -> Result<()> {
    table_functions.register(Arc::new(ParquetTableFunction))?;
    table_functions.register(Arc::new(CsvTableFunction))?;
    for function in brew_functions::TableFunction::metadata_readers() {
        table_functions.register(Arc::new(brew_functions::file_metadata::FileMetadataFunction(
            function,
            &DefaultFormatInspector,
        )))?;
    }
    for reader in brew_functions::TableFunction::json_readers() {
        table_functions.register(Arc::new(JsonTableFunction(reader)))?;
    }
    Ok(())
}

pub use self::{CsvTableScanner as CsvDataSource, ParquetTableScanner as ParquetDataSource};

#[cfg(test)]
mod tests {
    use brew_storage::table_scanner::ScanStatus;
    use brew_vector::Chunk;
    use std::collections::BTreeMap;
    use std::fs::File;
    use std::sync::atomic::{AtomicU64, Ordering};

    use brew_vector::Vector;
    use brew_vector::compress::Codec;

    use super::*;
    use crate::parquet::Writer as ParquetWriter;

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
        let tables = TableFunctionRegistry::new();
        register_builtins(&tables).unwrap();
        assert!(tables.get("read_parquet").is_some());
        assert!(tables.get("parquet_scan").is_some());
        assert!(tables.get("read_csv").is_some());
        assert!(tables.get("read_csv_auto").is_some());
        let snapshot = tables.snapshot();
        assert!(snapshot.contains("parquet_scan"));
        assert!(snapshot.contains("read_csv_auto"));
    }

    #[test]
    fn registered_json_reopens_projected_fields() -> Result<()> {
        let path = temp_path("rows.json");
        std::fs::write(&path, "{ \"id\": 1, \"v\": 7 }\n{ \"id\": 2, \"v\": 8 }\n")
            .map_err(|e| Error::io(e.to_string()))?;
        let tables = TableFunctionRegistry::new();
        register_builtins(&tables)?;
        let reader = tables.get("read_ndjson_auto").unwrap();
        let bound = reader.bind(&TableFunctionArgs {
            positional: vec![Value::Varchar(path.to_string_lossy().into_owned())],
            named: BTreeMap::new(),
        })?;
        assert!(bound.storage().unwrap().as_any().is::<FileTableStorage>());
        for _ in 0..2 {
            let request = ScanRequest { columns: vec![1], ..Default::default() };
            let scanner = reader.create_scan(&bound, &request)?;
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
            &DefaultFormatInspector,
            brew_functions::TableFunction::ReadParquet,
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
        let good = concat!(env!("CARGO_MANIFEST_DIR"), "/testdata/parquet/mixed.parquet");
        let missing = temp_path("missing.parquet").to_string_lossy().into_owned();
        let files = FileTableStorage::bind(
            &DefaultFormatInspector,
            brew_functions::TableFunction::ReadParquet,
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
        let bound = ParquetTableFunction.bind(&args)?;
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
        let scanner = ParquetTableFunction.create_scan(&bound, &req)?;
        assert_eq!(
            ParquetTableFunction.filter_pushdown(&req.filters[0]),
            brew_storage::table_scanner::FilterPushdown::Inexact
        );
        let mut out = Chunk::empty(&[]);
        assert_eq!(scanner.init_local()?.next_chunk(&mut out)?, ScanStatus::Finished);
        let req = ScanRequest { count_only: true, ..Default::default() };
        let scanner = ParquetTableFunction.create_scan(&bound, &req)?;
        assert!(scanner.schema().is_empty());
        assert_eq!(scanner.init_local()?.next_chunk(&mut out)?, ScanStatus::HaveMore);
        assert_eq!(out.len(), 3);

        let req = ScanRequest { columns: vec![1, 0], limit: Some(2), ..ScanRequest::default() };
        let source = ParquetTableFunction.create_scan(&bound, &req)?;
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
        let bound = CsvTableFunction.bind(&args)?;
        assert_eq!(bound.schema().len(), 2);

        let req = ScanRequest { columns: vec![1], ..ScanRequest::default() };
        let source = CsvTableFunction.create_scan(&bound, &req)?;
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
