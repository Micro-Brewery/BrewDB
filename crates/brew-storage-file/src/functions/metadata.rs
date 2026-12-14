//! Whole-file readers, globbing and Parquet inspection share discovery and
//! materialization. Only scan initialization reads payloads or footer rows.

use std::sync::Arc;
use std::time::UNIX_EPOCH;

use super::declaration::{FileDefinition, FileKind};
use brew_common::{Error, Field, LogicalType, Result, SessionTimeZone, Value};
use brew_formats::file::PARQUET;
use brew_functions::table::{Columns, ResolvedTable, TableDeclaration};
use brew_functions::table::{
    NamedParameter, TableFunction as Function, TableFunctionArgs, TableFunctionBindContext,
    TableFunctionBindData, TableFunctionStorage,
};
use brew_storage::engine::TableStorage;
use brew_storage::format::{content_files, files};
use brew_storage::table_scanner::{ScanRequest, TableScanner};

/// Expand each pattern separately, preserving input order and duplicates.
///
/// # Errors
/// Rejects null inputs. Only content readers permit empty matches.
fn metadata_paths(function: FileDefinition, value: Value) -> Result<Vec<String>> {
    if !function.lists_files() {
        match &value {
            Value::Null => {
                return Err(Error::parser(
                    "\"ParquetMetadata\" cannot take NULL list as parameter",
                ));
            }
            Value::List { values, .. } if values.iter().any(Value::is_null) => {
                return Err(Error::parser(
                    "\"ParquetMetadata\" reader cannot take NULL input as parameter",
                ));
            }
            _ => {}
        }
        let mut paths = Vec::new();
        for pattern in super::bind::patterns(value, "ParquetMetadata")? {
            paths.extend(files(&pattern)?);
        }
        return Ok(paths);
    }
    let name = function.name();
    let patterns = match value {
        Value::Varchar(path) => vec![path],
        Value::Null => {
            return Err(Error::parser(format!("\"{name}\" cannot take NULL list as parameter")));
        }
        Value::List { values, .. } => values
            .into_iter()
            .map(|value| match value {
                Value::Varchar(path) => Ok(path),
                Value::Null => Err(Error::parser(format!(
                    "\"{name}\" reader cannot take NULL input as parameter"
                ))),
                _ => Err(Error::parser(format!(
                    "\"{name}\" reader can only take a list of strings, structs or variants \
                         as a parameter"
                ))),
            })
            .collect::<Result<_>>()?,
        other => {
            return Err(Error::internal(format!(
                "a file name bound as VARCHAR arrived as {other}"
            )));
        }
    };
    let mut paths = Vec::new();
    for pattern in patterns {
        paths.extend(content_files(&pattern)?);
    }
    Ok(paths)
}

/// Immutable arguments in scan order. SQL plans serialize the optional
/// probe column and value before the expanded file names.
#[derive(Debug)]
struct FileMetadata {
    name: &'static str,
    fields: Vec<Field>,
    paths: Vec<String>,
    probe: Option<(String, Value)>,
    zone: SessionTimeZone,
}

impl TableFunctionBindData for FileMetadata {
    fn schema(&self) -> &[Field] {
        &self.fields
    }

    fn paths(&self) -> Option<&[String]> {
        Some(&self.paths)
    }
}

impl FileMetadata {
    /// # Errors
    /// Returns an error for malformed arguments, unreadable files or invalid text.
    fn rows(&self, function: FileDefinition, wanted: &[Field]) -> Result<Vec<Vec<Value>>> {
        if let Some((column, probe)) = &self.probe {
            return PARQUET.parquet_bloom_probe(&self.paths, column, probe, self.zone);
        }
        if let Some(kind) = function.parquet_metadata_kind() {
            let (schema, rows) = PARQUET.parquet_metadata_rows(kind, &self.paths, self.zone)?;
            if schema != self.fields {
                return Err(Error::internal("Parquet metadata schema changed after binding"));
            }
            return Ok(rows);
        }
        contents(function, &self.paths, wanted.iter().any(|field| field.name == "content"))
    }

    /// # Errors
    /// Rejects malformed or unbound textual plan arguments.
    fn expanded(function: FileDefinition, args: &[Value], zone: SessionTimeZone) -> Result<Self> {
        let count = if function.kind == FileKind::BloomProbe { 2 } else { 0 };
        let (extra, names) = args
            .split_at_checked(count)
            .ok_or_else(|| Error::internal("parquet_bloom_probe needs a column and probe value"))?;
        let paths = names
            .iter()
            .map(|v| match v {
                Value::Varchar(path) => Ok(path.clone()),
                _ => Err(Error::internal("expected a constant file name")),
            })
            .collect::<Result<Vec<_>>>()?;
        let mut types = vec![LogicalType::Varchar];
        types.extend(extra.iter().map(Value::logical_type));
        let columns = function.resolve(function.name(), &types)?.columns;
        Self::from_paths(function, paths, extra, columns, zone)
    }

    fn from_paths(
        function: FileDefinition,
        paths: Vec<String>,
        extra: &[Value],
        columns: Columns,
        zone: SessionTimeZone,
    ) -> Result<Self> {
        let probe = match (function.kind, extra) {
            (FileKind::BloomProbe, [Value::Varchar(column), value]) => {
                Some((column.clone(), value.clone()))
            }
            (FileKind::BloomProbe, _) => {
                return Err(Error::internal("parquet_bloom_probe needs a column and probe value"));
            }
            _ => None,
        };
        let fields = match columns {
            Columns::Fixed(fields) => fields,
            Columns::Storage => PARQUET.parquet_metadata_fields(
                function
                    .parquet_metadata_kind()
                    .ok_or_else(|| Error::internal("missing footer kind"))?,
            ),
        };
        Ok(Self { name: function.name(), fields, paths, probe, zone })
    }
}

fn contents(function: FileDefinition, paths: &[String], wanted: bool) -> Result<Vec<Vec<Value>>> {
    let name = function.name();
    if function.kind == FileKind::Paths {
        let rows = paths.iter().map(|path| vec![Value::Varchar(path.clone())]).collect::<Vec<_>>();
        return Ok(rows);
    }
    let blob = function.kind == FileKind::Contents { binary: true };
    let mut rows = Vec::new();
    for path in paths {
        let opened =
            |error: std::io::Error| Error::io(format!("Cannot open file \"{path}\": {error}"));
        let metadata = std::fs::metadata(path).map_err(opened)?;
        let content = if !wanted {
            Value::Null
        } else if blob {
            Value::Blob(std::fs::read(path).map_err(opened)?)
        } else {
            let bytes = std::fs::read(path).map_err(opened)?;
            Value::Varchar(String::from_utf8(bytes).map_err(|_| {
                Error::invalid_input(format!(
                    "{name}: could not read content of file '{path}' as valid UTF-8 encoded \
                     text. You may want to use read_blob instead."
                ))
            })?)
        };
        // Whole seconds, which is what the pin's file system reports a modification time in.
        let modified = metadata
            .modified()
            .ok()
            .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
            .and_then(|since| i64::try_from(since.as_secs()).ok())
            .map_or(Value::Null, |seconds| Value::TimestampTz(seconds * 1_000_000));
        let size = i64::try_from(metadata.len()).unwrap_or(i64::MAX);
        rows.push(vec![Value::Varchar(path.clone()), content, Value::BigInt(size), modified]);
    }

    Ok(rows)
}

/// One registered whole-file or Parquet metadata reader.
#[derive(Debug)]
pub(super) struct FileMetadataFunction(pub FileDefinition);

impl FileMetadataFunction {
    fn bind_in(
        &self,
        args: &TableFunctionArgs,
        zone: SessionTimeZone,
    ) -> Result<Arc<dyn TableFunctionBindData>> {
        let types = args.positional.iter().map(Value::logical_type).collect::<Vec<_>>();
        let columns = self.0.resolve(self.name(), &types)?.columns;
        for (name, value) in &args.named {
            let parameter = NamedParameter::lookup(self.0.declaration(), self.name(), name)?;
            self.normalize_option(
                parameter,
                value.clone(),
                &value.logical_type(),
                false,
                &mut LogicalType::parse,
            )?;
        }
        let Some((path, rest)) = args.positional.split_first() else {
            return Err(Error::binder("file metadata requires a path"));
        };
        if rest.iter().any(Value::is_null) {
            return Err(Error::invalid_input("Can't have NULL parameters for parquet_bloom_probe"));
        }
        let paths = metadata_paths(self.0, path.clone())?;
        Ok(Arc::new(FileMetadata::from_paths(self.0, paths, rest, columns, zone)?))
    }
}

impl Function for FileMetadataFunction {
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

    fn normalize_option(
        &self,
        parameter: NamedParameter,
        value: Value,
        given: &LogicalType,
        copy: bool,
        read: &mut dyn FnMut(&str) -> Result<LogicalType>,
    ) -> Result<Value> {
        super::bind::normalize(self.0, parameter, value, given, copy, read)
    }

    fn restore_read(
        self: Arc<Self>,
        args: &[Value],
        _fields: &[Field],
        _settings: &[(&str, Value)],
        zone: SessionTimeZone,
    ) -> Result<Arc<dyn TableStorage>> {
        let data = Arc::new(FileMetadata::expanded(self.0, args, zone)?);
        Ok(Arc::new(TableFunctionStorage::new(self, data)))
    }

    fn supports_projection_pushdown(&self) -> bool {
        true
    }

    fn bind(&self, args: &TableFunctionArgs) -> Result<Arc<dyn TableFunctionBindData>> {
        self.bind_in(args, SessionTimeZone::default())
    }

    fn bind_with_context(
        &self,
        args: &TableFunctionArgs,
        context: TableFunctionBindContext<'_>,
    ) -> Result<Arc<dyn TableFunctionBindData>> {
        self.bind_in(args, context.session.session_time_zone())
    }

    fn create_scanner(
        &self,
        data: &Arc<dyn TableFunctionBindData>,
        request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        let held = data
            .downcast_ref::<FileMetadata>()
            .filter(|v| v.name == self.0.name())
            .ok_or_else(|| Error::internal("mismatched file metadata binding"))?;
        brew_functions::table::metadata_scan(held.name, held.schema(), request, |wanted| {
            held.rows(self.0, wanted)
        })
    }
}

#[cfg(test)]
mod tests {
    fn metadata(name: &str) -> FileMetadataFunction {
        FileMetadataFunction(
            *crate::functions::declaration::METADATA.iter().find(|f| f.name == name).unwrap(),
        )
    }
    use super::*;
    use brew_storage::engine::{TxnContext, TxnId};
    use brew_storage::table_scanner::ScanStatus;
    use brew_vector::Chunk;

    #[test]
    fn restore_uses_ordered_paths_verbatim() -> Result<()> {
        let paths = ["report[1]", "*.csv", "report[1]"].map(String::from);
        let args = paths.clone().map(Value::Varchar);
        let storage =
            Arc::new(metadata("glob")).restore_read(&args, &[], &[], SessionTimeZone::default())?;
        assert_eq!(storage.input_paths(), Some(paths.as_slice()));
        let txn = TxnContext::read_write(TxnId(0), 0);
        let scanner = storage.create_scanner(&txn, &ScanRequest::default())?;
        let mut chunk = Chunk::empty(&[]);
        assert_eq!(scanner.init_local()?.next_chunk(&mut chunk)?, ScanStatus::HaveMore);
        assert_eq!(chunk.len(), args.len());
        for (index, expected) in args.iter().enumerate() {
            assert_eq!(&chunk.value_at(index, 0), expected);
        }
        Ok(())
    }

    #[test]
    fn restored_text_scan_reads_payload_only_when_projected() -> Result<()> {
        let file = format!(
            "{}/../brew-formats/testdata/parquet/bloom.parquet",
            env!("CARGO_MANIFEST_DIR")
        );
        let args = [Value::Varchar(file)];
        let storage = Arc::new(metadata("read_text")).restore_read(
            &args,
            &[],
            &[],
            SessionTimeZone::default(),
        )?;
        let txn = TxnContext::read_write(TxnId(0), 0);
        let request = ScanRequest { columns: vec![2, 0], ..ScanRequest::default() };
        let scanner = storage.create_scanner(&txn, &request)?;
        let mut chunk = Chunk::empty(&[]);
        assert_eq!(scanner.init_local()?.next_chunk(&mut chunk)?, ScanStatus::HaveMore);
        assert!(matches!(chunk.value_at(0, 0), Value::BigInt(size) if size > 0));
        assert_eq!(chunk.value_at(0, 1), args[0]);
        assert!(storage.create_scanner(&txn, &ScanRequest::default()).is_err());
        Ok(())
    }
}
