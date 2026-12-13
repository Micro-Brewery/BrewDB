//! Whole-file readers, globbing and Parquet inspection share discovery and
//! materialization. Only scan initialization reads payloads or footer rows.

use std::sync::Arc;
use std::time::UNIX_EPOCH;

use crate::{Columns, TableFunction};
use brew_common::{Error, Field, LogicalType, Result, SessionTimeZone, Value};
use brew_storage::format::{FormatInspector, ParquetMetadataKind, content_files, files};
use brew_storage::table_function::{
    TableFunction as Function, TableFunctionArgs, TableFunctionBindContext, TableFunctionBindData,
};
use brew_storage::table_scanner::{ScanRequest, TableScanner};

impl TableFunction {
    /// Readers that report file contents or metadata, including the bloom probe.
    pub fn metadata_readers() -> impl Iterator<Item = Self> {
        Self::ALL.iter().copied().filter(|f| f.file_metadata())
    }

    #[must_use]
    pub const fn file_metadata(self) -> bool {
        self.lists_files() || self.is_parquet_metadata() || matches!(self, Self::ParquetBloomProbe)
    }

    #[must_use]
    pub const fn parquet_metadata_kind(self) -> Option<ParquetMetadataKind> {
        match self {
            TableFunction::ParquetMetadata => Some(ParquetMetadataKind::Columns),
            TableFunction::ParquetSchema => Some(ParquetMetadataKind::Schema),
            TableFunction::ParquetKvMetadata => Some(ParquetMetadataKind::KeyValue),
            TableFunction::ParquetFileMetadata => Some(ParquetMetadataKind::File),
            TableFunction::ParquetFullMetadata => Some(ParquetMetadataKind::Full),
            _ => None,
        }
    }

    /// Expand each pattern separately, preserving input order and duplicates.
    ///
    /// # Errors
    /// Rejects null inputs. Only content readers permit empty matches.
    pub fn metadata_paths(self, value: Value) -> Result<Vec<String>> {
        if !self.lists_files() {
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
            for pattern in crate::file_bind::patterns(value, "ParquetMetadata")? {
                paths.extend(files(&pattern)?);
            }
            return Ok(paths);
        }
        let name = self.name();
        let patterns = match value {
            Value::Varchar(path) => vec![path],
            Value::Null => {
                return Err(Error::parser(format!(
                    "\"{name}\" cannot take NULL list as parameter"
                )));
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
}

/// Immutable arguments in scan order. SQL plans serialize the optional
/// probe column and value before the expanded file names.
#[derive(Debug)]
pub struct FileMetadata {
    function: TableFunction,
    fields: Vec<Field>,
    paths: Vec<String>,
    probe: Option<(String, Value)>,
    zone: SessionTimeZone,
}

impl TableFunctionBindData for FileMetadata {
    fn schema(&self) -> &[Field] {
        &self.fields
    }
}

impl FileMetadata {
    /// # Errors
    /// Returns an error for malformed arguments, unreadable files or invalid text.
    pub fn rows(
        &self,
        inspector: &dyn FormatInspector,
        wanted: &[Field],
    ) -> Result<Vec<Vec<Value>>> {
        if let Some((column, probe)) = &self.probe {
            return inspector.parquet_bloom_probe(&self.paths, column, probe, self.zone);
        }
        if let Some(kind) = self.function.parquet_metadata_kind() {
            let (schema, rows) = inspector.parquet_metadata_rows(kind, &self.paths, self.zone)?;
            if schema != self.fields {
                return Err(Error::internal("Parquet metadata schema changed after binding"));
            }
            return Ok(rows);
        }
        contents(self.function, &self.paths, wanted.iter().any(|field| field.name == "content"))
    }

    /// # Errors
    /// Rejects malformed or unbound textual plan arguments.
    pub fn expanded(
        function: TableFunction,
        args: &[Value],
        inspector: &dyn FormatInspector,
        zone: SessionTimeZone,
    ) -> Result<Self> {
        let (probe, names) = if function == TableFunction::ParquetBloomProbe {
            let [Value::Varchar(column), value, files @ ..] = args else {
                return Err(Error::internal("parquet_bloom_probe needs a column and probe value"));
            };
            (Some((column.clone(), value.clone())), files)
        } else {
            (None, args)
        };
        let paths = names
            .iter()
            .map(|v| match v {
                Value::Varchar(path) => Ok(path.clone()),
                _ => Err(Error::internal("expected a constant file name")),
            })
            .collect::<Result<Vec<_>>>()?;
        let mut types = vec![LogicalType::Varchar];
        if let Some((_, value)) = &probe {
            types.extend([LogicalType::Varchar, value.logical_type()]);
        }
        let fields = match function.resolve(function.name(), &types)?.columns {
            Columns::Fixed(fields) => fields,
            Columns::ParquetMetadata => inspector.parquet_metadata_fields(
                function
                    .parquet_metadata_kind()
                    .ok_or_else(|| Error::internal("missing footer kind"))?,
            ),
            _ => return Err(Error::internal("expected a file metadata function")),
        };
        Ok(Self { function, fields, paths, probe, zone })
    }
}

fn contents(function: TableFunction, paths: &[String], wanted: bool) -> Result<Vec<Vec<Value>>> {
    let name = function.name();
    if function == TableFunction::Glob {
        let rows = paths.iter().map(|path| vec![Value::Varchar(path.clone())]).collect::<Vec<_>>();
        return Ok(rows);
    }
    let blob = function == TableFunction::ReadBlob;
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

/// Format-specific services are supplied by the database at registration.
#[derive(Debug)]
pub struct FileMetadataFunction(pub TableFunction, pub &'static dyn FormatInspector);

impl FileMetadataFunction {
    fn bind_in(
        &self,
        args: &TableFunctionArgs,
        zone: SessionTimeZone,
    ) -> Result<Arc<dyn TableFunctionBindData>> {
        let types = args.positional.iter().map(Value::logical_type).collect::<Vec<_>>();
        self.0.resolve(self.name(), &types)?;
        for (name, value) in &args.named {
            crate::table::NamedParameter::lookup(self.0, self.name(), name)?.normalize(
                self.1,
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
        let mut expanded = rest.to_vec();
        expanded.extend(self.0.metadata_paths(path.clone())?.into_iter().map(Value::Varchar));
        Ok(Arc::new(FileMetadata::expanded(self.0, &expanded, self.1, zone)?))
    }
}

impl Function for FileMetadataFunction {
    fn name(&self) -> &str {
        self.0.name()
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
    fn create_scan(
        &self,
        data: &Arc<dyn TableFunctionBindData>,
        request: &ScanRequest,
    ) -> Result<Arc<dyn TableScanner>> {
        let held = data
            .downcast_ref::<FileMetadata>()
            .filter(|v| v.function == self.0)
            .ok_or_else(|| Error::internal("mismatched file metadata binding"))?;
        let (_, wanted) = crate::table_functions::projection_indices(held.schema(), request)?;
        let rows = held.rows(self.1, &wanted)?;
        crate::table_functions::metadata_scan(self.0.name(), held.schema(), &rows, request)
    }
}
