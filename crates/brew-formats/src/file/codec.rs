//! A bound file format opens a fresh decoder or encoder for each physical file.
//! Format selection, filesystem enumeration and output rotation are separate steps.

use super::{
    csv_candidates, csv_fields, csv_given, is_nested_type, json_text, metadata_table, open_csv,
    open_parquet, parquet_bloom_excludes, parquet_footer, parquet_footers, parquet_outline,
    printed_metadata_rows,
};
use crate::parquet::MetadataTable;
use brew_common::{Error, Field, LogicalType, Result, SessionTimeZone, Value};
use brew_functions::common::cast_in_time_zone;
use brew_functions::kernels::json::scan;
use brew_storage::format::{
    CopyFormatOptions, CsvFileReader, FileCompression, Footers, Given, ParquetFileReader,
    ParquetMetadataKind,
};
use brew_vector::Vector;

pub use brew_storage::format::FormatWriter as FileWriter;

/// Options for opening a single input file with a selected format.
#[derive(Debug, Clone, Copy)]
pub enum ReadOptions<'a> {
    Csv(&'a Given),
    Parquet,
    Json(FileCompression),
}

/// Decoders keep their native operations, including CSV splitting and Parquet row-group access.
/// The JSON parser consumes a decompressed document.
#[derive(Debug)]
pub enum FileReader {
    Csv(Box<dyn CsvFileReader>),
    Parquet(Box<dyn ParquetFileReader>),
    Json(String),
}

/// Physical format family. Several SQL readers may use the same family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FormatKind {
    Csv,
    Json,
    Parquet,
}

/// Codec selected at bind time. The instance holds no open files.
pub trait FileFormat: std::fmt::Debug + Send + Sync {
    fn kind(&self) -> FormatKind;

    /// Canonical format name.
    fn name(&self) -> &'static str {
        match self.kind() {
            FormatKind::Csv => "csv",
            FormatKind::Json => "json",
            FormatKind::Parquet => "parquet",
        }
    }

    /// Open one decoder with the options chosen for the scan.
    ///
    /// # Errors
    /// Returns an error for incompatible options, invalid input or failed I/O.
    fn open_reader(&self, path: &str, options: ReadOptions<'_>) -> Result<FileReader>;

    /// Create one encoder. The caller owns publication and cleanup of the output path.
    ///
    /// # Errors
    /// Returns an error for incompatible options, encoding errors or failed I/O.
    fn open_writer(
        &self,
        path: &str,
        fields: &[Field],
        options: &CopyFormatOptions,
        time_zone: SessionTimeZone,
    ) -> Result<Box<dyn FileWriter>>;
}

/// CSV codec with dialect and schema detection.
#[derive(Debug)]
pub struct CsvFormat;
/// JSON codec with optional decompression on input.
#[derive(Debug)]
pub struct JsonFormat;
/// Parquet codec with footer inspection and random access.
#[derive(Debug)]
pub struct ParquetFormat;

pub static CSV: CsvFormat = CsvFormat;
pub static JSON: JsonFormat = JsonFormat;
pub static PARQUET: ParquetFormat = ParquetFormat;

/// Select the codec once when binding an output target.
#[must_use]
pub fn for_write(options: &CopyFormatOptions) -> &'static dyn FileFormat {
    match options {
        CopyFormatOptions::Csv(_) => &CSV,
        CopyFormatOptions::Json(_) => &JSON,
        CopyFormatOptions::Parquet(_) => &PARQUET,
    }
}

fn output(path: &str) -> Result<std::io::BufWriter<std::fs::File>> {
    let file = std::fs::File::create(path)
        .map_err(|error| Error::io(format!("Cannot open file \"{path}\": {error}")))?;
    Ok(std::io::BufWriter::new(file))
}

fn incompatible(format: &dyn FileFormat) -> Error {
    Error::internal(format!("incompatible file options for {}", format.name()))
}

impl FileFormat for CsvFormat {
    fn kind(&self) -> FormatKind {
        FormatKind::Csv
    }

    fn open_reader(&self, path: &str, options: ReadOptions<'_>) -> Result<FileReader> {
        let ReadOptions::Csv(given) = options else {
            return Err(incompatible(self));
        };
        Ok(FileReader::Csv(self.open_csv_reader(path, given.clone())?))
    }

    fn open_writer(
        &self,
        path: &str,
        fields: &[Field],
        options: &CopyFormatOptions,
        time_zone: SessionTimeZone,
    ) -> Result<Box<dyn FileWriter>> {
        let CopyFormatOptions::Csv(csv) = options else {
            return Err(incompatible(self));
        };
        Ok(Box::new(crate::csv::Writer::new(output(path)?, fields, csv.clone(), time_zone)?))
    }
}

impl FileFormat for JsonFormat {
    fn kind(&self) -> FormatKind {
        FormatKind::Json
    }

    fn open_reader(&self, path: &str, options: ReadOptions<'_>) -> Result<FileReader> {
        let ReadOptions::Json(compression) = options else {
            return Err(incompatible(self));
        };
        Ok(FileReader::Json(self.json_text(path, compression)?))
    }

    fn open_writer(
        &self,
        path: &str,
        fields: &[Field],
        options: &CopyFormatOptions,
        time_zone: SessionTimeZone,
    ) -> Result<Box<dyn FileWriter>> {
        let CopyFormatOptions::Json(json) = options else {
            return Err(incompatible(self));
        };
        Ok(Box::new(crate::json::Writer::new(output(path)?, fields, json, time_zone)?))
    }
}

impl FileFormat for ParquetFormat {
    fn kind(&self) -> FormatKind {
        FormatKind::Parquet
    }

    fn open_reader(&self, path: &str, options: ReadOptions<'_>) -> Result<FileReader> {
        if !matches!(options, ReadOptions::Parquet) {
            return Err(incompatible(self));
        }
        Ok(FileReader::Parquet(self.open_parquet_reader(path)?))
    }

    fn open_writer(
        &self,
        path: &str,
        fields: &[Field],
        options: &CopyFormatOptions,
        _time_zone: SessionTimeZone,
    ) -> Result<Box<dyn FileWriter>> {
        let CopyFormatOptions::Parquet(parquet) = options else {
            return Err(incompatible(self));
        };
        Ok(Box::new(crate::parquet::ParquetFormatWriter::new(output(path)?, fields, parquet)?))
    }
}

impl CsvFormat {
    /// Parses CSV named options into a [`Given`] configuration.
    ///
    /// # Errors
    /// Returns a binder or invalid-input error for malformed CSV options.
    pub fn csv_given(&self, options: &[(&str, Value)]) -> Result<Given> {
        csv_given(options)
    }

    /// Sniffs the columns of one or more CSV files and returns `(fields, main_file_index)`.
    ///
    /// # Errors
    /// Returns an error if sniffing fails or all sampled files are empty.
    pub fn csv_fields(&self, paths: &[String], given: Given) -> Result<(Vec<Field>, usize)> {
        csv_fields(paths, given)
    }

    /// Sniffs the columns of a single CSV file.
    ///
    /// # Errors
    /// Returns an error if the file cannot be opened or sniffed.
    pub fn csv_file_fields(&self, path: &str, given: Given) -> Result<Vec<Field>> {
        Ok(open_csv(path, given)?.fields())
    }

    /// Reports whether a single CSV file is empty.
    ///
    /// # Errors
    /// Returns an error if the file cannot be opened or sniffed.
    pub fn csv_file_empty(&self, path: &str, given: Given) -> Result<bool> {
        Ok(open_csv(path, given)?.empty())
    }

    /// Parses and validates `auto_type_candidates` for `read_csv`.
    ///
    /// # Errors
    /// Returns a binder error if the option value or any candidate type is invalid.
    pub fn csv_candidates(
        &self,
        value: &Value,
        read: &mut dyn FnMut(&str) -> Result<LogicalType>,
    ) -> Result<Vec<LogicalType>> {
        csv_candidates(value, read)
    }

    /// Opens a CSV file for chunk-level scanning with the given dialect/options.
    ///
    /// # Errors
    /// Returns an error if the file cannot be opened or sniffed.
    pub fn open_csv_reader(&self, path: &str, given: Given) -> Result<Box<dyn CsvFileReader>> {
        Ok(Box::new(open_csv(path, given)?))
    }

    /// Minimum byte-range size used for parallel CSV splitting.
    #[must_use]
    pub fn csv_split_size(&self) -> u64 {
        crate::csv::split::size()
    }

    /// Verifies that a later CSV file's columns match `wanted` (reporting DuckDB's mismatch error).
    ///
    /// # Errors
    /// Returns an invalid-input error when `held` disagrees with `wanted`.
    pub fn csv_check_agreement(
        &self,
        first: &str,
        path: &str,
        wanted: &[Field],
        held: &[Field],
    ) -> Result<()> {
        let found = crate::csv::disagreements(wanted, held);
        if !found.is_empty() {
            return Err(crate::csv::mismatch(first, path, &found));
        }
        Ok(())
    }
}

impl JsonFormat {
    /// Loads and decompresses a JSON file as UTF-8 text.
    ///
    /// # Errors
    /// Returns an IO or invalid-input error if reading, decompression, or UTF-8 validation fails.
    pub fn json_text(&self, path: &str, compression: FileCompression) -> Result<String> {
        let compression = match compression {
            FileCompression::Auto => scan::Compression::Auto,
            FileCompression::None => scan::Compression::None,
            FileCompression::Gzip => scan::Compression::Gzip,
            FileCompression::Zstd => scan::Compression::Zstd,
        };
        json_text(path, compression)
    }
}

impl ParquetFormat {
    /// Fixed output columns of a Parquet metadata table.
    #[must_use]
    pub fn parquet_metadata_fields(&self, kind: ParquetMetadataKind) -> Vec<Field> {
        metadata_table(kind).fields()
    }

    /// Reads the column schema of a single Parquet file.
    ///
    /// # Errors
    /// Returns an error if the file cannot be opened or its footer is invalid.
    pub fn parquet_file_fields(&self, path: &str) -> Result<Vec<Field>> {
        Ok(open_parquet(path)?.fields())
    }

    /// Reads schema, row counts, distinct counts, and zone-map bounds across Parquet `paths`.
    ///
    /// # Errors
    /// Returns an error if the first file cannot be opened or its footer is invalid.
    pub fn parquet_footers(&self, paths: &[String]) -> Result<Footers> {
        parquet_footers(paths)
    }

    /// Reads only the schema and row count outline of a single Parquet file.
    ///
    /// # Errors
    /// Returns an error if the file cannot be opened or its footer is invalid.
    pub fn parquet_outline(&self, path: &str) -> Result<Footers> {
        parquet_outline(path)
    }

    /// Opens a Parquet file for chunk-level scanning and random row fetching.
    ///
    /// # Errors
    /// Returns an error if the file cannot be opened or its footer is invalid.
    pub fn open_parquet_reader(&self, path: &str) -> Result<Box<dyn ParquetFileReader>> {
        Ok(Box::new(open_parquet(path)?))
    }

    /// Reads rows for a Parquet metadata table function across `paths`.
    ///
    /// # Errors
    /// Returns an error if any file cannot be opened or decoded.
    pub fn parquet_metadata_rows(
        &self,
        kind: ParquetMetadataKind,
        paths: &[String],
        time_zone: SessionTimeZone,
    ) -> Result<(Vec<Field>, Vec<Vec<Value>>)> {
        let table = metadata_table(kind);
        let mut rows = Vec::new();
        for path in paths {
            let footer = parquet_footer(path)?;
            if table != MetadataTable::Full {
                rows.extend(printed_metadata_rows(table, &footer, path, time_zone)?);
                continue;
            }
            let mut row = Vec::with_capacity(MetadataTable::PARTS.len());
            for part in MetadataTable::PARTS {
                let fields = part.fields();
                let values = printed_metadata_rows(part, &footer, path, time_zone)?
                    .into_iter()
                    .map(|values| {
                        let names = fields.iter().map(|field| field.name.clone());
                        Value::Struct(names.zip(values).collect())
                    })
                    .collect();
                row.push(Value::List { element: LogicalType::Struct(fields), values });
            }
            rows.push(row);
        }
        Ok((table.fields(), rows))
    }

    /// Probes Parquet bloom filters for `column = probe` across `paths`.
    ///
    /// # Errors
    /// Returns an error if any file is missing, lacks `column`, or cannot cast `probe`.
    pub fn parquet_bloom_probe(
        &self,
        paths: &[String],
        column: &str,
        probe: &Value,
        time_zone: SessionTimeZone,
    ) -> Result<Vec<Vec<Value>>> {
        let held = Vector::from_values(probe.logical_type(), std::slice::from_ref(probe))?;
        let mut rows = Vec::new();
        for path in paths {
            let footer = parquet_footer(path)?;
            let Some((at, ty, group)) = footer.probe_column(column)? else {
                return Err(Error::invalid_input(format!("Column {column} not found in {path}")));
            };
            if is_nested_type(&ty)
                && !is_nested_type(&probe.logical_type())
                && !matches!(probe, Value::Varchar(_))
            {
                return Err(Error::invalid_input(format!(
                    "Failed to cast value: Unimplemented type for cast ({} -> {ty})",
                    probe.logical_type()
                )));
            }
            let value = cast_in_time_zone(&held, &ty, false, Some(time_zone))
                .map_err(|error| {
                    Error::invalid_input(format!("Failed to cast value: {}", error.message()))
                })?
                .value_at(0);
            let value = if group { Value::Null } else { value };
            let excludes = parquet_bloom_excludes(path, &footer, at, &value)?;
            for (group, excludes) in excludes.into_iter().enumerate() {
                let group = i64::try_from(group).unwrap_or(i64::MAX);
                rows.push(vec![
                    Value::Varchar(path.clone()),
                    Value::BigInt(group),
                    Value::Boolean(excludes),
                ]);
            }
        }
        Ok(rows)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use brew_vector::Chunk;

    #[test]
    fn each_bound_format_opens_fresh_codecs() -> Result<()> {
        let fields = [Field::new("id", LogicalType::BigInt)];
        let chunk =
            Chunk::new(vec![Vector::from_values(LogicalType::BigInt, &[Value::BigInt(42)])?])?;
        let given = Given { header: Some(true), ..Given::default() };
        for (options, read) in [
            (CopyFormatOptions::Csv(Default::default()), ReadOptions::Csv(&given)),
            (CopyFormatOptions::Parquet(Default::default()), ReadOptions::Parquet),
            (CopyFormatOptions::Json(Default::default()), ReadOptions::Json(FileCompression::None)),
        ] {
            let format = for_write(&options);
            let path = std::env::temp_dir().join(format!(
                "brew-codec-{}.{}",
                std::process::id(),
                format.name()
            ));
            let path = path.to_str().unwrap();
            let mut writer =
                format.open_writer(path, &fields, &options, SessionTimeZone::default())?;
            writer.write_chunk(&chunk)?;
            let stats = writer.finish()?;
            assert_eq!(stats.rows, 1);
            assert_eq!(stats.bytes, std::fs::metadata(path).unwrap().len());
            for _ in 0..2 {
                let batch = match format.open_reader(path, read)? {
                    FileReader::Csv(mut reader) => reader.next_chunk()?.unwrap(),
                    FileReader::Parquet(mut reader) => reader.next_chunk()?.unwrap(),
                    FileReader::Json(text) => {
                        assert_eq!(text.trim(), r#"{"id":42}"#);
                        continue;
                    }
                };
                assert_eq!(batch.value_at(0, 0), Value::BigInt(42));
            }
            std::fs::remove_file(path).unwrap();
        }
        Ok(())
    }

    #[test]
    fn invalid_options_never_open_or_truncate_a_file() {
        let path = std::env::temp_dir().join(format!("brew-codec-mismatch-{}", std::process::id()));
        let path = path.to_str().unwrap();
        std::fs::write(path, b"previous").unwrap();
        let options = CopyFormatOptions::Json(Default::default());
        assert!(CSV.open_writer(path, &[], &options, SessionTimeZone::default()).is_err());
        assert!(PARQUET.open_reader(path, ReadOptions::Json(FileCompression::None)).is_err());
        assert_eq!(std::fs::read(path).unwrap(), b"previous");
        std::fs::remove_file(path).unwrap();
    }
}
