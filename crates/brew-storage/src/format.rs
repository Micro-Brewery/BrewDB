//! Storage-level external file format metadata types, pure path/schema helpers, and the
//! [`FormatInspector`] contract implemented by concrete format crates (`brew-formats`).
//!
//! Keeping these contracts in `brew-storage` allows `brew-logical-planner` and `brew-catalog`
//! to bind external file scans and `COPY` statements without depending on concrete format
//! implementations.

use std::borrow::Cow;
use std::fmt::Debug;
use std::path::Path;
use std::sync::{Arc, OnceLock};

use brew_common::bounds::Zones;
use brew_common::{Error, Field, LogicalType, Result, Stat, Value};
use brew_io::glob::has_magic;
use brew_io::{Filesystem, RealFilesystem, expand};

/// The name of the setting the binder writes into a `COPY t FROM` plan to say the column types are
/// the table's rather than the sniffer's, with the number of columns the table has as its value.
pub const TYPES_SET: &str = "types_set";

/// The name of the setting the binder writes into the plan of a read of several CSV files to say
/// which of them the names came from, which is [`Given::main`].
pub const MAIN_FILE: &str = "main_file";

/// The name a struct's member at `at` is written under, which for a member with no name, as the
/// members of a row like `(1, 'a')` are, is the name the pin gives the member of a tuple.
#[must_use]
pub fn member_name(name: &str, at: usize) -> Cow<'_, str> {
    if name.is_empty() { Cow::Owned(format!("element{}", at + 1)) } else { Cow::Borrowed(name) }
}

/// The field id `FIELD_IDS` gives a column, with the ones it gives the columns under it.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FieldId {
    /// The name of the column, which is matched to a column's without regard to case.
    pub name: String,
    /// The id, where one was given.
    pub id: Option<i32>,
    /// The ids of the columns under it.
    pub children: Vec<FieldId>,
}

/// What the footers of the Parquet files behind one call said about them.
#[derive(Debug, Clone, Default)]
pub struct Footers {
    /// The columns the call produces, which are the first file's.
    pub fields: Vec<Field>,
    /// How many rows all of the files hold.
    pub rows: Stat<u64>,
    /// How many distinct values each column holds, by name, for the columns that were stated.
    pub distincts: Vec<(String, Stat<u64>)>,
    /// The minimum and the maximum of every column of every row group, where anything can answer.
    pub zones: Option<Arc<dyn Zones>>,
}

/// The columns a read adds after the file's own, worked out from its options and its file names.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Extras {
    /// The name of the column holding the path, when `filename` asks for one.
    pub filename: Option<String>,
    /// Each partition key with its type, in key order, when the read is partitioned.
    pub hive: Vec<(String, LogicalType)>,
    /// Whether the read is partitioned, which it can be with no keys at all when every file was
    /// asked for with `hive_partitioning=true` and none of them is under a `key=value` directory.
    pub partitioned: bool,
}

impl Extras {
    /// Whether the read adds no column.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.filename.is_none() && self.hive.is_empty()
    }
}

/// Compression codec for external file inspection (JSON, CSV, etc.).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileCompression {
    /// Infer compression from file extension.
    Auto,
    /// Uncompressed file.
    None,
    /// Gzip stream.
    Gzip,
    /// Zstandard stream.
    Zstd,
}

/// Which Parquet metadata table a metadata table function inspects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParquetMetadataKind {
    /// Row-group column chunks (`parquet_metadata`).
    Columns,
    /// Schema tree (`parquet_schema`).
    Schema,
    /// Key-value metadata pairs (`parquet_kv_metadata`).
    KeyValue,
    /// One row per file (`parquet_file_metadata`).
    File,
    /// Combined file + row-group + column metadata (`parquet_full_metadata`).
    Full,
}

/// What the caller said about how a CSV file is written, where the sniffer would otherwise decide.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Given {
    /// The byte between two fields.
    pub delimiter: Option<u8>,
    /// The byte that opens and closes a field.
    pub quote: Option<u8>,
    /// The byte that makes the next quote a literal one.
    pub escape: Option<u8>,
    /// The byte that starts a comment, which is `comment` on a call and `COMMENT` on a `COPY`.
    pub comment: Option<Option<u8>>,
    /// Whether the first line names the columns.
    pub header: Option<bool>,
    /// The strings that read as a null, which is `nullstr` on a call and `NULL` on a `COPY`.
    pub nulls: Option<Vec<String>>,
    /// Whether a quoted field is the string it spells even when that is a null string.
    pub quoted_values: bool,
    /// The columns whose nulls are read as empty strings.
    pub force_not_null: Vec<String>,
    /// The types the sniffer tries, in the order it tries them.
    pub candidates: Option<Vec<LogicalType>>,
    /// What to call the columns, first column first.
    pub names: Option<Vec<String>>,
    /// Whether the column types are the caller's rather than the sniffer's.
    pub typed: bool,
    /// How many columns the read has to have when something other than the call said so.
    pub width: Option<usize>,
    /// The column types the call set, first column first.
    pub types: Option<Vec<LogicalType>>,
    /// Whether nothing is sniffed, which is `auto_detect=false` on a call.
    pub fixed: bool,
    /// The types the call set for some of the columns over what the sniffer found.
    pub retype: Option<Retype>,
    /// Whether every column the call did not set a type for is read as text.
    pub all_varchar: bool,
    /// How many bytes a line may have.
    pub max_line: Option<usize>,
    /// How many lines at the front of the file are stepped over before anything looks at it.
    pub skip: Option<usize>,
    /// Whether the files of a read are matched by column name.
    pub union_by_name: bool,
    /// How many files the binder sniffs to settle the columns of a read of several.
    pub files_to_sniff: Option<usize>,
    /// The file the binder took the names from.
    pub main: Option<String>,
    /// How many chunks of [`Given::CHUNK`] rows the sniffer looks at.
    pub sample_chunks: Option<usize>,
    /// Whether a row that does not fit the file is left out rather than refused.
    pub ignore_errors: bool,
    /// Whether a row with too few fields is read with nulls for the rest.
    pub null_padding: bool,
    /// Whether a row with more fields than the file is refused.
    pub strict_mode: Option<bool>,
    /// The line ending the call said the file has.
    pub new_line: Option<&'static str>,
    /// The format the dates in the file are written in.
    pub date_format: Option<String>,
    /// The format the timestamps in the file are written in.
    pub timestamp_format: Option<String>,
}

/// The types a call set for some of a CSV file's columns, by name or by position.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Retype {
    /// A struct of a type name for each column it names, matched without regard to case.
    Named(Vec<(String, LogicalType)>),
    /// A list of types for the first columns, first column first.
    Positional(Vec<LogicalType>),
}

impl Retype {
    /// The type set for the column at `at`, called `name`, if there is one.
    #[must_use]
    pub fn of(&self, at: usize, name: &str) -> Option<&LogicalType> {
        match self {
            Self::Named(set) => {
                let name = name.to_lowercase();
                set.iter().find(|(set, _)| set.to_lowercase() == name).map(|(_, ty)| ty)
            }
            Self::Positional(set) => set.get(at),
        }
    }
}

impl Given {
    /// The pin's longest line when the call does not say, which is two million bytes.
    pub const MAX_LINE: usize = 2_000_000;

    /// How many rows the pin's sniffer reads at a time, which `sample_size` is counted in.
    pub const CHUNK: usize = 2048;

    /// How many bytes a line may have.
    #[must_use]
    pub fn line_limit(&self) -> usize {
        self.max_line.unwrap_or(Self::MAX_LINE)
    }

    /// The strings that read as a null, with DuckDB's default of the empty string written out as
    /// `None` so that a caller who wrote `NULL ''` gets the same fast test as one who wrote nothing.
    #[must_use]
    pub fn null_strings(&self) -> Option<Vec<Vec<u8>>> {
        match self.nulls.as_deref() {
            None => None,
            Some([only]) if only.is_empty() => None,
            Some(nulls) => Some(nulls.iter().map(|text| text.as_bytes().to_vec()).collect()),
        }
    }

    /// How the call writes the line ending it says a file has, in the pin's words when it is not
    /// one of the three.
    ///
    /// # Errors
    ///
    /// When `text` is anything but `\n`, `\r` or `\r\n` with the backslashes written out.
    pub fn new_line(text: &str) -> Result<&'static str> {
        match text {
            "\\n" => Ok("\\n"),
            "\\r" => Ok("\\r"),
            "\\r\\n" => Ok("\\r\\n"),
            _ => Err(Error::invalid_input(format!(
                "This is not accepted as a newline: {text}"
            ))),
        }
    }

    /// What the block calls a value the caller gave and one it worked out.
    #[must_use]
    pub const fn source(given: bool) -> &'static str {
        if given { "(Set By User)" } else { "(Auto-Detected)" }
    }
}

/// Whether there is a file, rather than a directory, at `path`.
#[must_use]
pub fn is_file(path: &str) -> bool {
    let at = Path::new(path);
    let filesystem = RealFilesystem::new();
    filesystem.exists(at) && !filesystem.is_dir(at)
}

/// Whether a path argument stands for a set of files rather than for one.
#[must_use]
pub fn is_pattern(path: &str) -> bool {
    has_magic(path)
}

/// The files a path argument names, which is one file, or every file a pattern matched.
///
/// # Errors
///
/// When nothing matched, or when a directory on the way cannot be read.
pub fn files(pattern: &str) -> Result<Vec<String>> {
    let found = expand(&RealFilesystem::new(), pattern)?;
    if found.is_empty() {
        return Err(Error::io(format!("No files found that match the pattern \"{pattern}\"")));
    }
    Ok(found)
}

/// The files a `read_text` or a `read_blob` pattern names, which unlike [`files`] can be none.
///
/// # Errors
///
/// A directory on the way that cannot be read.
pub fn content_files(pattern: &str) -> Result<Vec<String>> {
    let filesystem = RealFilesystem::new();
    let mut found = expand(&filesystem, pattern)?;
    found.retain(|path| !filesystem.is_dir(Path::new(path)));
    Ok(found)
}

/// The columns a read of `paths` with `union_by_name` produces, where `fields_of` is what one file
/// holds.
///
/// # Errors
///
/// Whatever `fields_of` reports.
pub fn union_fields(
    paths: &[String],
    mut fields_of: impl FnMut(&str) -> Result<Vec<Field>>,
    force: impl Fn(&LogicalType, &LogicalType) -> LogicalType,
) -> Result<Vec<Field>> {
    let mut fields: Vec<Field> = Vec::new();
    for path in paths {
        for field in fields_of(path)? {
            match fields.iter_mut().find(|held| held.name.eq_ignore_ascii_case(&field.name)) {
                Some(held) => held.ty = force(&held.ty, &field.ty),
                None => fields.push(field),
            }
        }
    }
    Ok(fields)
}

/// The types a `types`, `dtypes` or `column_types` parameter sets, which is a struct of a type
/// name for each column it names or a list of type names for the first columns, with `read` making
/// a type of each name.
///
/// # Errors
///
/// When the value is neither a struct nor a list of strings, when an entry is not a string, and
/// whatever `read` says about a name.
pub fn csv_types(
    parameter: &str,
    value: &Value,
    read: &mut dyn FnMut(&str) -> Result<LogicalType>,
) -> Result<Retype> {
    let not_a_name = || {
        Error::binder(format!("read_csv \"{parameter}\" requires a type specification as string"))
    };
    match value {
        Value::Struct(children) => {
            let mut named = Vec::with_capacity(children.len());
            for (name, child) in children {
                let Value::Varchar(written) = child else { return Err(not_a_name()) };
                named.push((name.clone(), read(written)?));
            }
            Ok(Retype::Named(named))
        }
        Value::List { element: LogicalType::Varchar, values } if !values.is_empty() => {
            let mut types = Vec::with_capacity(values.len());
            for child in values {
                let Value::Varchar(written) = child else { return Err(not_a_name()) };
                types.push(read(written)?);
            }
            Ok(Retype::Positional(types))
        }
        Value::List { .. } => Err(Error::binder(format!(
            "read_csv \"{parameter}\" requires a list of types (varchar) as input"
        ))),
        _ => Err(Error::binder(format!(
            "read_csv \"{parameter}\" requires a struct or list as input"
        ))),
    }
}

/// The names and the types a `columns` parameter gives, which is a struct of one type name each,
/// with `read` making a type of each name.
///
/// # Errors
///
/// When the value is not a struct, when it has no fields, when a field is not a string, and
/// whatever `read` says about a name.
pub fn csv_columns(
    value: &Value,
    read: &mut dyn FnMut(&str) -> Result<LogicalType>,
) -> Result<(Vec<String>, Vec<LogicalType>)> {
    let Value::Struct(children) = value else {
        return Err(Error::binder("read_csv columns requires a struct as input"));
    };
    if children.is_empty() {
        return Err(Error::binder("read_csv requires at least a single column as input!"));
    }
    let mut names = Vec::with_capacity(children.len());
    let mut types = Vec::with_capacity(children.len());
    for (name, child) in children {
        let Value::Varchar(written) = child else {
            return Err(Error::binder("read_csv requires a type specification as string"));
        };
        names.push(name.clone());
        types.push(read(written)?);
    }
    Ok((names, types))
}

/// Bind-time external format inspection contract implemented by `brew-formats`.
///
/// Decouples `brew-logical-planner` from concrete Parquet, CSV, Hive, and compressed-JSON
/// format implementations while preserving exact bind-time schema discovery and statistics.
pub trait FormatInspector: Debug + Send + Sync {
    /// Returns the fixed output columns for a Parquet metadata table function.
    fn parquet_metadata_fields(&self, kind: ParquetMetadataKind) -> Vec<Field>;

    /// Reads the column schema of a single Parquet file.
    ///
    /// # Errors
    /// Returns an error if the file cannot be opened or its footer is invalid.
    fn parquet_file_fields(&self, path: &str) -> Result<Vec<Field>>;

    /// Reads schema, row counts, distinct counts, and zone-map bounds across Parquet `paths`.
    ///
    /// # Errors
    /// Returns an error if the first file cannot be opened or its footer is invalid.
    fn parquet_footers(&self, paths: &[String]) -> Result<Footers>;

    /// Reads only the schema and row count outline of a single Parquet file.
    ///
    /// # Errors
    /// Returns an error if the file cannot be opened or its footer is invalid.
    fn parquet_outline(&self, path: &str) -> Result<Footers>;

    /// Parses CSV named options into a [`Given`] configuration.
    ///
    /// # Errors
    /// Returns a binder or invalid-input error for malformed CSV options.
    fn csv_given(&self, options: &[(&str, Value)]) -> Result<Given>;

    /// Sniffs the columns of one or more CSV files and returns `(fields, main_file_index)`.
    ///
    /// # Errors
    /// Returns an error if sniffing fails or all sampled files are empty.
    fn csv_fields(&self, paths: &[String], given: Given) -> Result<(Vec<Field>, usize)>;

    /// Sniffs the columns of a single CSV file.
    ///
    /// # Errors
    /// Returns an error if the file cannot be opened or sniffed.
    fn csv_file_fields(&self, path: &str, given: Given) -> Result<Vec<Field>>;

    /// Reports whether a single CSV file is empty.
    ///
    /// # Errors
    /// Returns an error if the file cannot be opened or sniffed.
    fn csv_file_empty(&self, path: &str, given: Given) -> Result<bool>;

    /// Parses and validates `auto_type_candidates` for `read_csv`.
    ///
    /// # Errors
    /// Returns a binder error if the option value or any candidate type is invalid.
    fn csv_candidates(
        &self,
        value: &Value,
        read: &mut dyn FnMut(&str) -> Result<LogicalType>,
    ) -> Result<Vec<LogicalType>>;

    /// Resolves Hive partition and `filename` extra columns for an external file read.
    ///
    /// # Errors
    /// Returns an error if `hive_types` or partition keys are inconsistent.
    fn extras(
        &self,
        options: &[(&str, Value)],
        paths: &[String],
        types: &[(String, LogicalType)],
    ) -> Result<Extras>;

    /// Appends or overrides `fields` with `extras` and returns any replaced file column names.
    ///
    /// # Errors
    /// Returns an error if a `filename` column conflicts with an existing column.
    fn add_extras(&self, fields: &mut Vec<Field>, extras: &Extras) -> Result<Vec<String>>;

    /// Loads and decompresses a JSON file as UTF-8 text.
    ///
    /// # Errors
    /// Returns an IO or invalid-input error if reading, decompression, or UTF-8 validation fails.
    fn json_text(&self, path: &str, compression: FileCompression) -> Result<String>;
}

#[derive(Debug)]
struct UnregisteredFormatInspector;

fn unregistered_inspector_error() -> Error {
    Error::internal(
        "no default FormatInspector registered; initialize brew-engine or call \
         brew_storage::format::register_default_format_inspector",
    )
}

impl FormatInspector for UnregisteredFormatInspector {
    fn parquet_metadata_fields(&self, _kind: ParquetMetadataKind) -> Vec<Field> {
        Vec::new()
    }

    fn parquet_file_fields(&self, _path: &str) -> Result<Vec<Field>> {
        Err(unregistered_inspector_error())
    }

    fn parquet_footers(&self, _paths: &[String]) -> Result<Footers> {
        Err(unregistered_inspector_error())
    }

    fn parquet_outline(&self, _path: &str) -> Result<Footers> {
        Err(unregistered_inspector_error())
    }

    fn csv_given(&self, _options: &[(&str, Value)]) -> Result<Given> {
        Err(unregistered_inspector_error())
    }

    fn csv_fields(&self, _paths: &[String], _given: Given) -> Result<(Vec<Field>, usize)> {
        Err(unregistered_inspector_error())
    }

    fn csv_file_fields(&self, _path: &str, _given: Given) -> Result<Vec<Field>> {
        Err(unregistered_inspector_error())
    }

    fn csv_file_empty(&self, _path: &str, _given: Given) -> Result<bool> {
        Err(unregistered_inspector_error())
    }

    fn csv_candidates(
        &self,
        _value: &Value,
        _read: &mut dyn FnMut(&str) -> Result<LogicalType>,
    ) -> Result<Vec<LogicalType>> {
        Err(unregistered_inspector_error())
    }

    fn extras(
        &self,
        _options: &[(&str, Value)],
        _paths: &[String],
        _types: &[(String, LogicalType)],
    ) -> Result<Extras> {
        Err(unregistered_inspector_error())
    }

    fn add_extras(&self, _fields: &mut Vec<Field>, _extras: &Extras) -> Result<Vec<String>> {
        Err(unregistered_inspector_error())
    }

    fn json_text(&self, _path: &str, _compression: FileCompression) -> Result<String> {
        Err(unregistered_inspector_error())
    }
}

static DEFAULT_FORMAT_INSPECTOR: OnceLock<Arc<dyn FormatInspector>> = OnceLock::new();
static UNREGISTERED_FORMAT_INSPECTOR: UnregisteredFormatInspector = UnregisteredFormatInspector;

/// Registers the process-wide default [`FormatInspector`] (typically called once by `brew-engine`).
///
/// Subsequent calls are ignored once an inspector has been registered.
pub fn register_default_format_inspector(inspector: Arc<dyn FormatInspector>) {
    let _ = DEFAULT_FORMAT_INSPECTOR.set(inspector);
}

/// Returns the process-wide default [`FormatInspector`], or a fallback that reports a clear error
/// if no inspector has been registered yet.
#[must_use]
pub fn default_format_inspector() -> &'static dyn FormatInspector {
    DEFAULT_FORMAT_INSPECTOR
        .get()
        .map_or(&UNREGISTERED_FORMAT_INSPECTOR as &'static dyn FormatInspector, Arc::as_ref)
}
