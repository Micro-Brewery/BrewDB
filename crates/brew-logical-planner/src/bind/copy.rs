//! Binding of `COPY ... TO` statements into a typed [`CopyTo`] descriptor.
//!
//! Reads and validates format-specific options into [`CopyFormatOptions`] (`Csv`, `Json`, or
//! `Parquet`) alongside partitioning and file-rotation options in [`Partitioned`].

use brew_catalog::Catalog;
use brew_common::{Error, LogicalType, Result, Session, Value};
use brew_parser::NONE;
use brew_parser::ast::{self, Ast};
use brew_storage::format::{
    CopyFormatOptions, CsvWriteOptions, JsonWriteOptions, ParquetWriteOptions,
};
use brew_vector::compress::Codec;

use crate::bind::binder::Binder;
use crate::bind::parameters::BindingContext;
use crate::bind::partition::Partitioned;
use crate::plan::Plan;

/// A bound `COPY ... TO` statement with typed format options and optional partitioning/rotation.
///
/// The CSV defaults are the pin's: a header line, a comma, a double quote that is its own escape,
/// and a null written as nothing at all. The escape does not follow the quote, so `QUOTE ''''`
/// alone still escapes with a double quote, which is what the pin writes.
#[derive(Debug)]
pub struct CopyTo {
    /// The query whose rows are written.
    pub plan: Plan,
    /// The target file or directory path.
    pub path: String,
    /// Typed format-specific write options (`Csv`, `Json`, or `Parquet`).
    pub format: CopyFormatOptions,
    /// How the rows are split over files, which by default they are not.
    pub partitioned: Partitioned,
}

/// The type and the value one `COPY ... TO` option was written as.
pub(crate) struct Written {
    pub(crate) ty: LogicalType,
    pub(crate) value: Option<Value>,
    /// Why `FIELD_IDS` did not bind or did not fold, which is the error the pin gives for it.
    pub(crate) failed: Option<Error>,
}

impl Written {
    /// Whether the option was written as a NULL of any type.
    fn null(&self) -> bool {
        self.value.as_ref().is_some_and(Value::is_null)
    }
}

/// Binds a `COPY ... TO` statement's options and validates them against the query's output
/// columns (`names`, `types`).
pub(crate) fn bind_copy_to(
    ast: &Ast,
    copy: &ast::CopyTo,
    catalog: &Catalog,
    parameters: &BindingContext<'_>,
    session: &Session,
    names: &[String],
    types: &[LogicalType],
    plan: Plan,
) -> Result<CopyTo> {
    let typed = copy_values(ast, copy, catalog, parameters, session);
    copy_to(copy, &typed, names, types, plan)
}

/// What each option of a `COPY ... TO` was written as, for the checks the pin makes of an option's
/// type before it reads the value. One written bare, as a word, or as anything that does not bind
/// over no rows has none and is read from its text.
///
/// `FIELD_IDS` is bound with a name that is no column read as the string it spells, the way the
/// pin binds it, and keeps the error of a value that does not bind or fold, which the pin gives.
fn copy_values(
    ast: &Ast,
    copy: &ast::CopyTo,
    catalog: &Catalog,
    parameters: &BindingContext<'_>,
    session: &Session,
) -> Vec<Option<Written>> {
    let written = |name: &str, expr: ast::ExprRef| {
        if expr == NONE {
            return None;
        }
        let ids = name == "field_ids";
        let mut binder = Binder::with_context(catalog, parameters, session);
        binder.identifiers_as_strings = ids;
        let bound = match binder.bind_expr(ast, expr, &crate::bind::scope::Scope::empty()) {
            Ok(bound) => bound,
            Err(error) if ids => {
                return Some(Written { ty: LogicalType::Null, value: None, failed: Some(error) });
            }
            Err(_) => return None,
        };
        let ty = binder.plan().expr_type(bound).clone();
        let (value, failed) = match crate::bind::fold::value_of(binder.plan(), bound) {
            Ok(value) => (value, None),
            Err(error) => (None, ids.then_some(error)),
        };
        Some(Written { ty, value, failed })
    };
    copy.options.iter().zip(&copy.values).map(|((name, _), &expr)| written(name, expr)).collect()
}

/// The options of a JSON `COPY ... TO`, the ones the pin takes whether or not this does.
const JSON_OPTIONS: [&str; 19] = [
    "format",
    "array",
    "dateformat",
    "date_format",
    "timestampformat",
    "timestamp_format",
    "compression",
    "encoding",
    "per_thread_output",
    "file_size_bytes",
    "partition_by",
    "overwrite",
    "overwrite_or_ignore",
    "filename_pattern",
    "file_extension",
    "use_tmp_file",
    "return_files",
    "write_partition_columns",
    "preserve_order",
];

/// Refuses an option written as NULL, or as a value of a type other than the string an option
/// that names something takes, in the pin's words and in the pin's order.
///
/// A JSON `COPY` looks at a bare `NULL` first, for every option it knows, and says so in its own
/// words. A NULL of a written type, and a NULL for the other formats, is refused before the format
/// sees it. A file name pattern and a compression are cast to a string before the format sees them,
/// and the pin calls any other type one that could not be cast.
fn refuse_written(copy: &ast::CopyTo, typed: &[Option<Written>], format: &str) -> Result<()> {
    let options = || copy.options.iter().map(|(name, _)| name.as_str()).zip(typed);
    let json = format == "json";
    let bare = |written: &Written| written.null() && written.ty == LogicalType::Null;
    if json {
        for (name, written) in options() {
            if written.as_ref().is_some_and(bare) && JSON_OPTIONS.contains(&name) {
                return Err(Error::binder(format!(
                    "COPY (FORMAT JSON) parameter \"{name}\" cannot be NULL."
                )));
            }
        }
    }
    for (name, written) in options() {
        let Some(written) = written else { continue };
        // A bare NULL for `HEADER` is refused here for every format, before JSON says it does
        // not know the option.
        // `KV_METADATA` and `FIELD_IDS` take any type and refuse a NULL for not being a struct.
        if written.null()
            && (!json || !bare(written) || name == "header")
            && !matches!(name, "partition_by" | "kv_metadata" | "field_ids")
        {
            return Err(Error::binder(format!(
                "NULL is not supported as a valid option for COPY option \"{name}\""
            )));
        }
    }
    for (name, written) in options() {
        let Some(written) = written else { continue };
        if !written.null()
            && written.ty != LogicalType::Varchar
            && (matches!(name, "filename_pattern" | "compression")
                || (matches!(name, "parquet_version" | "codec") && format == "parquet"))
        {
            let value = written.value.as_ref().map(Value::to_string).unwrap_or_default();
            return Err(Error::invalid_input(format!(
                "Copy option \"{name}\" expected an argument of type VARCHAR - the argument \
                 \"{value}\" of type {} could not be cast as this type",
                written.ty
            )));
        }
    }
    if json {
        for (name, written) in options() {
            let Some(written) = written else { continue };
            let named = matches!(
                name,
                "dateformat"
                    | "date_format"
                    | "timestampformat"
                    | "timestamp_format"
                    | "file_extension"
            );
            if named && !written.null() && written.ty != LogicalType::Varchar {
                return Err(Error::binder(format!(
                    "COPY (FORMAT JSON) parameter \"{name}\" expects a VARCHAR argument, but got \
                     {}.",
                    written.ty
                )));
            }
        }
    }
    Ok(())
}

/// Reads the options of a `COPY ... TO` against the format they are for.
///
/// CSV, JSON and Parquet are written, the format picked by the file's extension unless `FORMAT`
/// names one. An option the pin takes and this does not is refused by name, and one the pin does
/// not take either gets the first line of its refusal.
fn copy_to(
    copy: &ast::CopyTo,
    typed: &[Option<Written>],
    names: &[String],
    types: &[LogicalType],
    plan: Plan,
) -> Result<CopyTo> {
    let lowered = copy.path.to_ascii_lowercase();
    let mut format_name = if lowered.ends_with(".parquet") {
        "parquet"
    } else if [".json", ".ndjson", ".jsonl"].iter().any(|end| lowered.ends_with(end)) {
        "json"
    } else {
        "csv"
    }
    .to_string();
    if let Some((_, Some(written))) = copy.options.iter().rev().find(|(name, _)| name == "format") {
        format_name = written.trim_matches('\'').to_ascii_lowercase();
    }
    if !matches!(format_name.as_str(), "csv" | "json" | "parquet") {
        return Err(Error::catalog(format!(
            "Copy Function with name {format_name} does not exist!"
        )));
    }
    refuse_written(copy, typed, &format_name)?;
    let (partitioned, rest) =
        crate::bind::partition::partitioning(copy, typed, names, &format_name)?;
    let format = match format_name.as_str() {
        "json" => CopyFormatOptions::Json(json_options(&rest)?),
        "parquet" => {
            let mut options = parquet_options(&rest)?;
            options.kv_metadata = kv_metadata(copy, typed)?;
            parquet_limits(copy, typed, &mut options)?;
            // The ids are for the columns that go in the files, which leaves out the ones that
            // pick the directory unless they are written too.
            let written_cols = (0..names.len()).filter(|column| {
                partitioned.write_columns || !partitioned.columns.contains(column)
            });
            let (written_names, written_types): (Vec<_>, Vec<_>) = written_cols
                .map(|column| (names[column].clone(), types[column].clone()))
                .unzip();
            for ((name, text), written) in copy.options.iter().zip(typed) {
                if name == "field_ids" {
                    let word = text.as_ref().map(|text| Written {
                        ty: LogicalType::Varchar,
                        value: Some(Value::Varchar(text.trim_matches('\'').to_string())),
                        failed: None,
                    });
                    let written = written.as_ref().or(word.as_ref());
                    options.field_ids =
                        crate::bind::field_ids::field_ids(written, &written_names, &written_types)?;
                }
            }
            CopyFormatOptions::Parquet(options)
        }
        _ => CopyFormatOptions::Csv(csv_options(&rest)?),
    };
    Ok(CopyTo { plan, path: copy.path.clone(), format, partitioned })
}

/// The range of `COMPRESSION_LEVEL` the pin takes, which is the range of levels zstd has.
const LEAST_LEVEL: i64 = -131_072;
const MOST_LEVEL: i64 = 22;

/// The Parquet dictionary, page and bloom filter options, each cast to the type the pin casts it
/// to and checked the way the pin checks it.
fn parquet_limits(
    copy: &ast::CopyTo,
    typed: &[Option<Written>],
    out: &mut ParquetWriteOptions,
) -> Result<()> {
    let (mut bloom, mut ratio) = (true, 0.01);
    for ((name, text), written) in copy.options.iter().zip(typed) {
        let ty = match name.as_str() {
            "dictionary_size_limit" => LogicalType::BigInt,
            "string_dictionary_page_size_limit" | "data_page_size_limit" => LogicalType::UBigInt,
            "write_bloom_filter" => LogicalType::Boolean,
            "bloom_filter_false_positive_ratio" => LogicalType::Double,
            "compression_level" => LogicalType::BigInt,
            _ => continue,
        };
        // A boolean option may be written bare, and the Parquet writer is the one to refuse it.
        if text.is_none() && ty == LogicalType::Boolean {
            return Err(Error::binder(format!(
                "{} requires exactly one argument",
                name.to_ascii_uppercase()
            )));
        }
        let Some(text) = text else {
            return Err(Error::invalid_input(format!(
                "Copy option \"{name}\" requires an argument of type {ty}"
            )));
        };
        let (value, from) = match written {
            Some(Written { ty, value: Some(value), .. }) => (value.clone(), ty.clone()),
            _ => (Value::Varchar(text.clone()), LogicalType::Varchar),
        };
        let number = match brew_functions::common::cast::cast_value(&value, &ty, false) {
            Ok(Value::BigInt(number)) => i128::from(number),
            Ok(Value::UBigInt(number)) => i128::from(number),
            Ok(Value::Boolean(on)) => {
                bloom = on;
                continue;
            }
            Ok(Value::Double(number)) => {
                if number.is_nan() || number <= 0.0 {
                    return Err(Error::binder(
                        "bloom_filter_false_positive_ratio must be greater than 0",
                    ));
                }
                ratio = number;
                continue;
            }
            _ => {
                return Err(Error::invalid_input(format!(
                    "Copy option \"{name}\" expected an argument of type {ty} - the argument \
                     \"{text}\" of type {from} could not be cast as this type"
                )));
            }
        };
        match name.as_str() {
            "compression_level" => {
                if !(i128::from(LEAST_LEVEL)..=i128::from(MOST_LEVEL)).contains(&number) {
                    return Err(Error::binder(format!(
                        "Compression level must be between {LEAST_LEVEL} and {MOST_LEVEL}"
                    )));
                }
                out.compression_level = Some(number as i64);
            }
            "dictionary_size_limit" => {
                if number < 0 {
                    return Err(Error::binder(
                        "dictionary_size_limit must be greater than 0 or 0 to disable",
                    ));
                }
                out.dictionary_size_limit = Some(number as u64);
            }
            "string_dictionary_page_size_limit" => {
                if number == 0 || number > i128::from(ParquetWriteOptions::MOST_STRING_DICTIONARY) {
                    return Err(Error::binder(format!(
                        "string_dictionary_page_size_limit cannot be 0 and must be less than or \
                         equal to {}",
                        ParquetWriteOptions::MOST_STRING_DICTIONARY
                    )));
                }
                out.string_dictionary_page_size_limit = number as u64;
            }
            _ => {
                if number == 0 || number > i128::from(ParquetWriteOptions::MOST_DATA_PAGE) {
                    return Err(Error::binder(format!(
                        "data_page_size_limit cannot be 0 and must be less than or equal to {}",
                        ParquetWriteOptions::MOST_DATA_PAGE
                    )));
                }
                out.data_page_size_limit = number as u64;
            }
        }
    }
    out.bloom_filter_false_positive_ratio = bloom.then_some(ratio);
    if out.compression_level.is_some() && out.compression != Codec::Zstd {
        return Err(Error::binder(
            "Compression level is only supported for the ZSTD compression codec",
        ));
    }
    Ok(())
}

/// The key value pairs of a Parquet `KV_METADATA`: a field of the struct each, with a blob as its
/// bytes and any other value as its text, which is how the pin writes them.
fn kv_metadata(copy: &ast::CopyTo, typed: &[Option<Written>]) -> Result<Vec<(String, Vec<u8>)>> {
    let mut pairs = Vec::new();
    for ((name, _), written) in copy.options.iter().zip(typed) {
        if name != "kv_metadata" {
            continue;
        }
        let Some(written) =
            written.as_ref().filter(|written| matches!(written.ty, LogicalType::Struct(_)))
        else {
            return Err(Error::binder("Expected kv_metadata argument to be a STRUCT"));
        };
        let Some(Value::Struct(fields)) = &written.value else {
            return Err(Error::not_implemented(
                "COPY TO with a KV_METADATA struct that is not a constant is not supported yet",
            ));
        };
        pairs.clear();
        for (key, value) in fields {
            let bytes = match value {
                Value::Blob(bytes) => bytes.clone(),
                Value::Null => b"NULL".to_vec(),
                other => {
                    match brew_functions::common::cast::cast_value(
                        other,
                        &LogicalType::Varchar,
                        false,
                    )? {
                        Value::Varchar(text) => text.into_bytes(),
                        cast => cast.to_string().into_bytes(),
                    }
                }
            };
            pairs.push((key.clone(), bytes));
        }
    }
    Ok(pairs)
}

/// Reads the options of a `COPY ... TO` a CSV file.
fn csv_options(copy: &ast::CopyTo) -> Result<CsvWriteOptions> {
    let mut out = CsvWriteOptions::default();
    for (name, value) in &copy.options {
        let text = || {
            value.clone().ok_or_else(|| {
                Error::binder(format!("\"{name}\" expects a single argument as a string value"))
            })
        };
        match name.as_str() {
            "format" => {}
            "header" => {
                out.header = match value.as_deref().map(str::to_ascii_lowercase).as_deref() {
                    None | Some("true" | "1" | "on") => true,
                    Some("false" | "0" | "off") => false,
                    Some(other) => {
                        return Err(Error::binder(format!(
                            "\"header\" expects a boolean value, not {other}"
                        )));
                    }
                };
            }
            // The pin reads `'\t'` as a tab here, and only here.
            "delimiter" | "delim" | "sep" => {
                out.delimiter = text()?.replace("\\t", "\t");
            }
            "quote" => out.quote = text()?,
            "escape" => out.escape = text()?,
            "null" | "nullstr" => out.null = text()?,
            "force_quote" => {
                let written = text()?;
                let written = written.trim();
                let list = written.strip_prefix('(').and_then(|rest| rest.strip_suffix(')'));
                let list = list.unwrap_or(written);
                if list.trim() == "*" {
                    out.force_quote_all = true;
                } else {
                    for column in list.split(',') {
                        let column = column.trim();
                        let unquoted =
                            column.strip_prefix('"').and_then(|rest| rest.strip_suffix('"'));
                        out.force_quote.push(unquoted.unwrap_or(column).to_string());
                    }
                }
            }
            "compression" | "dateformat" | "date_format" | "timestampformat"
            | "timestamp_format" | "new_line" | "prefix" | "suffix" | "preserve_order"
            | "encoding" => {
                return Err(Error::not_implemented(format!(
                    "COPY TO with the option {name} is not supported yet"
                )));
            }
            // A comment is something to skip when reading, and the pin takes one when writing too
            // and writes none.
            "comment" => {}
            "force_not_null" => {
                return Err(Error::invalid_input(
                    "Option \"force_not_null\" is not supported for writing - only for reading",
                ));
            }
            _ => {
                return Err(Error::not_implemented(format!(
                    "Unrecognized option \"{name}\" for csv"
                )));
            }
        }
    }
    if out.delimiter.is_empty() {
        return Err(Error::binder("The delimiter option cannot be empty"));
    }
    Ok(out)
}

/// Reads the options of a `COPY ... TO` a JSON file, which is one object a line unless `ARRAY`
/// asks for one array of them.
fn json_options(copy: &ast::CopyTo) -> Result<JsonWriteOptions> {
    let mut out = JsonWriteOptions::default();
    for (name, value) in &copy.options {
        match name.as_str() {
            "format" => {}
            "array" => {
                out.array = match value.as_deref().map(str::to_ascii_lowercase).as_deref() {
                    None | Some("true" | "t" | "1" | "on" | "y" | "yes") => true,
                    Some("false" | "f" | "0" | "off" | "n" | "no") => false,
                    Some(_) => {
                        let written = value.as_deref().unwrap_or_default();
                        return Err(Error::invalid_input(format!(
                            "Failed to cast value: Could not convert string '{written}' to BOOL"
                        )));
                    }
                };
            }
            "dateformat" | "date_format" => out.date_format = Some(json_format(name, value)?),
            "timestampformat" | "timestamp_format" => {
                out.timestamp_format = Some(json_format(name, value)?);
            }
            "encoding" => {
                return Err(Error::invalid_input(
                    "Option \"encoding\" is not supported for writing - only for reading",
                ));
            }
            "compression" | "preserve_order" => {
                return Err(Error::not_implemented(format!(
                    "COPY TO with the option {name} is not supported yet"
                )));
            }
            // The pin quotes the names of the options that have a spelling of their own in the
            // grammar, and only those.
            "header" | "delimiter" | "quote" | "escape" => {
                return Err(Error::binder(format!(
                    "Unknown option for COPY ... TO ... (FORMAT JSON): \"{name}\"."
                )));
            }
            _ => {
                return Err(Error::binder(format!(
                    "Unknown option for COPY ... TO ... (FORMAT JSON): {name}."
                )));
            }
        }
    }
    Ok(out)
}

/// The format a `DATEFORMAT` or a `TIMESTAMPFORMAT` of a JSON `COPY` names, checked the way the
/// pin checks it before a row is written.
fn json_format(name: &str, value: &Option<String>) -> Result<String> {
    let Some(format) = value else {
        return Err(Error::binder(format!(
            "COPY (FORMAT JSON) parameter \"{name}\" expects a single argument."
        )));
    };
    if format.eq_ignore_ascii_case("null") {
        return Err(Error::binder(format!(
            "COPY (FORMAT JSON) parameter \"{name}\" cannot be NULL."
        )));
    }
    brew_functions::kernels::strftime::Format::parse(format)?;
    Ok(format.clone())
}

/// Reads the options of a `COPY ... TO` a Parquet file, which are the codec, the row group size
/// and the version.
fn parquet_options(copy: &ast::CopyTo) -> Result<ParquetWriteOptions> {
    let mut out = ParquetWriteOptions::default();
    for (name, value) in &copy.options {
        let written = value.as_deref().unwrap_or_default().trim_matches('\'');
        match name.as_str() {
            // `KV_METADATA`, `FIELD_IDS` and the limits are read from their bound values in
            // `copy_to`, and `DICTIONARY_COMPRESSION_RATIO_THRESHOLD` is one the pin takes and no
            // longer uses.
            "format"
            | "kv_metadata"
            | "field_ids"
            | "dictionary_size_limit"
            | "string_dictionary_page_size_limit"
            | "data_page_size_limit"
            | "write_bloom_filter"
            | "bloom_filter_false_positive_ratio"
            | "compression_level"
            | "dictionary_compression_ratio_threshold" => {}
            "compression" | "codec" => {
                if value.is_none() {
                    return Err(Error::invalid_input(format!(
                        "Copy option \"{name}\" requires an argument of type VARCHAR"
                    )));
                }
                let codec = written.to_ascii_lowercase();
                out.compression = match codec.as_str() {
                    "uncompressed" => Codec::Uncompressed,
                    "snappy" => Codec::Snappy,
                    "gzip" => Codec::Gzip,
                    "brotli" => Codec::Brotli,
                    "lz4" | "lz4_raw" => Codec::Lz4Raw,
                    "zstd" => Codec::Zstd,
                    _ => {
                        return Err(Error::binder(format!(
                            "Expected \"{name}\" argument to be any of [uncompressed, brotli, \
                             gzip, snappy, lz4, lz4_raw or zstd]"
                        )));
                    }
                };
            }
            "row_group_size" => {
                out.row_group_size = written.parse().map_err(|_| {
                    Error::invalid_input(format!(
                        "Copy option \"row_group_size\" expected an argument of type UBIGINT - the \
                         argument \"{written}\" of type VARCHAR could not be cast as this type"
                    ))
                })?;
                out.row_group_size = out.row_group_size.max(1);
            }
            "parquet_version" => {
                if value.is_none() {
                    return Err(Error::invalid_input(
                        "Copy option \"parquet_version\" requires an argument of type VARCHAR",
                    ));
                }
                out.parquet_version = match written.to_ascii_uppercase().as_str() {
                    "V1" => 1,
                    "V2" => 2,
                    _ => return Err(Error::binder("Expected parquet_version 'V1' or 'V2'")),
                };
            }
            "row_group_size_bytes" | "geoparquet_version" | "preserve_order" => {
                return Err(Error::not_implemented(format!(
                    "COPY TO with the option {name} is not supported yet"
                )));
            }
            _ => {
                return Err(Error::not_implemented(format!(
                    "Unrecognized option \"{name}\" for parquet"
                )));
            }
        }
    }
    Ok(out)
}
