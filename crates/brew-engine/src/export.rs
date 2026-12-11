//! Runtime orchestration for `COPY ... TO`: single-file temporary-file replacement, directory
//! layout, Hive partitioning, file-size / batch / per-thread rotation, and `RETURN_STATS`
//! reporting.
//!
//! Format-specific encoding (CSV, JSON, Parquet) and Hive key/value percent-encoding live in
//! `brew-formats` and are invoked through [`brew_storage::format::default_format_inspector`].

use std::cmp::Ordering;
use std::collections::HashMap;
use std::fs::File;
use std::path::Path;

use brew_common::{Error, Field, LogicalType, Memory, Result, SessionTimeZone, Value};
use brew_functions::common::cast::{cast_in_time_zone, cast_value};
use brew_functions::common::compare::order_with_nulls;
use brew_logical_planner::bind::{CopyTo, Existing, NamePiece};
use brew_storage::format::{FormatWriter, WrittenColumnStats, default_format_inspector};
use brew_vector::{Chunk, Vector};

use crate::QueryResult;

/// How many rows a batch holds. The pin counts the batches of a file in these and closes a file
/// only between two of them.
const BATCH: usize = 2048;

/// One file a `COPY ... TO` wrote, with what `RETURN_FILES` and `RETURN_STATS` report of it.
pub(crate) struct Wrote {
    pub(crate) path: String,
    pub(crate) rows: usize,
    /// How many bytes the file holds.
    pub(crate) size: u64,
    /// How many bytes a Parquet file's footer metadata takes, and 0 for the other formats.
    pub(crate) footer: u64,
    /// For a Parquet file, what each column holds.
    pub(crate) columns: Vec<WrittenColumnStats>,
    /// For a Parquet file, how many row groups it has.
    pub(crate) row_groups: usize,
    /// The partition columns and their values cast to `VARCHAR`, for a partitioned `COPY`.
    pub(crate) partition: Option<Vec<(String, Value)>>,
}

/// File-name inputs borrow the connection's generator; writing never creates a SQL RNG of its own.
#[derive(Debug, Clone, Copy)]
struct FileNames<'a> {
    zone: SessionTimeZone,
    random: &'a brew_common::random::Generator,
}

/// Writes the rows of `result` the way `copy` asks, to the one file or to a directory of them,
/// and answers how many there were and the files, in the order they were written.
pub(crate) fn write(
    copy: &CopyTo,
    result: &QueryResult,
    zone: SessionTimeZone,
    threads: usize,
    random: &brew_common::random::Generator,
) -> Result<(usize, Vec<Wrote>)> {
    let file_names = FileNames { zone, random };
    let split = &copy.partitioned;
    let mut files = Vec::new();
    if split.skip_empty && result.is_empty() {
        return Ok((0, files));
    }
    if !split.directory() {
        return Ok((write_one(copy, result, zone, &mut files)?, files));
    }
    let root = Path::new(&copy.path);
    match split.existing {
        Existing::Refuse if holds_files(root) => {
            return Err(Error::io(format!(
                "Directory \"{}\" is not empty! Enable OVERWRITE option to overwrite files",
                copy.path
            )));
        }
        Existing::Overwrite => remove_files(root)?,
        _ => {}
    }
    make_directory(root)?;
    let rows = if split.columns.is_empty() {
        write_files(copy, root, 0, result, file_names, threads, &mut files)?
    } else {
        write_partitioned(copy, root, result, file_names, &mut files)?
    };
    Ok((rows, files))
}

/// Leaves the one file `copy` names the way the pin does when the query fails. The pin opens the
/// file before the first row comes, so with `USE_TMP_FILE` off a file that was there is left
/// empty, and otherwise the query never touched it. The pin leaves a CSV file the names of its
/// header without the line break after them, which this does not.
pub(crate) fn query_failed(copy: &CopyTo) {
    let target = Path::new(&copy.path);
    let split = &copy.partitioned;
    if !split.directory() && split.use_tmp_file == Some(false) && target.is_file() {
        let _ = File::create(target);
    }
}

/// Writes the rows of `result` to the one file `copy` names, adds it to `files` and answers how
/// many rows there were.
///
/// Over a file that is there already, the pin writes a file named `tmp_` and the name beside it
/// and moves that over the old one at the end, unless `USE_TMP_FILE` is off, so a `COPY` that
/// fails leaves the old file as it was. A file the `COPY` made is removed when it fails.
fn write_one(
    copy: &CopyTo,
    result: &QueryResult,
    zone: SessionTimeZone,
    files: &mut Vec<Wrote>,
) -> Result<usize> {
    let target = Path::new(&copy.path);
    let existed = target.is_file();
    let temporary = copy.partitioned.use_tmp_file.unwrap_or(existed) && copy.path != "/dev/stdout";
    let path = match target.file_name() {
        Some(name) if temporary => {
            let name = format!("tmp_{}", name.to_string_lossy());
            target.with_file_name(name).to_string_lossy().into_owned()
        }
        _ => copy.path.clone(),
    };
    let wrote = (|| {
        let mut sink = Sink::open(copy, &path, result, zone)?;
        sink.write(result.chunks())?;
        sink.finish(files)
    })();
    let rows = match wrote {
        Ok(rows) => rows,
        Err(error) => {
            if path != copy.path || !existed {
                let _ = std::fs::remove_file(&path);
            }
            return Err(error);
        }
    };
    if path != copy.path {
        std::fs::rename(&path, target).map_err(|error| {
            Error::io(format!("Could not rename \"{path}\" to \"{}\": {error}", copy.path))
        })?;
        if let Some(file) = files.last_mut() {
            file.path.clone_from(&copy.path);
        }
    }
    Ok(rows)
}

/// What a `COPY ... TO` with `RETURN_STATS` answers: a row for each file, with its rows, its size,
/// the size of its footer, what each column holds, the partition it is of and how many row groups
/// it has, which is what the pin reports for a Parquet file.
pub(crate) fn statistics(files: Vec<Wrote>) -> Result<QueryResult> {
    let text = LogicalType::Varchar;
    let stats = LogicalType::map(text.clone(), text.clone());
    let types = vec![
        text.clone(),
        LogicalType::UBigInt,
        LogicalType::UBigInt,
        LogicalType::UBigInt,
        LogicalType::map(text.clone(), stats.clone()),
        stats.clone(),
        LogicalType::map(text.clone(), LogicalType::Variant),
    ];
    // The statistics are keyed in order, the way the pin reports them, and the partition columns
    // come in the order they were named.
    let map = |value: &LogicalType, entries: Vec<(Value, Value)>| Value::Map {
        key: Box::new(text.clone()),
        value: Box::new(value.clone()),
        entries,
    };
    let mut rows = vec![Vec::with_capacity(files.len()); types.len()];
    for file in files {
        let mut columns = Vec::with_capacity(file.columns.len());
        for column in &file.columns {
            let mut entries = vec![
                ("column_size_bytes", column.size.to_string()),
                ("null_count", column.nulls.to_string()),
                ("num_values", column.values.to_string()),
            ];
            // A float column counts its NaNs over every row group, as the corpus expects of a
            // DuckDB newer than the pin, which only kept the last group's has_nan and had no
            // nan_count. A column with no values has neither, as in the pin.
            if let Some(nans) = column.nans.filter(|_| column.values > 0) {
                entries.push(("has_nan", (nans > 0).to_string()));
                entries.push(("nan_count", nans.to_string()));
            }
            if let (Some(min), Some(max)) = (&column.min, &column.max) {
                entries.push(("min", bound_text(min)?));
                entries.push(("min_is_exact", column.min_exact.to_string()));
                entries.push(("max", bound_text(max)?));
                entries.push(("max_is_exact", column.max_exact.to_string()));
            }
            entries.sort_unstable_by_key(|&(key, _)| key);
            let entries = entries
                .into_iter()
                .map(|(key, value)| (Value::Varchar(key.into()), Value::Varchar(value)))
                .collect();
            let quoted: Vec<String> = column
                .path
                .iter()
                .map(|name| format!("\"{}\"", name.replace('"', "\"\"")))
                .collect();
            let name = quoted.join(".");
            columns.push((Value::Varchar(name), map(&text, entries)));
        }
        columns.sort_by_key(|(name, _)| name.to_string());
        let partition = file.partition.map(|keys| {
            let entries = keys.into_iter().map(|(key, value)| (Value::Varchar(key), value));
            map(&text, entries.collect())
        });
        let groups = u64::try_from(file.row_groups).unwrap_or(u64::MAX);
        let groups = cast_value(&Value::UBigInt(groups), &LogicalType::Variant, false)?;
        let row = [
            Value::Varchar(file.path),
            Value::UBigInt(u64::try_from(file.rows).unwrap_or(u64::MAX)),
            Value::UBigInt(file.size),
            Value::UBigInt(file.footer),
            map(&stats, columns),
            partition.unwrap_or(Value::Null),
            map(&LogicalType::Variant, vec![(Value::Varchar("row_group_count".into()), groups)]),
        ];
        for (column, value) in rows.iter_mut().zip(row) {
            column.push(value);
        }
    }
    let vectors = types
        .iter()
        .zip(&rows)
        .map(|(ty, values)| Vector::from_values(ty.clone(), values))
        .collect::<Result<Vec<_>>>()?;
    let names = [
        "filename",
        "count",
        "file_size_bytes",
        "footer_size_bytes",
        "column_statistics",
        "partition_keys",
        "extra_info",
    ];
    Ok(QueryResult::new(
        names.map(str::to_owned).to_vec(),
        types,
        vec![Chunk::new(vectors)?],
        Memory::unlimited().reservation(),
    ))
}

/// A bound of a column as the pin reports it: a bool is 1 or 0 and a blob is its bytes in hex. A
/// long string or blob comes already cut by the writer, the way the file's bounds are.
fn bound_text(value: &Value) -> Result<String> {
    Ok(match value {
        Value::Boolean(on) => u8::from(*on).to_string(),
        Value::Blob(bytes) => hex(bytes),
        other => match cast_value(other, &LogicalType::Varchar, false)? {
            Value::Varchar(text) => text,
            cast => cast.to_string(),
        },
    })
}

/// Bytes in upper case hex, two digits a byte.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02X}")).collect()
}

/// Makes a directory and the ones above it.
fn make_directory(path: &Path) -> Result<()> {
    std::fs::create_dir_all(path).map_err(|error| {
        Error::io(format!("Failed to create directory \"{}\": {error}", path.display()))
    })
}

/// Writes the rows of `result` into `directory`, the files numbered from `first`, adds their paths
/// to `files` and answers how many rows there were.
///
/// When the `COPY` rotates, a file is closed before the next batch once it holds one and has
/// reached the size or the count of batches asked for, so a file is never left empty, where the
/// pin goes on opening empty files for good when a size is below that of an empty file. No rows
/// at all still write the one file.
fn write_files(
    copy: &CopyTo,
    directory: &Path,
    first: usize,
    result: &QueryResult,
    file_names: FileNames<'_>,
    threads: usize,
    files: &mut Vec<Wrote>,
) -> Result<usize> {
    let zone = file_names.zone;
    let split = &copy.partitioned;
    let path = |number: usize| -> Result<String> {
        let name =
            format!("{}.{}", file_name(&split.pattern, number, file_names)?, split.extension);
        Ok(directory.join(name).to_string_lossy().into_owned())
    };
    if split.per_thread && !split.rotates() {
        return write_threads(copy, &path, first, result, zone, threads, files);
    }
    let mut sink = Sink::open(copy, &path(first)?, result, zone)?;
    if !split.rotates() {
        sink.write(result.chunks())?;
        return sink.finish(files);
    }
    let least = copy.format.min_rotation_rows();
    let (mut rows, mut number, mut held) = (0, first, 0);
    for batch in batches(result.chunks(), least)? {
        let full = held > 0
            && (split.file_size.is_some_and(|most| sink.size() >= most)
                || split.batches.is_some_and(|most| held >= most));
        if full {
            rows += sink.finish(files)?;
            number += 1;
            sink = Sink::open(copy, &path(number)?, result, zone)?;
            held = 0;
        }
        sink.write(&batch)?;
        held += 1;
    }
    Ok(rows + sink.finish(files)?)
}

/// Writes the rows of `result` the way `PER_THREAD_OUTPUT` does, a file for each of `threads`
/// that gets rows, each taking the next run of batches, adds their paths to `files` and answers
/// how many rows there were.
///
/// The pin writes a file for each thread that ends up with rows, so how many there are depends on
/// how its scan was split, and a source that one thread reads, such as `range`, gives it one file.
/// Here the batches are shared out evenly, which gives the same rows in as many files as threads,
/// at most, and one file for no rows.
fn write_threads(
    copy: &CopyTo,
    path: &dyn Fn(usize) -> Result<String>,
    first: usize,
    result: &QueryResult,
    zone: SessionTimeZone,
    threads: usize,
    files: &mut Vec<Wrote>,
) -> Result<usize> {
    let batches = batches(result.chunks(), 0)?;
    let each = batches.len().div_ceil(threads.max(1)).max(1);
    let mut runs = batches.chunks(each).peekable();
    if runs.peek().is_none() {
        let sink = Sink::open(copy, &path(first)?, result, zone)?;
        return sink.finish(files);
    }
    let mut rows = 0;
    for (number, run) in (first..).zip(runs) {
        let mut sink = Sink::open(copy, &path(number)?, result, zone)?;
        for batch in run {
            sink.write(batch)?;
        }
        rows += sink.finish(files)?;
    }
    Ok(rows)
}

/// The rows cut into the batches the pin closes a file between: [`BATCH`] rows each, or as many of
/// those as it takes to reach `least` rows, which for Parquet is a row group.
fn batches(chunks: &[Chunk], least: u64) -> Result<Vec<Vec<Chunk>>> {
    let mut out = Vec::new();
    let (mut batch, mut held) = (Vec::new(), 0);
    for chunk in chunks {
        let mut at = 0;
        while at < chunk.len() {
            let take = (BATCH - held % BATCH).min(chunk.len() - at);
            batch.push(if take == chunk.len() {
                chunk.clone()
            } else {
                let columns = chunk.columns().iter().map(|column| column.slice(at, take));
                Chunk::new(columns.collect::<Result<Vec<_>>>()?)?
            });
            at += take;
            held += take;
            if held % BATCH == 0 && held as u64 >= least {
                out.push(std::mem::take(&mut batch));
                held = 0;
            }
        }
    }
    if !batch.is_empty() {
        out.push(batch);
    }
    Ok(out)
}

/// A partition being written: its directory, the values of its columns, the rows it takes from
/// each chunk, and its values as text, which `RETURN_STATS` names it by.
type Partition = (String, Vec<Value>, Vec<Vec<u32>>, Vec<Value>);

/// Writes the rows of `result` split by the values of the partition columns, a directory a
/// column named `column=value`, both percent encoded, with the files in each of the deepest ones.
///
/// The rows of a partition keep their order. A partition's files are numbered from 0 in its own
/// directory, or, with the files side by side, on from the last partition's, the partitions in the
/// order of their values, a column at a time with a NULL last, which is how the pin numbers them.
fn write_partitioned(
    copy: &CopyTo,
    root: &Path,
    result: &QueryResult,
    file_names: FileNames<'_>,
    files: &mut Vec<Wrote>,
) -> Result<usize> {
    let zone = file_names.zone;
    let split = &copy.partitioned;
    let names = result.names();
    let chunks = result.chunks();
    let inspector = default_format_inspector();
    let mut found: HashMap<String, usize> = HashMap::new();
    let mut partitions: Vec<Partition> = Vec::new();
    for (at, chunk) in chunks.iter().enumerate() {
        let mut keys = Vec::with_capacity(split.columns.len());
        for &column in &split.columns {
            let vector = chunk.column(column)?;
            keys.push(cast_in_time_zone(vector, &LogicalType::Varchar, false, Some(zone))?);
        }
        // row at a time: a partition is named by the text of its row's key values, so each row
        // builds its directory name and is looked up by it.
        for row in 0..chunk.len() {
            let mut directory = String::new();
            let mut texts = Vec::with_capacity(keys.len());
            for (key, &column) in keys.iter().zip(&split.columns) {
                if !directory.is_empty() {
                    directory.push('/');
                }
                directory.push_str(&inspector.hive_encode_segment(&names[column]));
                directory.push('=');
                let text = key.try_value_at(row)?;
                match &text {
                    Value::Null => directory.push_str(&inspector.hive_encode_value(None)),
                    Value::Varchar(text) => {
                        directory.push_str(&inspector.hive_encode_value(Some(text)));
                    }
                    other => {
                        let rendered = other.to_string();
                        directory.push_str(&inspector.hive_encode_value(Some(&rendered)));
                    }
                }
                texts.push(text);
            }
            let partition = match found.get(&directory) {
                Some(&partition) => partition,
                None => {
                    let values = split
                        .columns
                        .iter()
                        .map(|&column| chunk.column(column)?.try_value_at(row))
                        .collect::<Result<Vec<_>>>()?;
                    found.insert(directory.clone(), partitions.len());
                    let picked = vec![Vec::new(); chunks.len()];
                    partitions.push((directory, values, picked, texts));
                    partitions.len() - 1
                }
            };
            partitions[partition].2[at].push(u32::try_from(row).unwrap_or(u32::MAX));
        }
    }
    let kept = (0..names.len())
        .filter(|column| split.write_columns || !split.columns.contains(column))
        .collect::<Vec<_>>();
    let kept_names = kept.iter().map(|&column| names[column].clone()).collect::<Vec<_>>();
    let kept_types = kept.iter().map(|&column| result.types()[column].clone()).collect::<Vec<_>>();
    if split.flat {
        partitions.sort_by(|(_, left, ..), (_, right, ..)| {
            left.iter()
                .zip(right)
                .map(|(left, right)| {
                    order_with_nulls(left, right, false).unwrap_or(Ordering::Equal)
                })
                .find(|&order| order != Ordering::Equal)
                .unwrap_or(Ordering::Equal)
        });
    }
    let (mut rows, mut next) = (0, 0);
    for (directory, _, picked, texts) in &partitions {
        let mut parts = Vec::new();
        for (chunk, rows) in chunks.iter().zip(picked) {
            if rows.is_empty() {
                continue;
            }
            let columns = kept
                .iter()
                .map(|&column| chunk.column(column)?.gather(rows))
                .collect::<Result<Vec<_>>>()?;
            parts.push(Chunk::new(columns)?);
        }
        let part = QueryResult::new(
            kept_names.clone(),
            kept_types.clone(),
            parts,
            Memory::unlimited().reservation(),
        );
        let (place, first) =
            if split.flat { (root.to_path_buf(), next) } else { (root.join(directory), 0) };
        make_directory(&place)?;
        let before = files.len();
        rows += write_files(copy, &place, first, &part, file_names, 1, files)?;
        next += files.len() - before;
        let keys = split.columns.iter().map(|&column| names[column].clone());
        let keys = keys.zip(texts.iter().cloned()).collect::<Vec<_>>();
        for wrote in &mut files[before..] {
            wrote.partition = Some(keys.clone());
        }
    }
    Ok(rows)
}

/// Whether a directory holds a file at any depth.
fn holds_files(directory: &Path) -> bool {
    let Ok(entries) = std::fs::read_dir(directory) else { return false };
    entries.filter_map(std::io::Result::ok).any(|entry| {
        entry.file_type().is_ok_and(|kind| !kind.is_dir()) || holds_files(&entry.path())
    })
}

/// Removes every file under a directory and leaves the directories, which is what the pin's
/// `OVERWRITE` does.
fn remove_files(directory: &Path) -> Result<()> {
    let Ok(entries) = std::fs::read_dir(directory) else { return Ok(()) };
    for entry in entries.filter_map(std::io::Result::ok) {
        let path = entry.path();
        if entry.file_type().is_ok_and(|kind| kind.is_dir()) {
            remove_files(&path)?;
        } else {
            std::fs::remove_file(&path).map_err(|error| {
                Error::io(format!("Could not remove file \"{}\": {error}", path.display()))
            })?;
        }
    }
    Ok(())
}

/// The name of a file before its extension, from the pieces of a `FILENAME_PATTERN`.
fn file_name(pattern: &[NamePiece], number: usize, context: FileNames<'_>) -> Result<String> {
    let zone = context.zone;
    let mut out = String::new();
    for piece in pattern {
        match piece {
            NamePiece::Text(text) => out.push_str(text),
            NamePiece::Offset => out.push_str(&number.to_string()),
            NamePiece::Uuid | NamePiece::Uuid7 => {
                let kind = if *piece == NamePiece::Uuid { "uuidv4" } else { "uuidv7" };
                let drawn = brew_functions::kernels::drawn(context.random, kind, 1)?;
                let text = cast_in_time_zone(&drawn, &LogicalType::Varchar, false, Some(zone))?;
                if let Value::Varchar(rendered) = text.try_value_at(0)? {
                    out.push_str(&rendered);
                }
            }
        }
    }
    Ok(out)
}

/// One output file backed by a streaming [`FormatWriter`] from the registered format inspector.
struct Sink {
    path: String,
    writer: Box<dyn FormatWriter>,
}

impl Sink {
    /// Opens a streaming writer at `path` for rows with the schema of `result`.
    fn open(
        copy: &CopyTo,
        path: &str,
        result: &QueryResult,
        zone: SessionTimeZone,
    ) -> Result<Self> {
        let fields: Vec<Field> = result
            .names()
            .iter()
            .zip(result.types())
            .map(|(name, ty)| Field::new(name.clone(), ty.clone()))
            .collect();
        let writer = default_format_inspector().open_writer(path, &fields, &copy.format, zone)?;
        Ok(Self { path: path.to_string(), writer })
    }

    /// How many bytes the file holds so far.
    fn size(&self) -> u64 {
        self.writer.bytes_written()
    }

    /// Writes the rows of `chunks`.
    fn write(&mut self, chunks: &[Chunk]) -> Result<()> {
        for chunk in chunks {
            self.writer.write_chunk(chunk)?;
        }
        Ok(())
    }

    /// Finalizes the writer, records the written file metadata in `files`, and returns its row
    /// count.
    fn finish(self, files: &mut Vec<Wrote>) -> Result<usize> {
        let stats = self.writer.finish()?;
        let rows = stats.rows;
        files.push(Wrote {
            path: self.path,
            rows,
            size: stats.bytes,
            footer: stats.footer_bytes,
            columns: stats.columns,
            row_groups: stats.row_groups,
            partition: None,
        });
        Ok(rows)
    }
}
