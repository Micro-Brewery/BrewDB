//! Layout, Hive partition grouping and file rotation for directory output.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::path::Path;

use brew_common::{Cancel, Error, Field, LogicalType, Result, Value};
use brew_functions::common::cast::cast_in_time_zone;
use brew_functions::common::compare::order_with_nulls;
use brew_storage::engine::WrittenFile;
use brew_vector::Chunk;

use super::{
    WritePlan,
    partition::{Existing, NamePiece},
    sink::Sink,
};

/// How many rows a batch holds. The pin counts the batches of a file in these and closes a file
/// only between two of them.
const BATCH: usize = 2048;

#[derive(Clone, Copy)]
struct Batches<'a> {
    fields: &'a [Field],
    chunks: &'a [Chunk],
}

pub(super) fn write(
    copy: &WritePlan,
    chunks: &[Chunk],
    threads: usize,
    cancel: &Cancel,
    files: &mut Vec<WrittenFile>,
) -> Result<usize> {
    let result = Batches { fields: &copy.fields, chunks };
    let split = &copy.partitioned;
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
    if split.columns.is_empty() {
        write_files(copy, root, 0, result, cancel, threads, files)
    } else {
        write_partitioned(copy, root, result, cancel, files)
    }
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
    copy: &WritePlan,
    directory: &Path,
    first: usize,
    result: Batches<'_>,
    cancel: &Cancel,
    threads: usize,
    files: &mut Vec<WrittenFile>,
) -> Result<usize> {
    let split = &copy.partitioned;
    let path = |number: usize| -> Result<String> {
        let name = format!("{}.{}", file_name(&split.pattern, number, copy)?, split.extension);
        Ok(directory.join(name).to_string_lossy().into_owned())
    };
    if split.per_thread && !split.rotates() {
        return write_threads(copy, &path, first, result, cancel, threads, files);
    }
    let mut sink = Sink::open(copy, &path(first)?, result.fields)?;
    if !split.rotates() {
        sink.write(result.chunks, cancel)?;
        return sink.finish(files, cancel);
    }
    let least = copy.format.min_rotation_rows();
    let (mut rows, mut number, mut held) = (0, first, 0);
    for batch in batches(result.chunks, least, cancel)? {
        let full = held > 0
            && (split.file_size.is_some_and(|most| sink.size() >= most)
                || split.batches.is_some_and(|most| held >= most));
        if full {
            rows += sink.finish(files, cancel)?;
            number += 1;
            sink = Sink::open(copy, &path(number)?, result.fields)?;
            held = 0;
        }
        sink.write(&batch, cancel)?;
        held += 1;
    }
    Ok(rows + sink.finish(files, cancel)?)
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
    copy: &WritePlan,
    path: &dyn Fn(usize) -> Result<String>,
    first: usize,
    result: Batches<'_>,
    cancel: &Cancel,
    threads: usize,
    files: &mut Vec<WrittenFile>,
) -> Result<usize> {
    let batches = batches(result.chunks, 0, cancel)?;
    let each = batches.len().div_ceil(threads.max(1)).max(1);
    let mut runs = batches.chunks(each).peekable();
    if runs.peek().is_none() {
        let sink = Sink::open(copy, &path(first)?, result.fields)?;
        return sink.finish(files, cancel);
    }
    let mut rows = 0;
    for (number, run) in (first..).zip(runs) {
        let mut sink = Sink::open(copy, &path(number)?, result.fields)?;
        for batch in run {
            sink.write(batch, cancel)?;
        }
        rows += sink.finish(files, cancel)?;
    }
    Ok(rows)
}

/// The rows cut into the batches the pin closes a file between: [`BATCH`] rows each, or as many of
/// those as it takes to reach `least` rows, which for Parquet is a row group.
fn batches(chunks: &[Chunk], least: u64, cancel: &Cancel) -> Result<Vec<Vec<Chunk>>> {
    let mut out = Vec::new();
    let (mut batch, mut held) = (Vec::new(), 0);
    for chunk in chunks {
        cancel.check()?;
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

struct Partition {
    directory: String,
    values: Vec<Value>,
    /// Only chunks with rows for this partition, in input order.
    rows_by_chunk: Vec<(usize, Vec<u32>)>,
    /// The partition values as text for `RETURN_STATS`.
    formatted_values: Vec<Value>,
}

impl Partition {
    fn push_row(&mut self, chunk: usize, row: u32) {
        // Chunks arrive in order, even when rows for other partitions intervene.
        if let Some((last, rows)) = self.rows_by_chunk.last_mut()
            && *last == chunk
        {
            rows.push(row);
        } else {
            self.rows_by_chunk.push((chunk, vec![row]));
        }
    }
}

/// Writes the rows of `result` split by the values of the partition columns, a directory a
/// column named `column=value`, both percent encoded, with the files in each of the deepest ones.
///
/// The rows of a partition keep their order. A partition's files are numbered from 0 in its own
/// directory, or, with the files side by side, on from the last partition's, the partitions in the
/// order of their values, a column at a time with a NULL last, which is how the pin numbers them.
fn write_partitioned(
    copy: &WritePlan,
    root: &Path,
    result: Batches<'_>,
    cancel: &Cancel,
    files: &mut Vec<WrittenFile>,
) -> Result<usize> {
    let split = &copy.partitioned;
    let fields = result.fields;
    let chunks = result.chunks;

    let mut found: HashMap<String, usize> = HashMap::new();
    let mut partitions: Vec<Partition> = Vec::new();
    for (at, chunk) in chunks.iter().enumerate() {
        cancel.check()?;
        let mut keys = Vec::with_capacity(split.columns.len());
        for &column in &split.columns {
            let vector = chunk.column(column)?;
            keys.push(cast_in_time_zone(vector, &LogicalType::Varchar, false, Some(copy.zone))?);
        }
        // row at a time: a partition is named by the text of its row's key values, so each row
        // builds its directory name and is looked up by it.
        for row in 0..chunk.len() {
            let mut directory = String::new();
            let mut formatted_values = Vec::with_capacity(keys.len());
            for (key, &column) in keys.iter().zip(&split.columns) {
                if !directory.is_empty() {
                    directory.push('/');
                }
                brew_formats::hive::encode(&mut directory, &fields[column].name);
                directory.push('=');
                let text = key.try_value_at(row)?;
                match &text {
                    Value::Null => directory.push_str(brew_formats::hive::DEFAULT_PARTITION),
                    Value::Varchar(text) => {
                        brew_formats::hive::encode_value(&mut directory, text);
                    }
                    other => {
                        let rendered = other.to_string();
                        brew_formats::hive::encode_value(&mut directory, &rendered);
                    }
                }
                formatted_values.push(text);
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
                    partitions.push(Partition {
                        directory,
                        values,
                        rows_by_chunk: Vec::new(),
                        formatted_values,
                    });
                    partitions.len() - 1
                }
            };
            partitions[partition].push_row(at, u32::try_from(row).unwrap_or(u32::MAX));
        }
    }
    let kept = (0..fields.len())
        .filter(|column| split.write_columns || !split.columns.contains(column))
        .collect::<Vec<_>>();
    let kept_fields = kept.iter().map(|&column| fields[column].clone()).collect::<Vec<_>>();
    if split.flat {
        partitions.sort_by(|left, right| {
            left.values
                .iter()
                .zip(&right.values)
                .map(|(left, right)| {
                    order_with_nulls(left, right, false).unwrap_or(Ordering::Equal)
                })
                .find(|&order| order != Ordering::Equal)
                .unwrap_or(Ordering::Equal)
        });
    }
    let (mut rows, mut next) = (0, 0);
    for Partition { directory, rows_by_chunk, formatted_values, .. } in partitions {
        let mut parts = Vec::with_capacity(rows_by_chunk.len());
        for (at, rows) in rows_by_chunk {
            cancel.check()?;
            let chunk = &chunks[at];
            let columns = kept
                .iter()
                .map(|&column| chunk.column(column)?.gather(&rows))
                .collect::<Result<Vec<_>>>()?;
            parts.push(Chunk::new(columns)?);
        }
        let part = Batches { fields: &kept_fields, chunks: &parts };
        let (place, first) =
            if split.flat { (root.to_path_buf(), next) } else { (root.join(directory), 0) };
        make_directory(&place)?;
        let before = files.len();
        rows += write_files(copy, &place, first, part, cancel, 1, files)?;
        next += files.len() - before;
        let keys = split.columns.iter().map(|&column| fields[column].name.clone());
        let keys = keys.zip(formatted_values).collect::<Vec<_>>();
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
fn file_name(pattern: &[NamePiece], number: usize, copy: &WritePlan) -> Result<String> {
    let mut out = String::new();
    for piece in pattern {
        match piece {
            NamePiece::Text(text) => out.push_str(text),
            NamePiece::Offset => out.push_str(&number.to_string()),
            NamePiece::Uuid | NamePiece::Uuid7 => {
                let kind = if *piece == NamePiece::Uuid { "uuidv4" } else { "uuidv7" };
                let random = copy
                    .random
                    .as_ref()
                    .ok_or_else(|| Error::internal("COPY requires its connection random source"))?;
                let drawn = brew_functions::scalar::random::drawn(random, kind, 1)?;
                let text =
                    cast_in_time_zone(&drawn, &LogicalType::Varchar, false, Some(copy.zone))?;
                if let Value::Varchar(rendered) = text.try_value_at(0)? {
                    out.push_str(&rendered);
                }
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::Partition;

    #[test]
    fn a_partition_indexes_only_the_chunks_it_touches() {
        let mut partition = Partition {
            directory: String::new(),
            values: Vec::new(),
            rows_by_chunk: Vec::new(),
            formatted_values: Vec::new(),
        };
        partition.push_row(7, 3);
        partition.push_row(7, 19);
        partition.push_row(50_000, 0);
        assert_eq!(partition.rows_by_chunk, [(7, vec![3, 19]), (50_000, vec![0])]);
    }
}
