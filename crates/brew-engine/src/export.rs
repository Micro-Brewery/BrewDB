//! Schedule a bound COPY writer and present the SQL result.

use brew_common::{Cancel, Error, LogicalType, Memory, Result, Value};
use brew_functions::common::cast::cast_value;
use brew_storage::engine::{
    TableStorage, TxnContext, TxnId, WriteContext, WriteOutput, WrittenFile,
};
use brew_vector::{Chunk, Vector};

use crate::QueryResult;

/// A new writer belongs to this execution. The input query still materializes
/// before the first append, and its memory reservation covers the flush.
pub(crate) fn write(
    target: &dyn TableStorage,
    max_threads: usize,
    cancel: &Cancel,
    query: impl FnOnce() -> Result<QueryResult>,
) -> Result<QueryResult> {
    cancel.check()?;
    let txn = TxnContext::read_write(TxnId(0), 0);
    let mut writer = target.create_writer(&txn)?;
    let input = query().and_then(|mut result| {
        let mut rows = 0_u64;
        let mut count = |written| -> Result<()> {
            rows = rows
                .checked_add(written)
                .ok_or_else(|| Error::internal("COPY row count overflow"))?;
            Ok(())
        };
        if let Some(chunks) = result.take_unique_chunks() {
            for chunk in chunks {
                cancel.check()?;
                count(writer.append_owned(chunk)?)?;
            }
        } else {
            for chunk in result.chunks() {
                cancel.check()?;
                count(writer.append(chunk)?)?;
            }
        }
        cancel.check()?;
        Ok((result, rows))
    });
    let (result, rows) = match input {
        Ok(value) => value,
        Err(error) => {
            // Keep the input or append error as the cause even if cleanup also fails.
            let _ = writer.abort();
            return Err(error);
        }
    };
    let written = writer.finish_with_result(&WriteContext { rows, max_threads, cancel })?;
    drop(result);
    let rows =
        usize::try_from(written.rows).map_err(|_| Error::internal("COPY row count overflow"))?;
    match written.output {
        None => QueryResult::changed(rows),
        Some(WriteOutput::Files(files)) => QueryResult::copied_files(rows, files),
        Some(WriteOutput::Stats(files)) => statistics(files),
    }
}

/// What a `COPY ... TO` with `RETURN_STATS` answers: a row for each file, with its rows, its size,
/// the size of its footer, what each column holds, the partition it is of and how many row groups
/// it has, which is what the pin reports for a Parquet file.
fn statistics(files: Vec<WrittenFile>) -> Result<QueryResult> {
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
        let mut columns = Vec::with_capacity(file.stats.columns.len());
        for column in &file.stats.columns {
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
        let groups = u64::try_from(file.stats.row_groups).unwrap_or(u64::MAX);
        let groups = cast_value(&Value::UBigInt(groups), &LogicalType::Variant, false)?;
        let row = [
            Value::Varchar(file.path),
            Value::UBigInt(u64::try_from(file.stats.rows).unwrap_or(u64::MAX)),
            Value::UBigInt(file.stats.bytes),
            Value::UBigInt(file.stats.footer_bytes),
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
