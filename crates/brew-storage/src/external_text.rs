//! Reading storage-backed text for memory tables and their keys.
//!
//! A successful read does not guarantee that a later read will succeed. Keep the
//! bytes we read before updating statistics or extending the table's tail.

use std::collections::HashMap;

use brew_common::{Error, LogicalType, PhysicalType, Result, Value};
use brew_vector::{Chunk, Data, Form, StringColumn, Validity, Vector};

fn has_external_text(column: &Vector) -> bool {
    match column.form() {
        Form::StringView => column.is_stored_text(),
        Form::Dictionary => {
            column.dictionary_parts().is_some_and(|(_, values)| has_external_text(values))
        }
        Form::Rle => column.run_parts().is_some_and(|(_, values)| has_external_text(values)),
        Form::Gathered => {
            column.gathered_parts().is_some_and(|(source, _)| has_external_text(source))
        }
        Form::List => column.list_parts().is_some_and(|(_, child)| has_external_text(child)),
        Form::Struct => {
            column.struct_parts().is_some_and(|fields| fields.iter().any(|v| has_external_text(v)))
        }
        _ => false,
    }
}

// Follow only the rows this column uses. A dictionary may refer to a file
// much larger than the batch. A missing byte slice is only valid for a null.
fn bytes_at(column: &Vector, row: usize) -> Result<Option<&[u8]>> {
    let Some(bytes) = column.try_bytes_at(row)? else {
        if column.is_null_at(row) {
            return Ok(None);
        }
        return Err(Error::internal(format!("missing external text at row {row}")));
    };
    let ty = column.logical_type();
    if matches!(
        ty,
        LogicalType::Varchar | LogicalType::Type | LogicalType::Json | LogicalType::Jsonb
    ) {
        std::str::from_utf8(bytes)
            .map_err(|error| Error::conversion(format!("invalid UTF-8 in {ty}: {error}")))?;
    }
    Ok(Some(bytes))
}

// The caller has ruled out nulls, including NO_ROW and masks on intermediate vectors.
fn indirect_row(column: &Vector, row: usize) -> Option<(&Vector, usize)> {
    if let Some((codes, values)) = column.dictionary_parts() {
        return Some((values, codes[row] as usize));
    }
    if let Some((source, rows)) = column.gathered_parts() {
        return Some((source, rows[row] as usize));
    }
    column
        .run_parts()
        .map(|(ends, values)| (values, ends.partition_point(|&end| end as usize <= row)))
}

/// Key encoding can precede the memory append. Never mistake a read error
/// for a null key, which would skip both uniqueness and point indexing.
pub(crate) fn try_value_at(column: &Vector, row: usize) -> Result<Value> {
    if !has_external_text(column) {
        return column.try_value_at(row);
    }
    if column.logical_type().physical() == PhysicalType::Varlen {
        return Ok(bytes_at(column, row)?.map_or(Value::Null, |bytes| column.value_of(bytes)));
    }
    // A gathered child falls back to the infallible scalar reader in
    // Vector::try_value_at. Follow nested positions down to the text instead.
    if column.is_null_at(row) {
        return Ok(Value::Null);
    }
    if let Some((source, at)) = indirect_row(column, row) {
        return try_value_at(source, at);
    }
    if let Some((entries, keys, values)) = column.map_parts() {
        let (start, len) = entries[row];
        let pairs = (start..start + len)
            .map(|at| Ok((try_value_at(keys, at as usize)?, try_value_at(values, at as usize)?)))
            .collect::<Result<_>>()?;
        return Ok(Value::map(keys.logical_type().clone(), values.logical_type().clone(), pairs));
    }
    if let Some((entries, child)) = column.list_parts() {
        let (start, len) = entries[row];
        let values = (start..start + len)
            .map(|at| try_value_at(child, at as usize))
            .collect::<Result<_>>()?;
        return Ok(Value::List { element: child.logical_type().clone(), values });
    }
    if let (LogicalType::Struct(fields), Some(children)) =
        (column.logical_type(), column.struct_parts())
    {
        return Ok(Value::Struct(
            fields
                .iter()
                .zip(children)
                .map(|(field, child)| Ok((field.name.clone(), try_value_at(child, row)?)))
                .collect::<Result<_>>()?,
        ));
    }
    column.try_value_at(row)
}

// All rows of an indirect text column lead to the same leaf. Only index positions
// used by this chunk, and give up before any reads if fewer than half repeat.
fn repeated_rows(column: &Vector) -> Option<(Vec<usize>, Vec<usize>)> {
    if column.is_stored_text() {
        return None;
    }
    let mut seen = HashMap::new();
    let mut rows = Vec::new();
    let mut codes = Vec::with_capacity(column.len());
    for row in 0..column.len() {
        let position = (!column.is_null_at(row)).then(|| {
            let (mut source, mut at) = (column, row);
            while let Some(next) = indirect_row(source, at) {
                (source, at) = next;
            }
            at
        });
        codes.push(*seen.entry(position).or_insert_with(|| {
            rows.push(row);
            rows.len() - 1
        }));
        if rows.len() > column.len() / 2 {
            return None;
        }
    }
    Some((rows, codes))
}

fn read_text(
    column: &Vector,
    rows: impl ExactSizeIterator<Item = usize>,
) -> Result<(StringColumn, Validity)> {
    let mut data = StringColumn::with_capacity(rows.len());
    let mut valid = Vec::with_capacity(rows.len());
    for row in rows {
        let bytes = bytes_at(column, row)?;
        valid.push(bytes.is_some());
        data.push_bytes(bytes.unwrap_or_default());
    }
    Ok((data, Validity::from_run(&valid)))
}

pub(crate) fn materialize(chunk: Chunk) -> Result<Chunk> {
    let Some(first) = chunk.columns().iter().position(has_external_text) else {
        return Ok(chunk);
    };
    let kept = chunk.kept().cloned();
    let mut columns = chunk.into_columns();
    for column in columns[first..].iter_mut().filter(|column| has_external_text(column)) {
        let ty = column.logical_type().clone();
        *column = if ty.physical() == PhysicalType::Varlen {
            let (data, validity) = if let Some((rows, codes)) = repeated_rows(column) {
                // Read in first-use order. Keep flat rows so sealing can copy the
                // owned arena once without treating chunk-local codes as stable codes.
                let (data, valid) = read_text(column, rows.into_iter())?;
                let validity = valid.gathered(data.len(), &codes, |code| code);
                let (views, arena) = data.into_parts();
                let views = codes.into_iter().map(|code| views[code]).collect();
                (StringColumn::from_parts(views, arena), validity)
            } else {
                read_text(column, 0..column.len())?
            };
            Vector::flat(ty, Data::Varlen(data))?.with_validity(validity)
        } else {
            let values = (0..column.len())
                .map(|row| try_value_at(column, row))
                .collect::<Result<Vec<_>>>()?;
            Vector::from_values(ty, &values)?
        };
    }
    let chunk = Chunk::new(columns)?;
    Ok(match kept {
        Some(kept) => chunk.marked(kept),
        None => chunk,
    })
}
