//! A leaf is a complete Vortex file. Physical row numbers include files
//! hidden by a particular root, so root masks never affect this codec.
use std::{ops::Range, sync::Arc};

use brew_common::{BrewError, BrewResult, Field, LogicalType as Ty, Schema};
use brew_vector::{
    Buffer, Chunk, Data, Form, ListOffsets, MAX_VECTOR_CHUNK_SIZE, ScalarValue, StringView,
    VECTOR_SIZE, Validity, Vector,
};
use brew_vortex::{VortexReader, VortexWriter};

use super::binary::{MAX_BYTES, MAX_ITEMS};
use super::commit::COMPONENT_COST;
use crate::{DataFileRef, manifest_leaf::ManifestLeaf};

fn schema() -> Schema {
    Schema::new(vec![
        Field::non_null("file_seq", Ty::UInt64),
        Field::non_null("generation_id", Ty::UInt64),
        Field::non_null("row_count", Ty::UInt64),
        Field::non_null("byte_size", Ty::UInt64),
        Field::non_null("min_seq", Ty::Int64),
        Field::non_null("max_seq", Ty::Int64),
        Field::non_null("schema_id", Ty::UInt32),
        Field::non_null("partition_spec_id", Ty::UInt32),
        Field::non_null("sort_order_id", Ty::UInt32),
        Field::non_null("partition", Ty::List(Box::new(Ty::Binary))),
    ])
}

// Match the Commit codec's expanded partition charge even for NULL tags.
fn charge(remaining: &mut usize, bytes: usize) -> BrewResult<()> {
    *remaining = remaining
        .checked_sub(COMPONENT_COST.saturating_add(bytes))
        .ok_or_else(|| BrewError::invalid_input("manifest leaf partition budget exceeded"))?;
    Ok(())
}

fn batch(files: &[DataFileRef<'_>], budget: &mut usize) -> BrewResult<Chunk> {
    let mut offsets = vec![0];
    let mut arena = Vec::new();
    let mut views = Vec::new();
    let mut valid = Vec::new();
    for file in files {
        for tag in file.partition() {
            let bytes = tag.unwrap_or_default();
            charge(budget, bytes.len())?;
            views.push(StringView::from_bytes_with_arena(bytes, &mut arena)?);
            valid.push(tag.is_some());
        }
        offsets.push(views.len() as u32);
    }
    let child = Vector::new_string_view(
        Ty::Binary,
        Buffer::from_vec(views),
        Buffer::from_vec(arena),
        Validity::from_bools(&valid),
    )?;
    let partition = Vector::new_list(
        Ty::List(Box::new(Ty::Binary)),
        ListOffsets::UInt32(Buffer::from_vec(offsets)),
        child,
        Validity::all_valid(),
    )?;
    macro_rules! column {
        ($ty:ident, $value:expr) => {{
            let values = files.iter().map($value);
            let mut probe = values.clone();
            let first = probe.next().ok_or_else(invalid)?;
            if probe.all(|v| v == first) {
                Vector::new_constant(ScalarValue::$ty(first), files.len())?
            } else {
                Vector::from_flat(
                    Ty::$ty,
                    Validity::all_valid(),
                    Data::$ty(Buffer::from_vec(values.collect())),
                )?
            }
        }};
    }
    Chunk::new(
        files.len(),
        vec![
            column!(UInt64, |f| f.file_seq().0.get()),
            column!(UInt64, |f| f.generation_id().0.get()),
            column!(UInt64, |f| f.row_count()),
            column!(UInt64, |f| f.byte_size()),
            column!(Int64, |f| f.min_seq().get()),
            column!(Int64, |f| f.max_seq().get()),
            column!(UInt32, |f| f.schema_id()),
            column!(UInt32, |f| f.partition_spec_id()),
            column!(UInt32, |f| f.sort_order_id()),
            partition,
        ],
    )
}

impl ManifestLeaf {
    pub(crate) fn seal(mut files: &[DataFileRef<'_>]) -> BrewResult<Self> {
        if files.is_empty() || files.len() > MAX_ITEMS {
            return Err(BrewError::invalid_input("invalid manifest leaf size"));
        }
        let mut chunks = Vec::new();
        let mut min = files[0].file_seq();
        let mut max = min;
        for f in files {
            min = min.min(f.file_seq());
            max = max.max(f.file_seq());
        }
        let mut budget = MAX_BYTES;
        while !files.is_empty() {
            // List children have a separate segment size limit.
            let mut tags = 0;
            let mut rows = 0;
            for file in files.iter().take(VECTOR_SIZE) {
                if file.partition().len() > MAX_VECTOR_CHUNK_SIZE - tags {
                    break;
                }
                tags += file.partition().len();
                rows += 1;
            }
            if rows == 0 {
                return Err(BrewError::invalid_input(
                    "too many partition tags in one file",
                ));
            }
            chunks.push(batch(&files[..rows], &mut budget)?);
            files = &files[rows..];
        }
        Ok(Self {
            chunks,
            min,
            max,
            id: Default::default(),
            encoded: Default::default(),
        })
    }
}
pub(super) fn encode(leaf: &ManifestLeaf) -> BrewResult<Vec<u8>> {
    let mut writer = VortexWriter::new(schema())?;
    for chunk in &leaf.chunks {
        writer.write(chunk)?;
    }
    let bytes = writer.finish()?;
    if bytes.len() > MAX_BYTES {
        return Err(BrewError::invalid_input("manifest leaf exceeds size limit"));
    }
    Ok(bytes)
}

fn invalid() -> BrewError {
    BrewError::corruption("invalid manifest leaf")
}

// Check the representations once so borrowed rows need no fallible casts.
fn check_batch(chunk: &Chunk, budget: &mut usize) -> BrewResult<()> {
    let cols = chunk.columns();
    for (i, col) in cols[..9].iter().enumerate() {
        let valid = match (i, col.form()) {
            (0..=3, Form::Flat(Data::UInt64(v))) => i >= 2 || !v.as_slice().contains(&0),
            (0..=3, Form::Constant(ScalarValue::UInt64(v))) => i >= 2 || *v != 0,
            (4..=5, Form::Flat(Data::Int64(_)) | Form::Constant(ScalarValue::Int64(_)))
            | (6..=8, Form::Flat(Data::UInt32(_)) | Form::Constant(ScalarValue::UInt32(_))) => true,
            _ => false,
        };
        if !valid || col.null_count() != 0 {
            return Err(invalid());
        }
    }
    let Form::List {
        offsets: Some(o),
        child,
        ..
    } = cols[9].form()
    else {
        return Err(invalid());
    };
    if cols[9].null_count() != 0 {
        return Err(invalid());
    }
    // A slice may still refer to the original child. Charge only its visible range.
    for i in o.get(0).ok_or_else(invalid)?..o.get(chunk.row_count()).ok_or_else(invalid)? {
        let len = if child.is_valid(i).ok_or_else(invalid)? {
            match child.form() {
                Form::StringView { views, arena } => {
                    views.as_slice()[i].as_bytes(arena.as_slice())?.len()
                }
                Form::Constant(ScalarValue::Binary(v)) => v.len(),
                _ => return Err(invalid()),
            }
        } else {
            0
        };
        charge(budget, len)?;
    }
    Ok(())
}

pub(super) fn decode(
    bytes: Arc<[u8]>,
    expected_rows: usize,
    range: Range<usize>,
) -> BrewResult<ManifestLeaf> {
    if bytes.len() > MAX_BYTES
        || !(1..=MAX_ITEMS).contains(&expected_rows)
        || range.start >= range.end
        || range.end > expected_rows
    {
        return Err(invalid());
    }
    let reader = VortexReader::open(bytes)?;
    if reader.schema() != &schema() || reader.row_count() != expected_rows as u64 {
        return Err(invalid());
    }
    let mut chunks = Vec::new();
    let mut budget = MAX_BYTES;
    let mut start = range.start;
    while start < range.end {
        // Joining List fragments would expand constant binary children before
        // we could charge them. Keep each read inside one partition segment.
        let segment = reader.segment_range(9, start as u64)?;
        let end = range.end.min(segment.end as usize);
        let chunk = reader.read(&[0, 1, 2, 3, 4, 5, 6, 7, 8, 9], start as u64..end as u64)?;
        check_batch(&chunk, &mut budget)?;
        chunks.push(chunk);
        start = end;
    }
    let mut ids = chunks
        .iter()
        .flat_map(|c| (0..c.row_count()).map(move |i| DataFileRef::row(c, i).file_seq()));
    let first = ids.next().ok_or_else(invalid)?;
    let (min, max) = ids.fold((first, first), |(lo, hi), v| (lo.min(v), hi.max(v)));
    Ok(ManifestLeaf {
        chunks,
        min,
        max,
        id: Default::default(),
        encoded: Default::default(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DataFile, SequenceNumber, manifest::tests::file};
    fn roundtrip_input(files: &[Arc<DataFile>]) -> BrewResult<Vec<u8>> {
        let refs = files
            .iter()
            .map(|f| DataFileRef::inline(f))
            .collect::<Vec<_>>();
        encode(&ManifestLeaf::seal(&refs)?)
    }

    #[test]
    fn sliced_partition_offsets_and_physical_batch_boundaries() -> BrewResult<()> {
        let files = (1..=VECTOR_SIZE + 3)
            .map(|i| {
                let mut f = file(i as u64);
                f.max_seq = SequenceNumber::new(i as i64);
                f.partition = vec![None, Some(vec![]), Some(vec![i as u8; 32])];
                Arc::new(f)
            })
            .collect::<Vec<_>>();
        let bytes: Arc<[u8]> = roundtrip_input(&files)?.into();
        let reader = VortexReader::open(bytes.clone())?;
        assert_eq!(reader.schema(), &schema());
        let projected = reader.read(&[1, 4, 5, 6], 0..2)?;
        assert!(matches!(
            projected.columns()[0].form(),
            Form::Constant(ScalarValue::UInt64(1))
        ));
        assert!(matches!(
            projected.columns()[1].form(),
            Form::Constant(ScalarValue::Int64(1))
        ));
        assert!(matches!(
            projected.columns()[2].form(),
            Form::Flat(Data::Int64(_))
        ));
        assert!(matches!(
            projected.columns()[3].form(),
            Form::Constant(ScalarValue::UInt32(1))
        ));
        let range = VECTOR_SIZE - 2..VECTOR_SIZE + 1;
        let read = decode(bytes.clone(), files.len(), range.clone())?;
        assert!(
            read.rows()
                .map(|f| f.to_owned())
                .eq(files[range].iter().map(|f| (**f).clone()))
        );
        assert!(decode(bytes.clone(), files.len() + 1, 0..1).is_err());
        assert!(decode(bytes, files.len(), 0..files.len() + 1).is_err());
        Ok(())
    }

    #[test]
    fn split_on_child_limit_and_preserve_empty_partition() -> BrewResult<()> {
        let mut first = file(1);
        first.partition.clear();
        let empty = roundtrip_input(&[Arc::new(first.clone())])?;
        assert_eq!(decode(empty.into(), 1, 0..1)?.first().to_owned(), first);
        let mut second = file(2);
        second.partition = vec![None; MAX_VECTOR_CHUNK_SIZE];
        let files = [Arc::new(first), Arc::new(second), Arc::new(file(3))];
        let bytes: Arc<[u8]> = roundtrip_input(&files)?.into();
        assert_eq!(
            VortexReader::open(bytes.clone())?.segment_range(9, 0)?,
            0..2
        );
        let read = decode(bytes, 3, 0..3)?;
        assert!(
            read.rows()
                .map(|f| f.to_owned())
                .eq(files.iter().map(|f| (**f).clone()))
        );
        Ok(())
    }

    #[test]
    fn reject_wrong_schema_and_oversized_constant_expansion() -> BrewResult<()> {
        let mut fields = schema().iter().cloned().collect::<Vec<_>>();
        fields.swap(0, 1);
        let mut wrong = VortexWriter::new(Schema::new(fields))?;
        let mut budget = MAX_BYTES;
        let chunk = batch(&[DataFileRef::inline(&file(1))], &mut budget)?;
        wrong.write(&chunk)?;
        assert!(decode(wrong.finish()?.into(), 1, 0..1).is_err());

        let mut cols = chunk.columns().to_vec();
        cols[9] = Vector::new_list(
            Ty::List(Box::new(Ty::Binary)),
            ListOffsets::UInt32(Buffer::from_vec(vec![0, 1024])),
            Vector::new_constant(ScalarValue::Binary(vec![0; MAX_BYTES / 1024]), 1024)?,
            Validity::all_valid(),
        )?;
        let mut writer = VortexWriter::new(schema())?;
        writer.write(&Chunk::new(1, cols)?)?;
        writer.write(&chunk)?;
        let bytes: Arc<[u8]> = writer.finish()?.into();
        assert!(bytes.len() < MAX_BYTES);
        assert!(decode(bytes, 2, 0..2).is_err());
        Ok(())
    }
}
