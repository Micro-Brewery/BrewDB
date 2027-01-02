//! Reads across both physical batch boundaries and FastLanes block boundaries.
use brew_common::{BrewResult, Field, LogicalType as Ty, Schema, StructField};
use brew_vector::{Bitmap, Buffer, Chunk, Data, Form, ScalarValue, Selection, Validity, Vector};
use brew_vortex::{VortexReader, VortexWriter};
use std::sync::Arc;

#[test]
fn sliced_bitmaps_and_nested_fields_survive_cross_batch_projection() -> BrewResult<()> {
    let ty = Ty::Struct(vec![
        StructField::new("seq", Ty::UInt64, false),
        StructField::new("flag", Ty::Bool, true),
    ]);
    let schema = Schema::new(vec![
        Field::non_null("pair", ty.clone()),
        Field::non_null("generation", Ty::Int32),
    ]);
    let mut writer = VortexWriter::new(schema)?;
    let n = 2059;
    let seq = |i: usize| u64::MAX - 10000 + (i % 173) as u64;
    let flags = (0..n).map(|i| i % 5 < 2).collect::<Vec<_>>();
    let valid = (0..n).map(|i| i % 7 != 0).collect::<Vec<_>>();
    let numbers = Vector::from_flat(
        Ty::UInt64,
        Validity::all_valid(),
        Data::UInt64(Buffer::from_vec((0..n).map(seq).collect())),
    )?;
    let bits = Vector::from_flat(
        Ty::Bool,
        Validity::from_bools(&valid),
        Data::Bool(Bitmap::from_bools(&flags)),
    )?;
    let pair = Vector::new_struct(ty, n, vec![numbers, bits], Validity::all_valid())?;
    let batch = Chunk::new(
        n,
        vec![pair, Vector::new_constant(ScalarValue::Int32(42), n)?],
    )?;
    writer.write(&batch.slice(1, 1025)?)?;
    writer.write(&batch.slice(1026, 1033)?)?;
    let reader = VortexReader::open(Arc::from(writer.finish()?))?;
    assert_eq!(reader.row_count(), 2058);
    assert_eq!(reader.segment_range(0, 1024)?, 0..1025);
    assert_eq!(reader.segment_range(0, 1025)?, 1025..2058);
    assert!(reader.segment_range(0, 2058).is_err());
    assert!(reader.segment_range(usize::MAX, 0).is_err());
    let chunk = reader.read(&[1, 0], 2..2057)?;
    assert_eq!(chunk.row_count(), 2055);
    let Form::Flat(Data::Int32(values)) = chunk.columns()[0].form() else {
        panic!("joined generation")
    };
    assert!(values.as_slice().iter().all(|v| *v == 42));
    let Form::Struct { fields } = chunk.columns()[1].form() else {
        panic!("expected pair")
    };
    let Form::Flat(Data::UInt64(ids)) = fields[0].form() else {
        panic!("expected ids")
    };
    let Form::Flat(Data::Bool(mask)) = fields[1].form() else {
        panic!("expected flags")
    };
    for (i, id) in ids.as_slice().iter().enumerate() {
        let row = i + 3;
        assert_eq!(*id, seq(row));
        assert_eq!(fields[1].is_valid(i), Some(valid[row]));
        if valid[row] {
            assert_eq!(mask.get(i), Some(flags[row]));
        }
    }
    assert_eq!(reader.read(&[0], 2058..2058)?.row_count(), 0);
    Ok(())
}

#[test]
fn rejected_batch_does_not_publish_partial_columns() -> BrewResult<()> {
    let schema = Schema::new(vec![
        Field::non_null("a", Ty::UInt32),
        Field::non_null("b", Ty::UInt32),
    ]);
    let first = Vector::new_constant(ScalarValue::UInt32(5), 3)?;
    let batch = Chunk::new(3, vec![first.clone(), first.clone()])?;
    let mut writer = VortexWriter::new(schema.clone())?;
    writer.write(&batch)?;
    let selected = Chunk::with_selection(
        3,
        batch.columns().to_vec(),
        Some(Selection::from_indices(3, vec![0, 2])?),
    )?;
    assert!(writer.write(&selected).is_err());
    let unsupported = Vector::new_gathered(
        Buffer::from_vec(vec![0, 1, 1]),
        Arc::new(first.clone()),
        Validity::all_valid(),
    )?;
    assert!(
        writer
            .write(&Chunk::new(3, vec![first, unsupported])?)
            .is_err()
    );
    writer.write(&batch)?;
    let mut expected = VortexWriter::new(schema)?;
    expected.write(&batch)?;
    expected.write(&batch)?;
    assert_eq!(writer.finish()?, expected.finish()?);
    Ok(())
}

#[test]
fn file_can_exceed_one_chunk_but_a_single_read_cannot() -> BrewResult<()> {
    use brew_vector::MAX_VECTOR_CHUNK_SIZE as LIMIT;
    let schema = Schema::new(vec![Field::non_null("key", Ty::UInt32)]);
    let mut writer = VortexWriter::new(schema)?;
    let batch = Chunk::new(
        LIMIT,
        vec![Vector::new_constant(ScalarValue::UInt32(7), LIMIT)?],
    )?;
    writer.write(&batch)?;
    writer.write(&batch)?;
    let reader = VortexReader::open(Arc::from(writer.finish()?))?;
    let end = LIMIT as u64 + 1;
    assert!(reader.read(&[0], 0..end).is_err());
    let selected = reader.read(&[0, 0], 1..end)?;
    assert_eq!(selected.row_count(), LIMIT);
    for col in selected.columns() {
        let Form::Flat(Data::UInt32(ids)) = col.form() else {
            panic!("joined keys")
        };
        assert_eq!(ids.as_slice(), vec![7; LIMIT]);
    }
    Ok(())
}

#[test]
fn schema_survives_an_empty_file() -> BrewResult<()> {
    let schema = Schema::new(vec![Field::nullable("key", Ty::UInt64)]);
    let bytes = VortexWriter::new(schema.clone())?.finish()?;
    let reader = VortexReader::open(Arc::from(bytes))?;
    assert_eq!(reader.schema(), &schema);
    assert_eq!(reader.row_count(), 0);
    assert_eq!(reader.read(&[0], 0..0)?.row_count(), 0);
    Ok(())
}
