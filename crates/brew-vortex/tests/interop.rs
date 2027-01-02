//! Real Vortex 0.99.0 input. See reference/src/main.rs for fixture generation
//! and the reverse check with the official reader outside this workspace.
#[path = "../src/fb.rs"]
mod fb;
#[allow(dead_code)]
#[path = "support/wire.rs"]
mod wire;

use brew_common::{Field, LogicalType as Ty, Schema};
use brew_vector::{Chunk, Data, Form, Vector};
use brew_vortex::{VortexReader, VortexWriter};
use std::sync::Arc;

const OFFICIAL: &[u8] = include_bytes!("fixtures/core2026.08.3/official.vortex");

fn schema() -> Schema {
    Schema::new(vec![
        Field::non_null("id", Ty::UInt64),
        Field::non_null("part", Ty::List(Box::new(Ty::Binary))),
        Field::non_null("kind", Ty::UInt32),
        Field::non_null("base", Ty::UInt64),
        Field::non_null("constant", Ty::UInt32),
        Field::non_null("small", Ty::Int32),
        Field::non_null("seq", Ty::Int64),
        Field::non_null("flag", Ty::Bool),
        Field::nullable("name", Ty::Utf8),
    ])
}

fn assert_bytes(col: &Vector, expected: &[Option<&[u8]>]) {
    let Form::StringView { views, arena } = col.form() else {
        panic!("expected string views")
    };
    assert_eq!(views.len(), expected.len());
    for (i, bytes) in expected.iter().enumerate() {
        assert_eq!(col.is_valid(i), Some(bytes.is_some()));
        if let Some(bytes) = bytes {
            assert_eq!(
                views.as_slice()[i].as_bytes(arena.as_slice()).unwrap(),
                *bytes
            );
        }
    }
}

fn check(reader: &VortexReader) -> Chunk {
    assert_eq!(reader.schema(), &schema());
    assert_eq!(reader.row_count(), 3);
    let data = reader.read(&[0, 1, 2, 3, 4, 5, 6, 7, 8], 0..3).unwrap();
    data.validate_against(&schema()).unwrap();
    assert_eq!(data.row_count(), 3);
    macro_rules! values {
        ($col:expr, $ty:ident, $expected:expr) => {{
            let Form::Flat(Data::$ty(buffer)) = $col.form() else {
                panic!("expected {}", stringify!($ty))
            };
            assert_eq!(buffer.as_slice(), $expected);
        }};
    }
    let cols = data.columns();
    values!(cols[0], UInt64, [1, u64::MAX, 3]);
    values!(cols[2], UInt32, [2, 1, 0]);
    values!(cols[3], UInt64, [500, 502, 501]);
    match cols[4].form() {
        Form::Constant(brew_vector::ScalarValue::UInt32(7)) => (),
        _ => values!(cols[4], UInt32, [7, 7, 7]),
    }
    values!(cols[5], Int32, [-1, 0, 9]);
    values!(cols[6], Int64, [1, i64::MIN, 4]);
    let Form::Flat(Data::Bool(bits)) = cols[7].form() else {
        panic!("expected bool bitmap")
    };
    assert_eq!([0, 1, 2].map(|i| bits.get(i).unwrap()), [true, false, true]);
    assert_bytes(&cols[8], &[Some("é".as_bytes()), None, Some(b"")]);
    let Form::List {
        offsets: Some(offsets),
        child,
        ..
    } = cols[1].form()
    else {
        panic!("expected list")
    };
    assert_eq!([0, 1, 2, 3].map(|i| offsets.get(i).unwrap()), [0, 2, 2, 3]);
    assert_bytes(child, &[Some(b"a"), None, Some(b"")]);

    let projected = reader.read(&[8, 0], 1..3).unwrap();
    assert_bytes(&projected.columns()[0], &[None, Some(b"")]);
    values!(projected.columns()[1], UInt64, [u64::MAX, 3]);
    assert!(reader.read(&[9], 0..1).is_err());
    assert!(reader.read(&[1], 2..4).is_err());
    data
}

#[test]
fn official_file_and_reencoded_batches() {
    wire::assert_mixed(OFFICIAL, true);
    let input = VortexReader::open(Arc::from(OFFICIAL)).unwrap();
    let data = check(&input);
    let mut writer = VortexWriter::new(schema()).unwrap();
    writer.write(&data.slice(0, 1).unwrap()).unwrap();
    writer.write(&data.slice(1, 2).unwrap()).unwrap();
    let output = writer.finish().unwrap();
    wire::assert_mixed(&output, false);
    if let Some(path) = std::env::var_os("BREW_VORTEX_INTEROP_OUTPUT") {
        std::fs::write(path, &output).unwrap();
    }
    check(&VortexReader::open(Arc::from(output)).unwrap());
}

#[test]
fn reject_truncated_or_corrupt_trailer() {
    for len in [0, 4, 8, OFFICIAL.len() / 2, OFFICIAL.len() - 1] {
        assert!(VortexReader::open(Arc::from(&OFFICIAL[..len])).is_err());
    }
    for offset in [0, OFFICIAL.len() - 6, OFFICIAL.len() - 1] {
        let mut corrupt = OFFICIAL.to_vec();
        corrupt[offset] ^= 0xff;
        assert!(VortexReader::open(Arc::from(corrupt)).is_err());
    }
}

#[test]
fn fastlanes_complete_block_and_tail() {
    use brew_vector::{Buffer, Validity};
    let rows = 1025;
    let mut writer = VortexWriter::new(Schema::new(vec![
        Field::non_null("a", Ty::UInt32),
        Field::non_null("b", Ty::UInt64),
    ]))
    .unwrap();
    let a: Vec<u32> = (0..rows).map(|x| 100 + (x % 31) as u32).collect();
    let b: Vec<u64> = (0..rows).map(|x| 500 + (x % 31) as u64).collect();
    let batch = Chunk::new(
        rows,
        vec![
            Vector::from_flat(
                Ty::UInt32,
                Validity::AllValid,
                Data::UInt32(Buffer::from_slice(&a)),
            )
            .unwrap(),
            Vector::from_flat(
                Ty::UInt64,
                Validity::AllValid,
                Data::UInt64(Buffer::from_slice(&b)),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    writer.write(&batch).unwrap();
    let output = writer.finish().unwrap();
    wire::assert_for(&output);
    if let Some(path) = std::env::var_os("BREW_VORTEX_INTEROP_OUTPUT") {
        std::fs::write(
            std::path::Path::new(&path).with_extension("packed"),
            &output,
        )
        .unwrap();
    }
    let decoded = VortexReader::open(Arc::from(output))
        .unwrap()
        .read(&[0, 1], 0..1025)
        .unwrap();
    let Form::Flat(Data::UInt32(first)) = decoded.columns()[0].form() else {
        panic!()
    };
    let Form::Flat(Data::UInt64(second)) = decoded.columns()[1].form() else {
        panic!()
    };
    assert_eq!(first.as_slice(), a);
    assert_eq!(second.as_slice(), b);
}

#[test]
fn unknown_encoding_cannot_be_read_as_a_primitive() {
    let mut corrupt = OFFICIAL.to_vec();
    let id = b"vortex.primitive";
    let index = corrupt.windows(id.len()).position(|s| s == id).unwrap();
    corrupt[index] = b'?';
    let read = VortexReader::open(Arc::from(corrupt)).and_then(|r| r.read(&[0], 0..3));
    assert!(read.is_err());
}

#[test]
fn nullable_edges_keep_null_empty_and_binary_distinct() {
    let bytes = include_bytes!("fixtures/core2026.08.3/edge.vortex");
    wire::assert_edge(bytes);
    let schema = Schema::new(vec![
        Field::nullable("flag", Ty::Bool),
        Field::nullable("text", Ty::Utf8),
        Field::nullable("part", Ty::List(Box::new(Ty::Binary))),
        Field::nullable("missing", Ty::UInt64),
    ]);
    let reader = VortexReader::open(Arc::from(&bytes[..])).unwrap();
    assert_eq!(reader.schema(), &schema);
    assert_eq!(reader.row_count(), 3);
    let batch = reader.read(&[0, 1, 2, 3], 0..3).unwrap();
    let cols = batch.columns();
    let Form::Flat(Data::Bool(bits)) = cols[0].form() else {
        panic!("expected bool")
    };
    assert_eq!(
        [0, 1, 2].map(|i| cols[0].is_valid(i)),
        [Some(true), Some(false), Some(true)]
    );
    assert_eq!(bits.get(0), Some(true));
    assert_eq!(bits.get(2), Some(false));
    assert_bytes(
        &cols[1],
        &[Some(b"abcdefghijklmnopqrstuv"), None, Some(b"")],
    );
    let Form::List {
        offsets: Some(offsets),
        child,
        ..
    } = cols[2].form()
    else {
        panic!("expected list")
    };
    assert_eq!(
        [0, 1, 2].map(|i| cols[2].is_valid(i)),
        [Some(false), Some(true), Some(true)]
    );
    assert_eq!([0, 1, 2, 3].map(|i| offsets.get(i).unwrap()), [0, 0, 0, 2]);
    assert_bytes(child, &[None, Some(&[0xff, 0x00])]);
    assert_eq!(cols[3].null_count(), 3);
    let mut writer = VortexWriter::new(schema).unwrap();
    writer.write(&batch).unwrap();
    let output = writer.finish().unwrap();
    wire::assert_edge(&output);
    if let Some(dir) = std::env::var_os("BREW_VORTEX_MATRIX") {
        std::fs::write(std::path::PathBuf::from(dir).join("edge.brew"), output).unwrap();
    }
}

#[test]
fn corrupt_list_offsets_fail_only_when_projected() {
    let reader = VortexReader::open(Arc::from(wire::corrupt_list_offset(OFFICIAL))).unwrap();
    assert_eq!(reader.read(&[0], 0..3).unwrap().row_count(), 3);
    assert!(reader.read(&[1], 0..3).is_err());
}
