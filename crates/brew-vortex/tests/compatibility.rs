//! The fixed official sample is always checked offline. The independent
//! reference runner supplies the other files when running vortex-compat.
#[path = "fixtures/cases.rs"]
mod cases;
#[path = "../src/fb.rs"]
mod fb;
#[allow(dead_code)]
#[path = "support/wire.rs"]
mod wire;

use brew_common::{BrewResult, Field, LogicalType as Ty, Schema};
use brew_vector::{Buffer, Chunk, Data, Form, Validity, Vector};
use brew_vortex::{VortexReader, VortexWriter};
use cases::{Case, cases};
use std::{fs, path::PathBuf, sync::Arc};

const PACKED: &[u8] = include_bytes!("fixtures/core2026.08.3/packed.vortex");

fn schema() -> Schema {
    Schema::new(vec![
        Field::non_null("a", Ty::UInt32),
        Field::non_null("b", Ty::UInt64),
    ])
}

fn write(case: Case) -> BrewResult<Vec<u8>> {
    let mut writer = VortexWriter::new(schema())?;
    let columns = vec![
        Vector::from_flat(
            Ty::UInt32,
            Validity::AllValid,
            Data::UInt32(Buffer::from_vec(case.a())),
        )?,
        Vector::from_flat(
            Ty::UInt64,
            Validity::AllValid,
            Data::UInt64(Buffer::from_vec(case.b())),
        )?,
    ];
    writer.write(&Chunk::new(case.rows, columns)?)?;
    writer.finish()
}

fn check(case: Case, bytes: &[u8], official: bool) -> BrewResult<()> {
    if case.rows != 0 {
        for (col, bits) in [(0, 32u32), (1, 64)] {
            let width = case.width.min(bits - 1);
            // Official files explicitly request packing. Brew's writer
            // uses plain integers if final-block padding eats the savings.
            let packed = case.rows.div_ceil(1024) * 128 * width as usize;
            let plain = case.rows * (bits as usize / 8);
            if case.rows >= 2 && (official || packed < plain) {
                wire::assert_packed(bytes, col, width);
            } else {
                wire::assert_primitive(bytes, col);
            }
        }
    }
    let reader = VortexReader::open(Arc::from(bytes))?;
    assert_eq!(reader.schema(), &schema());
    assert_eq!(reader.row_count(), case.rows as u64);
    let a = case.a();
    let b = case.b();
    for start in [0, 1, 1023].into_iter().filter(|&i| i <= case.rows) {
        let end = if start == 0 {
            case.rows
        } else {
            case.rows.min(start + 19)
        };
        let batch = reader.read(&[1, 0], start as u64..end as u64)?;
        assert_eq!(batch.row_count(), end - start);
        assert!(batch.columns().iter().all(|v| v.null_count() == 0));
        let Form::Flat(Data::UInt64(second)) = batch.columns()[0].form() else {
            panic!("expected UInt64")
        };
        let Form::Flat(Data::UInt32(first)) = batch.columns()[1].form() else {
            panic!("expected UInt32")
        };
        assert_eq!(first.as_slice(), &a[start..end], "{case:?}");
        assert_eq!(second.as_slice(), &b[start..end], "{case:?}");
    }
    Ok(())
}

#[test]
fn packed_fixture_matches_both_writers() -> BrewResult<()> {
    let case = cases(false)[0];
    check(case, PACKED, true)?;
    wire::assert_golden(PACKED);
    let bytes = write(case)?;
    check(case, &bytes, false)?;
    wire::assert_golden(&bytes);
    Ok(())
}

#[test]
fn seeded_integer_compatibility() {
    let dir = std::env::var_os("BREW_VORTEX_MATRIX").map(PathBuf::from);
    let full = std::env::var("BREW_VORTEX_FULL").as_deref() == Ok("1");
    for case in cases(full) {
        let name = case.name();
        let output = write(case).unwrap_or_else(|e| panic!("Brew write {case:?}: {e}"));
        check(case, &output, false).unwrap_or_else(|e| panic!("Brew read {case:?}: {e}"));
        if let Some(dir) = &dir {
            let path = dir.join(format!("{name}.vortex"));
            let official = fs::read(&path).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            check(case, &official, true).unwrap_or_else(|e| panic!("official input {case:?}: {e}"));
            fs::write(dir.join(format!("{name}.brew")), output).unwrap();
        }
    }
}
