//! Standalone official writer and reader, built only by verify.sh.
#[path = "../../fixtures/cases.rs"]
mod cases;
use std::{path::Path, sync::Arc};
use vortex::{
    VortexSessionDefault,
    array::{
        ArrayRef, IntoArray, VortexSessionExecute,
        arrays::{BoolArray, ListArray, PrimitiveArray, StructArray, VarBinArray},
        stream::ArrayStreamExt,
        validity::Validity,
    },
    buffer::{Buffer, ByteBuffer, ByteBufferMut, buffer},
    editions::{CORE_2026_08_3, EditionSessionExt},
    file::{OpenOptionsSessionExt, WriteOptionsSessionExt},
    layout::layouts::{
        chunked::writer::ChunkedLayoutStrategy, flat::writer::FlatLayoutStrategy,
        struct_::writer::StructStrategy,
    },
    session::VortexSession,
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[tokio::main]
async fn main() -> Result<()> {
    let session = VortexSession::default();
    session.enable_edition(CORE_2026_08_3)?;
    let dir = std::path::PathBuf::from(std::env::var("BREW_VORTEX_MATRIX")?);
    let generate = match std::env::args().nth(1).as_deref() {
        Some("generate") => true,
        Some("check") => false,
        _ => return Err("usage: interop generate|check".into()),
    };
    let full = std::env::var("BREW_VORTEX_FULL").as_deref() == Ok("1");
    let values =
        <VarBinArray as FromIterator<_>>::from_iter([Some(&b"a"[..]), None, Some(&b""[..])]);
    let list = ListArray::try_new(
        values.into_array(),
        PrimitiveArray::new(buffer![0u32, 2, 2, 3], Validity::NonNullable).into_array(),
        Validity::NonNullable,
        &mut session.create_execution_ctx(),
    )?;
    use vortex::{
        array::arrays::ConstantArray,
        encodings::fastlanes::{BitPacked, FoR},
    };
    let mut ctx = session.create_execution_ctx();
    let kind = PrimitiveArray::new(buffer![2u32, 1, 0], Validity::NonNullable).into_array();
    let array = StructArray::from_fields(&[
        (
            "id",
            PrimitiveArray::new(buffer![1u64, u64::MAX, 3], Validity::NonNullable).into_array(),
        ),
        ("part", list.into_array()),
        ("kind", BitPacked::encode(&kind, 2, &mut ctx)?.into_array()),
        (
            "base",
            FoR::encode(
                PrimitiveArray::new(buffer![500u64, 502, 501], Validity::NonNullable),
                &mut ctx,
            )?
            .into_array(),
        ),
        ("constant", ConstantArray::new(7u32, 3).into_array()),
        (
            "small",
            PrimitiveArray::new(buffer![-1i32, 0, 9], Validity::NonNullable).into_array(),
        ),
        (
            "seq",
            PrimitiveArray::new(buffer![1i64, i64::MIN, 4], Validity::NonNullable).into_array(),
        ),
        (
            "flag",
            BoolArray::from_iter([true, false, true]).into_array(),
        ),
        (
            "name",
            <VarBinArray as FromIterator<_>>::from_iter([Some("é"), None, Some("")]).into_array(),
        ),
    ])?
    .into_array();
    if generate {
        write(&session, array, &dir.join("official.vortex")).await?;
    } else {
        let path = std::path::PathBuf::from(std::env::var("BREW_VORTEX_INTEROP_OUTPUT")?);
        check(&session, &path, array).await?;
        let a: Vec<u32> = (0..1025).map(|i| 100 + i % 31).collect();
        let b: Vec<u64> = (0..1025).map(|i| 500 + i % 31).collect();
        check(
            &session,
            &path.with_extension("packed"),
            pair(&session, a, b, None)?,
        )
        .await?;
    }
    let elements = <VarBinArray as FromIterator<_>>::from_iter([None, Some(&[0xffu8, 0][..])]);
    let part = ListArray::try_new(
        elements.into_array(),
        PrimitiveArray::new(buffer![0u32, 0, 0, 2], Validity::NonNullable).into_array(),
        Validity::from_iter([false, true, true]),
        &mut ctx,
    )?;
    let edge = StructArray::from_fields(&[
        (
            "flag",
            BoolArray::from_iter([Some(true), None, Some(false)]).into_array(),
        ),
        (
            "text",
            <VarBinArray as FromIterator<_>>::from_iter([
                Some("abcdefghijklmnopqrstuv"),
                None,
                Some(""),
            ])
            .into_array(),
        ),
        ("part", part.into_array()),
        (
            "missing",
            ConstantArray::new(vortex::array::scalar::Scalar::null_native::<u64>(), 3).into_array(),
        ),
    ])?
    .into_array();
    if generate {
        write(&session, edge, &dir.join("edge.vortex")).await?;
    } else {
        check(&session, &dir.join("edge.brew"), edge).await?;
    }
    let cases = cases::cases(full);
    for case in &cases {
        let name = case.name();
        let bits = (generate && case.rows > 1).then_some(case.width as u8);
        let input = pair(&session, case.a(), case.b(), bits)?;
        if generate {
            write(&session, input, &dir.join(format!("{name}.vortex"))).await?;
        } else {
            check(&session, &dir.join(format!("{name}.brew")), input).await?;
        }
    }
    println!(
        "{} {} matrix files using Vortex 0.99.0 core2026.08.3",
        if generate { "generated" } else { "checked" },
        cases.len()
    );
    Ok(())
}

fn pair(session: &VortexSession, a: Vec<u32>, b: Vec<u64>, width: Option<u8>) -> Result<ArrayRef> {
    let mut a = PrimitiveArray::new(Buffer::copy_from(a), Validity::NonNullable).into_array();
    let mut b = PrimitiveArray::new(Buffer::copy_from(b), Validity::NonNullable).into_array();
    if let Some(width) = width {
        use vortex::encodings::fastlanes::BitPacked;
        let mut ctx = session.create_execution_ctx();
        a = BitPacked::encode(&a, width.min(31), &mut ctx)?.into_array();
        b = BitPacked::encode(&b, width, &mut ctx)?.into_array();
    }
    Ok(StructArray::from_fields(&[("a", a), ("b", b)])?.into_array())
}

async fn check(session: &VortexSession, path: &Path, expected: ArrayRef) -> Result<()> {
    let file = session
        .open_options()
        .open_buffer(ByteBuffer::copy_from(std::fs::read(path)?))?;
    let actual = file.scan()?.into_array_stream()?.read_all().await?;
    assert_eq!(actual.len(), expected.len(), "{path:?}");
    assert_eq!(actual.dtype(), expected.dtype(), "{path:?}");
    assert!(
        vortex::aggregate_fn::fns::all_non_distinct::all_non_distinct(
            &actual,
            &expected,
            &mut session.create_execution_ctx()
        )?,
        "{path:?}"
    );
    Ok(())
}

async fn write(session: &VortexSession, array: ArrayRef, path: &Path) -> Result<()> {
    let flat = Arc::new(FlatLayoutStrategy::default());
    let chunked = Arc::new(ChunkedLayoutStrategy::new(FlatLayoutStrategy::default()));
    let strategy = StructStrategy::new(flat, chunked);
    let mut bytes = ByteBufferMut::empty();
    session
        .write_options()
        .with_strategy(Arc::new(strategy))
        .with_file_statistics(vec![])
        .write(&mut bytes, array.to_array_stream())
        .await?;
    std::fs::write(path, bytes)?;
    Ok(())
}
