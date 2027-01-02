//! Standalone official writer and reader, built only by verify.sh.
use std::sync::Arc;
use vortex::{
    VortexSessionDefault,
    array::{
        IntoArray, VortexSessionExecute,
        arrays::{BoolArray, ListArray, PrimitiveArray, StructArray, VarBinArray},
        validity::Validity,
    },
    buffer::{ByteBufferMut, buffer},
    file::WriteOptionsSessionExt,
    layout::layouts::{
        chunked::writer::ChunkedLayoutStrategy, flat::writer::FlatLayoutStrategy,
        struct_::writer::StructStrategy,
    },
    session::VortexSession,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let session = VortexSession::default();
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
    if let Some(path) = std::env::args().nth(1) {
        use vortex::{
            array::stream::ArrayStreamExt, buffer::ByteBuffer, file::OpenOptionsSessionExt,
        };
        let packed = std::path::Path::new(&path).with_extension("packed");
        let a: Vec<u32> = (0..1025).map(|i| 100 + i % 31).collect();
        let b: Vec<u64> = (0..1025).map(|i| 500 + i % 31).collect();
        let want = StructArray::from_fields(&[
            (
                "a",
                PrimitiveArray::new(vortex::buffer::Buffer::copy_from(a), Validity::NonNullable)
                    .into_array(),
            ),
            (
                "b",
                PrimitiveArray::new(vortex::buffer::Buffer::copy_from(b), Validity::NonNullable)
                    .into_array(),
            ),
        ])?
        .into_array();
        for (input, expected) in [(packed, want), (path.into(), array)] {
            let file = session
                .open_options()
                .open_buffer(ByteBuffer::copy_from(std::fs::read(input)?))?;
            let actual = file.scan()?.into_array_stream()?.read_all().await?;
            assert_eq!(actual.len(), expected.len());
            assert_eq!(actual.dtype(), expected.dtype());
            assert!(
                vortex::aggregate_fn::fns::all_non_distinct::all_non_distinct(
                    &actual, &expected, &mut ctx
                )?
            );
        }
        return Ok(());
    }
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
    std::fs::write("official.vortex", bytes)?;
    Ok(())
}
