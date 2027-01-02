//! Little-endian primitives and the first-generation, unpatched FastLanes codecs.
use super::*;
use brew_vector::FASTLANES_BLOCK_ROWS as BLOCK;
use fastlanes::BitPacking;

#[derive(Message)]
struct Packed {
    #[prost(uint32, tag = "1")]
    bit_width: u32,
    #[prost(uint32, tag = "2")]
    offset: u32,
    #[prost(bytes, optional, tag = "3")]
    patches: Option<Vec<u8>>,
}

const _: () = assert!(BLOCK == 1024);
const STRIPE_BYTES: usize = BLOCK / 8;

// The physical integer width controls the lane permutation. Keep u32 and
// u64 native here, converting only at the little-endian file boundary.
fn pack<T: BitPacking + Default, const N: usize>(
    values: &[T],
    base: T,
    width: usize,
    to_bytes: fn(T) -> [u8; N],
) -> Vec<u8> {
    assert!((1..T::T).contains(&width));
    let mut bytes = Vec::with_capacity(values.len().div_ceil(BLOCK) * width * STRIPE_BYTES);
    let mut scratch = [T::default(); BLOCK];
    let packed = &mut scratch[..T::LANES * width];
    for chunk in values.chunks(BLOCK) {
        let mut block = [T::default(); BLOCK];
        for (dst, &v) in block.iter_mut().zip(chunk) {
            *dst = v - base;
        }
        // SAFETY: the input is a full 1024-element array, zero-padded on
        // the last block. The typed output has exactly 1024 * width / T::T words.
        unsafe { T::unchecked_pack(width, &block, packed) }
        for &word in packed.iter() {
            bytes.extend_from_slice(&to_bytes(word));
        }
    }
    bytes
}

impl<'a> Encoder<'a, '_> {
    pub(super) fn integer(&mut self, data: &Data, valid: &[Node<'a>]) -> BrewResult<Node<'a>> {
        macro_rules! primitive {
            ($values:expr,$t:ty) => {{
                let bytes: Vec<_> = $values.iter().flat_map(|v| v.to_le_bytes()).collect();
                self.node(
                    PRIMITIVE,
                    &[],
                    valid,
                    Some((&bytes, size_of::<$t>().ilog2() as u8)),
                )
            }};
        }
        macro_rules! unsigned {
            ($buffer:expr,$t:ty,$scalar:ident) => {{
                let values = $buffer.as_slice();
                if let (Some(&base), Some(&max)) = (values.iter().min(), values.iter().max()) {
                    let width = (<$t>::BITS - (max - base).leading_zeros()) as usize;
                    // Include padding when deciding whether compression saves bytes.
                    if width > 0
                        && values.len().div_ceil(BLOCK) * width * STRIPE_BYTES < size_of_val(values)
                    {
                        let bytes = pack(values, base, width, <$t>::to_le_bytes);
                        let metadata = Packed {
                            bit_width: width as u32,
                            ..Default::default()
                        }
                        .encode_to_vec();
                        let child = self.node(
                            PACKED,
                            &metadata,
                            valid,
                            Some((&bytes, size_of::<$t>().ilog2() as u8)),
                        )?;
                        if base == 0 {
                            return Ok(child);
                        }
                        let scalar = ScalarValue::$scalar(base);
                        return self.node(FOR, &scalar::encode(&scalar)?, &[child], None);
                    }
                }
                primitive!(values, $t)
            }};
        }
        match data {
            Data::UInt32(b) => unsigned!(b, u32, UInt32),
            Data::UInt64(b) => unsigned!(b, u64, UInt64),
            Data::Int32(b) => primitive!(b.as_slice(), i32),
            Data::Int64(b) => primitive!(b.as_slice(), i64),
            _ => Err(BrewError::unsupported("unsupported Vortex primitive")),
        }
    }
}

fn unpack<T: BitPacking + Default, const N: usize>(
    data: &[u8],
    m: &Packed,
    len: usize,
    from_bytes: fn([u8; N]) -> T,
) -> BrewResult<Vec<T>> {
    let width = m.bit_width as usize;
    let mut off = m.offset as usize;
    if m.patches.is_some() {
        return Err(BrewError::unsupported("patched FastLanes"));
    }
    if !(1..T::T).contains(&width)
        || off >= BLOCK
        || len
            .checked_add(off)
            .and_then(|n| n.div_ceil(BLOCK).checked_mul(width * STRIPE_BYTES))
            != Some(data.len())
    {
        return Err(bad());
    }
    let mut out = Vec::with_capacity(len);
    let mut scratch = [T::default(); BLOCK];
    let packed = &mut scratch[..T::LANES * width];
    for bytes in data.chunks_exact(width * STRIPE_BYTES) {
        // File bytes can be unaligned. Load them into native aligned storage.
        for (dst, src) in packed.iter_mut().zip(bytes.as_chunks::<N>().0) {
            *dst = from_bytes(*src);
        }
        let mut block = [T::default(); BLOCK];
        // SAFETY: width is in 1..T::T and packed is exactly T::LANES * width
        // aligned words. Every block decodes into 1024 slots, including the tail.
        unsafe { T::unchecked_unpack(width, packed, &mut block) }
        let take = (len - out.len()).min(BLOCK - off);
        out.extend_from_slice(&block[off..off + take]);
        off = 0;
    }
    Ok(out)
}

pub(super) fn decode(data: &[u8], meta: Option<&[u8]>, ty: &Type, len: usize) -> BrewResult<Data> {
    macro_rules! materialize {
        ($kind:ident,$t:ty,$word:ty) => {{
            let values = if let Some(meta) = meta {
                let words = unpack(data, &proto(meta)?, len, <$word>::from_le_bytes)?;
                words.into_iter().map(|x| x as $t).collect()
            } else {
                let (words, tail) = data.as_chunks::<{ size_of::<$t>() }>();
                if !tail.is_empty() || words.len() != len {
                    return Err(bad());
                }
                words.iter().copied().map(<$t>::from_le_bytes).collect()
            };
            Data::$kind(Buffer::from_vec(values))
        }};
    }
    Ok(match ty {
        Type::UInt32 => materialize!(UInt32, u32, u32),
        Type::UInt64 => materialize!(UInt64, u64, u64),
        Type::Int32 => materialize!(Int32, i32, u32),
        Type::Int64 => materialize!(Int64, i64, u64),
        _ => return Err(bad()),
    })
}

pub(super) fn restore(values: Vector, base: ScalarValue) -> BrewResult<Vector> {
    macro_rules! add {
        ($kind:ident,$b:expr,$base:expr) => {
            Data::$kind(Buffer::from_vec(
                $b.as_slice()
                    .iter()
                    .map(|x| x.wrapping_add($base))
                    .collect(),
            ))
        };
    }
    let data = match (values.form(), base) {
        (Form::Flat(Data::UInt32(b)), ScalarValue::UInt32(v)) => add!(UInt32, b, v),
        (Form::Flat(Data::UInt64(b)), ScalarValue::UInt64(v)) => add!(UInt64, b, v),
        (Form::Flat(Data::Int32(b)), ScalarValue::Int32(v)) => add!(Int32, b, v),
        (Form::Flat(Data::Int64(b)), ScalarValue::Int64(v)) => add!(Int64, b, v),
        _ => return Err(bad()),
    };
    Vector::new_unbounded(
        values.logical_type().clone(),
        values.len(),
        values.validity().clone(),
        Form::Flat(data),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn packed_widths_partial_blocks_and_nonzero_offset() -> BrewResult<()> {
        for bits in [32, 64] {
            for width in 1..bits {
                let mask = (1u64 << width) - 1;
                let values: Vec<_> = (0..BLOCK + 11)
                    .map(|i| (i as u64).wrapping_mul(0x9e3779b97f4a7c15) & mask)
                    .collect();
                let bytes = if bits == 32 {
                    pack(
                        &values.iter().map(|&v| v as u32).collect::<Vec<_>>(),
                        0,
                        width,
                        u32::to_le_bytes,
                    )
                } else {
                    pack(&values, 0, width, u64::to_le_bytes)
                };
                let metadata = Packed {
                    bit_width: width as u32,
                    offset: 3,
                    patches: None,
                }
                .encode_to_vec();
                let ty = if bits == 32 {
                    Type::UInt32
                } else {
                    Type::UInt64
                };
                match decode(&bytes, Some(&metadata), &ty, values.len() - 3)? {
                    Data::UInt32(b) => assert!(
                        b.as_slice()
                            .iter()
                            .map(|&x| u64::from(x))
                            .eq(values[3..].iter().copied())
                    ),
                    Data::UInt64(b) => assert_eq!(b.as_slice(), &values[3..]),
                    _ => panic!("expected integer"),
                }
                assert!(decode(&bytes[1..], Some(&metadata), &ty, values.len() - 3).is_err());
            }
        }
        Ok(())
    }
    #[test]
    fn unaligned_input_and_invalid_block_metadata() -> BrewResult<()> {
        let values = (0..BLOCK + 1).map(|i| i as u64 % 8).collect::<Vec<_>>();
        let mut bytes = vec![0];
        bytes.extend(pack(&values, 0, 3, u64::to_le_bytes));
        let input = &bytes[1..];
        let mut meta = Packed {
            bit_width: 3,
            offset: 1023,
            patches: None,
        };
        assert_eq!(unpack(input, &meta, 2, u64::from_le_bytes)?, &[7, 0]);
        assert!(unpack(input, &meta, usize::MAX, u64::from_le_bytes).is_err());
        assert!(unpack(input, &meta, 1, u64::from_le_bytes).is_err());
        meta.offset = 1024;
        assert!(unpack(input, &meta, 2, u64::from_le_bytes).is_err());
        meta.offset = 0;
        for width in [0, 64, u32::MAX] {
            meta.bit_width = width;
            assert!(unpack(input, &meta, values.len(), u64::from_le_bytes).is_err());
        }
        meta.bit_width = 3;
        meta.patches = Some(vec![]);
        assert!(unpack(input, &meta, values.len(), u64::from_le_bytes).is_err());
        Ok(())
    }
}
