//! Little-endian primitives and the first-generation, unpatched FastLanes codecs.
use super::*;
use brew_vector::FASTLANES_BLOCK_ROWS as BLOCK;

#[derive(Message)]
struct Packed {
    #[prost(uint32, tag = "1")]
    bit_width: u32,
    #[prost(uint32, tag = "2")]
    offset: u32,
    #[prost(bytes, optional, tag = "3")]
    patches: Option<Vec<u8>>,
}

// FastLanes stores one lane in every word of a 128-byte stripe. The u64-only
// brew-vector layout uses a different row permutation and cannot be copied.
fn address(index: usize, bits: usize, width: usize) -> (usize, usize) {
    const ORDER: [usize; 8] = [0, 4, 2, 6, 1, 5, 3, 7];
    let i = index % BLOCK;
    let lanes = BLOCK / bits;
    let lane = i % lanes;
    let row = ORDER[(i % 128 - lane) / 16] * 8 + i / 128;
    let bit = row * width;
    (
        (index / BLOCK * width + bit / bits) * lanes + lane,
        bit % bits,
    )
}

fn pack(values: &[u64], base: u64, bits: usize, width: usize) -> Vec<u8> {
    let lanes = BLOCK / bits;
    let mut words = vec![0u64; values.len().div_ceil(BLOCK) * width * lanes];
    for (i, v) in values.iter().enumerate() {
        let (idx, shift) = address(i, bits, width);
        let delta = v - base;
        words[idx] |= delta << shift;
        if shift + width > bits {
            words[idx + lanes] |= delta >> (bits - shift);
        }
    }
    let mut out = Vec::with_capacity(words.len() * bits / 8);
    for word in words {
        out.extend_from_slice(&word.to_le_bytes()[..bits / 8]);
    }
    out
}

impl<'a> Encoder<'a, '_> {
    pub(super) fn integer(&mut self, data: &Data, valid: &[Node<'a>]) -> BrewResult<Node<'a>> {
        let (values, bits, align) = match data {
            Data::UInt32(b) => (
                b.as_slice()
                    .iter()
                    .map(|&v| u64::from(v))
                    .collect::<Vec<_>>(),
                32,
                2,
            ),
            Data::UInt64(b) => (b.as_slice().to_vec(), 64, 3),
            Data::Int32(b) => (b.as_slice().iter().map(|&v| v as u64).collect(), 32, 2),
            Data::Int64(b) => (b.as_slice().iter().map(|&v| v as u64).collect(), 64, 3),
            _ => return Err(BrewError::unsupported("unsupported Vortex primitive")),
        };
        if matches!(data, Data::UInt32(_) | Data::UInt64(_)) && !values.is_empty() {
            let base = *values.iter().min().ok_or_else(bad)?;
            let max = *values.iter().max().ok_or_else(bad)?;
            let width = (64 - (max - base).leading_zeros()) as usize;
            // Only pack when a padded final block still saves payload bytes.
            if width > 0
                && width < bits
                && values.len().div_ceil(BLOCK) * width * BLOCK < values.len() * bits
            {
                let bytes = pack(&values, base, bits, width);
                let metadata = Packed {
                    bit_width: width as u32,
                    ..Default::default()
                }
                .encode_to_vec();
                let child = self.node(PACKED, &metadata, valid, Some((&bytes, align)))?;
                if base == 0 {
                    return Ok(child);
                }
                let base = if bits == 32 {
                    ScalarValue::UInt32(base as u32)
                } else {
                    ScalarValue::UInt64(base)
                };
                return self.node(FOR, &scalar::encode(&base)?, &[child], None);
            }
        }
        let mut bytes = Vec::with_capacity(values.len() * bits / 8);
        for value in values {
            bytes.extend_from_slice(&value.to_le_bytes()[..bits / 8]);
        }
        self.node(PRIMITIVE, &[], valid, Some((&bytes, align)))
    }
}

pub(super) fn decode(data: &[u8], meta: Option<&[u8]>, ty: &Type, len: usize) -> BrewResult<Data> {
    let bits = match ty {
        Type::Int32 | Type::UInt32 => 32usize,
        Type::Int64 | Type::UInt64 => 64,
        _ => return Err(bad()),
    };
    let word = |i: usize| {
        let mut bytes = [0; 8];
        let size = bits / 8;
        bytes[..size].copy_from_slice(&data[i * size..(i + 1) * size]);
        u64::from_le_bytes(bytes)
    };
    let packed = if let Some(meta) = meta {
        let m = proto::<Packed>(meta)?;
        let width = m.bit_width as usize;
        let off = m.offset as usize;
        if m.patches.is_some() {
            return Err(BrewError::unsupported("patched FastLanes"));
        }
        if width == 0
            || width >= bits
            || off >= BLOCK
            || len
                .checked_add(off)
                .and_then(|n| n.div_ceil(BLOCK).checked_mul(width * 128))
                != Some(data.len())
        {
            return Err(bad());
        }
        Some((width, off))
    } else {
        if len.checked_mul(bits / 8) != Some(data.len()) {
            return Err(bad());
        }
        None
    };
    let values = (0..len).map(|i| {
        let Some((width, off)) = packed else {
            return word(i);
        };
        let (idx, shift) = address(i + off, bits, width);
        let mut v = word(idx) >> shift;
        if shift + width > bits {
            v |= word(idx + BLOCK / bits) << (bits - shift);
        }
        v & ((1 << width) - 1)
    });
    macro_rules! materialize {
        ($kind:ident,$t:ty) => {
            Data::$kind(Buffer::from_vec(values.map(|x| x as $t).collect()))
        };
    }
    Ok(match ty {
        Type::UInt32 => materialize!(UInt32, u32),
        Type::UInt64 => materialize!(UInt64, u64),
        Type::Int32 => materialize!(Int32, i32),
        Type::Int64 => materialize!(Int64, i64),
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
                let bytes = pack(&values, 0, bits, width);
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
}
