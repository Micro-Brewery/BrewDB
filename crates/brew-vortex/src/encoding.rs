//! Standard Vortex flat segments. Each segment ends with a FlatBuffer
//! describing its buffer slices and encoding tree, then a u32 footer length.
mod integer;
mod scalar;
use crate::fb::array as fb;
use brew_common::{BrewError, BrewResult, LogicalType as Type};
use brew_vector::{
    Bitmap, Buffer, Data, Form, ListOffsets, ScalarValue, StringView, Validity, Vector,
};
use flatbuffers::{FlatBufferBuilder, WIPOffset};
use prost::Message;

const PRIMITIVE: &str = "vortex.primitive";
const BOOL: &str = "vortex.bool";
const CONSTANT: &str = "vortex.constant";
const VARBIN: &str = "vortex.varbin";
const LIST: &str = "vortex.list";
const STRUCT: &str = "vortex.struct";
const PACKED: &str = "fastlanes.bitpacked";
const FOR: &str = "fastlanes.for";

fn bad() -> BrewError {
    BrewError::corruption("invalid Vortex array segment")
}
fn proto<T: Message + Default>(bytes: &[u8]) -> BrewResult<T> {
    T::decode(bytes).map_err(|_| bad())
}

#[derive(Message)]
struct BoolMetadata {
    #[prost(uint32, tag = "1")]
    offset: u32,
}
#[derive(Message)]
struct VarBinMetadata {
    #[prost(int32, tag = "1")]
    offsets_ptype: i32,
}
#[derive(Message)]
struct ListMetadata {
    #[prost(uint64, tag = "1")]
    elements_len: u64,
    #[prost(int32, tag = "2")]
    offset_ptype: i32,
}
// A tiny constant segment must not expand into an arbitrarily large list
// when consecutive physical batches are joined.
fn check_elements(len: usize) -> BrewResult<()> {
    if len > brew_vector::MAX_VECTOR_CHUNK_SIZE {
        return Err(BrewError::unsupported(
            "Vortex list child exceeds batch limit",
        ));
    }
    Ok(())
}
const U32_PTYPE: i32 = 2;
type Node<'a> = WIPOffset<fb::ArrayNode<'a>>;
struct Encoder<'a, 'b> {
    ids: &'b mut Vec<String>,
    builder: FlatBufferBuilder<'a>,
    data: Vec<u8>,
    buffers: Vec<fb::Buffer>,
}

pub(crate) fn encode(
    vector: &Vector,
    nullable: bool,
    ids: &mut Vec<String>,
) -> BrewResult<Vec<u8>> {
    let mut enc = Encoder {
        ids,
        builder: FlatBufferBuilder::new(),
        data: vec![],
        buffers: vec![],
    };
    let root = enc.column(vector, nullable)?;
    let buffers = enc.builder.create_vector(&enc.buffers);
    let array = fb::Array::create(
        &mut enc.builder,
        &fb::ArrayArgs {
            root: Some(root),
            buffers: Some(buffers),
        },
    );
    enc.builder.finish_minimal(array);
    let footer = enc.builder.finished_data();
    enc.data.resize(enc.data.len().next_multiple_of(8), 0);
    enc.data.extend_from_slice(footer);
    enc.data
        .extend_from_slice(&(footer.len() as u32).to_le_bytes());
    Ok(enc.data)
}

impl<'a> Encoder<'a, '_> {
    fn node(
        &mut self,
        id: &str,
        meta: &[u8],
        children: &[Node<'a>],
        data: Option<(&[u8], u8)>,
    ) -> BrewResult<Node<'a>> {
        let idx = self.ids.iter().position(|v| v == id).unwrap_or_else(|| {
            self.ids.push(id.to_owned());
            self.ids.len() - 1
        });
        let encoding = idx.try_into().map_err(|_| bad())?;
        let metadata = self.builder.create_vector(meta);
        let children = self.builder.create_vector(children);
        let buffers = if let Some((bytes, align)) = data {
            let idx = u16::try_from(self.buffers.len()).map_err(|_| bad())?;
            let start = self.data.len().next_multiple_of(1 << align);
            let padding = (start - self.data.len()) as u16;
            self.buffers.push(fb::Buffer::new(
                padding,
                align,
                fb::Compression::None,
                bytes
                    .len()
                    .try_into()
                    .map_err(|_| BrewError::invalid_input("Vortex buffer exceeds u32"))?,
            ));
            self.data.resize(start, 0);
            self.data.extend_from_slice(bytes);
            Some(self.builder.create_vector(&[idx]))
        } else {
            None
        };
        Ok(fb::ArrayNode::create(
            &mut self.builder,
            &fb::ArrayNodeArgs {
                encoding,
                metadata: Some(metadata),
                children: Some(children),
                buffers,
                stats: None,
            },
        ))
    }
    fn bitmap(&mut self, mask: &Bitmap, children: &[Node<'a>]) -> BrewResult<Node<'a>> {
        let mut bytes = vec![0; mask.len().div_ceil(8)];
        for i in 0..mask.len() {
            if mask.get(i) == Some(true) {
                bytes[i / 8] |= 1 << (i % 8);
            }
        }
        self.node(BOOL, &[], children, Some((&bytes, 0)))
    }
    fn offsets(&mut self, values: &[u32]) -> BrewResult<Node<'a>> {
        let bytes: Vec<_> = values.iter().flat_map(|x| x.to_le_bytes()).collect();
        self.node(PRIMITIVE, &[], &[], Some((&bytes, 2)))
    }
    fn column(&mut self, v: &Vector, nullable: bool) -> BrewResult<Node<'a>> {
        if !nullable && v.null_count() != 0 {
            return Err(BrewError::invalid_input("null in required Vortex column"));
        }
        if let Form::Constant(s) = v.form() {
            if v.logical_type().is_nested() {
                return Err(BrewError::unsupported("nested Vortex constant"));
            }
            if s.is_null() && !nullable || !s.is_null() && v.null_count() != 0 {
                return Err(BrewError::unsupported("masked constant"));
            }
            return self.node(CONSTANT, &[], &[], Some((&scalar::encode(s)?, 0)));
        }
        let valid = match v.validity() {
            Validity::AllValid => None,
            Validity::AllInvalid => Some(self.bitmap(&Bitmap::new_all_unset(v.len()), &[])?),
            Validity::Mask(mask) => Some(self.bitmap(mask, &[])?),
        };
        match v.form() {
            Form::Flat(Data::Bool(mask)) => self.bitmap(mask, valid.as_slice()),
            Form::Flat(data) => self.integer(data, valid.as_slice()),
            Form::StringView { views, arena } => {
                let mut bytes = vec![];
                let mut offsets = vec![0];
                for view in views.as_slice() {
                    let value = view.as_bytes(arena.as_slice())?;
                    if v.logical_type() == &Type::Utf8 {
                        std::str::from_utf8(value)
                            .map_err(|_| BrewError::invalid_input("invalid UTF-8"))?;
                    }
                    bytes.extend_from_slice(value);
                    offsets.push(u32::try_from(bytes.len()).map_err(|_| {
                        BrewError::invalid_input("Vortex string buffer exceeds u32")
                    })?);
                }
                let mut children = vec![self.offsets(&offsets)?];
                children.extend(valid);
                let meta = VarBinMetadata {
                    offsets_ptype: U32_PTYPE,
                };
                self.node(VARBIN, &meta.encode_to_vec(), &children, Some((&bytes, 0)))
            }
            Form::List {
                child,
                offsets: Some(offsets),
                fixed_size: None,
            } => {
                let mut values = (0..offsets.len())
                    .map(|i| {
                        offsets
                            .get(i)
                            .and_then(|x| x.try_into().ok())
                            .ok_or_else(|| BrewError::invalid_input("list offset exceeds u32"))
                    })
                    .collect::<BrewResult<Vec<_>>>()?;
                let start = values[0];
                let end = *values.last().ok_or_else(bad)?;
                check_elements((end - start) as usize)?;
                let sliced;
                let child = if start == 0 && end as usize == child.len() {
                    child.as_ref()
                } else {
                    for x in &mut values {
                        *x -= start;
                    }
                    sliced = child.slice(start as usize, (end - start) as usize)?;
                    &sliced
                };
                let mut children = vec![self.column(child, true)?, self.offsets(&values)?];
                children.extend(valid);
                let meta = ListMetadata {
                    elements_len: child.len() as u64,
                    offset_ptype: U32_PTYPE,
                };
                self.node(LIST, &meta.encode_to_vec(), &children, None)
            }
            Form::Struct { fields } => {
                let Type::Struct(types) = v.logical_type() else {
                    return Err(bad());
                };
                let mut children: Vec<_> = valid.into_iter().collect();
                for (field, ty) in fields.iter().zip(types) {
                    children.push(self.column(field, ty.nullable)?);
                }
                self.node(STRUCT, &[], &children, None)
            }
            _ => Err(BrewError::unsupported(
                "unsupported Vortex input vector form",
            )),
        }
    }
}

struct Decoder<'a> {
    ids: &'a [String],
    buffers: Vec<&'a [u8]>,
}

pub(crate) fn decode(
    data: &[u8],
    ty: &Type,
    nullable: bool,
    len: usize,
    ids: &[String],
) -> BrewResult<Vector> {
    let (payload, tail) = data.split_at(data.len().checked_sub(4).ok_or_else(bad)?);
    let size = u32::from_le_bytes(tail.try_into().map_err(|_| bad())?) as usize;
    let (mut bytes, footer) = payload.split_at(payload.len().checked_sub(size).ok_or_else(bad)?);
    let array = fb::root_as_array(footer).map_err(|_| bad())?;
    let mut buffers = vec![];
    for desc in array.buffers().into_iter().flatten() {
        if desc.compression() != fb::Compression::None || desc.alignment_exponent() > 31 {
            return Err(BrewError::unsupported(
                "Vortex buffer compression or alignment",
            ));
        }
        let start = desc.padding() as usize;
        let (b, rest) = bytes
            .get(start..)
            .and_then(|s| s.split_at_checked(desc.length() as usize))
            .ok_or_else(bad)?;
        buffers.push(b);
        bytes = rest;
    }
    Decoder { ids, buffers }.column(array.root().ok_or_else(bad)?, ty, nullable, len)
}

impl<'a> Decoder<'a> {
    fn id(&self, n: fb::ArrayNode<'_>) -> BrewResult<&str> {
        self.ids
            .get(n.encoding() as usize)
            .map(|s| s.as_str())
            .ok_or_else(bad)
    }
    fn data(&self, n: fb::ArrayNode<'_>) -> BrewResult<&'a [u8]> {
        let indexes = n.buffers().ok_or_else(bad)?;
        if indexes.len() != 1 {
            return Err(bad());
        }
        self.buffers
            .get(indexes.get(0) as usize)
            .copied()
            .ok_or_else(bad)
    }
    fn offsets(
        &self,
        n: fb::ArrayNode<'_>,
        ptype: i32,
        len: usize,
        limit: usize,
    ) -> BrewResult<Vec<u32>> {
        let ty = match ptype {
            2 => Type::UInt32,
            3 => Type::UInt64,
            6 => Type::Int32,
            7 => Type::Int64,
            _ => return Err(BrewError::unsupported("Vortex offset type")),
        };
        let count = len.checked_add(1).ok_or_else(bad)?;
        let result = {
            let vector = self.column(n, &ty, false, count)?;
            macro_rules! convert {
                ($b:expr) => {
                    $b.as_slice()
                        .iter()
                        .map(|&x| u32::try_from(x).map_err(|_| bad()))
                        .collect::<BrewResult<Vec<_>>>()?
                };
            }
            match vector.form() {
                Form::Flat(Data::UInt32(b)) => b.as_slice().to_vec(),
                Form::Flat(Data::UInt64(b)) => convert!(b),
                Form::Flat(Data::Int32(b)) => convert!(b),
                Form::Flat(Data::Int64(b)) => convert!(b),
                _ => return Err(bad()),
            }
        };
        if !result.is_sorted() || result.last().is_none_or(|&x| x as usize > limit) {
            return Err(bad());
        }
        Ok(result)
    }
    fn column(
        &self,
        n: fb::ArrayNode<'_>,
        ty: &Type,
        nullable: bool,
        len: usize,
    ) -> BrewResult<Vector> {
        let id = self.id(n)?;
        let meta = n.metadata().map_or(&[][..], |m| m.bytes());
        let children = n.children();
        let count = children.map_or(0, |c| c.len());
        let child = |i: usize| {
            children
                .filter(|c| i < c.len())
                .map(|c| c.get(i))
                .ok_or_else(bad)
        };
        let nb = n.buffers().map_or(0, |v| v.len());
        if matches!(id, STRUCT | FOR | LIST) && nb != 0 {
            return Err(bad());
        }
        if matches!(id, STRUCT | CONSTANT | PRIMITIVE) && !meta.is_empty() {
            return Err(bad());
        }
        let required = match (id, ty) {
            (FOR, _) if count == 1 => {
                let base = scalar::decode(meta, ty, false)?;
                let values = self.column(child(0)?, ty, nullable, len)?;
                return integer::restore(values, base);
            }
            (CONSTANT, _) if count == 0 && !ty.is_nested() => {
                let value = scalar::decode(self.data(n)?, ty, nullable)?;
                let validity = if value.is_null() {
                    Validity::AllInvalid
                } else {
                    Validity::AllValid
                };
                return Vector::new_unbounded(ty.clone(), len, validity, Form::Constant(value));
            }
            (VARBIN, Type::Utf8 | Type::Binary) => 1,
            (LIST, Type::List(_)) => 2,
            (STRUCT, Type::Struct(fields)) => fields.len(),
            (BOOL, Type::Bool) | (PRIMITIVE | PACKED, _) => 0,
            _ => {
                return Err(BrewError::unsupported(format!(
                    "unsupported Vortex array {id} for {ty}"
                )));
            }
        };
        let valid = match count.checked_sub(required) {
            Some(0) => Validity::AllValid,
            Some(1) if nullable => {
                let column = self.column(
                    child(if id == STRUCT { 0 } else { required })?,
                    &Type::Bool,
                    false,
                    len,
                )?;
                match column.form() {
                    Form::Flat(Data::Bool(bitmap)) => Validity::from_bitmap(bitmap.clone()),
                    Form::Constant(ScalarValue::Bool(true)) => Validity::AllValid,
                    Form::Constant(ScalarValue::Bool(false)) => Validity::AllInvalid,
                    _ => return Err(bad()),
                }
            }
            _ => return Err(bad()),
        };
        let form = match (id, ty) {
            (BOOL, _) => {
                let off = proto::<BoolMetadata>(meta)?.offset as usize;
                let data = self.data(n)?;
                if off >= 8 || data.len() != len.checked_add(off).ok_or_else(bad)?.div_ceil(8) {
                    return Err(bad());
                }
                let words = data
                    .chunks(8)
                    .map(|c| {
                        let mut w = [0; 8];
                        w[..c.len()].copy_from_slice(c);
                        u64::from_le_bytes(w)
                    })
                    .collect();
                Form::Flat(Data::Bool(
                    Bitmap::from_words(words, len + off)?.slice(off, len)?,
                ))
            }
            (PRIMITIVE | PACKED, _) => Form::Flat(integer::decode(
                self.data(n)?,
                (id == PACKED).then_some(meta),
                ty,
                len,
            )?),
            (VARBIN, _) => {
                let data = self.data(n)?;
                let ptype = proto::<VarBinMetadata>(meta)?.offsets_ptype;
                let offsets = self.offsets(child(0)?, ptype, len, data.len())?;
                let mut arena = vec![];
                let mut views = Vec::with_capacity(len);
                for pair in offsets.windows(2) {
                    let value = &data[pair[0] as usize..pair[1] as usize];
                    if ty == &Type::Utf8 {
                        std::str::from_utf8(value).map_err(|_| bad())?;
                    }
                    views.push(StringView::from_bytes_with_arena(value, &mut arena)?);
                }
                Form::StringView {
                    views: Buffer::from_vec(views),
                    arena: Buffer::from_vec(arena),
                }
            }
            (LIST, Type::List(element)) => {
                let md = proto::<ListMetadata>(meta)?;
                let n = usize::try_from(md.elements_len).map_err(|_| bad())?;
                check_elements(n)?;
                let offsets = self.offsets(child(1)?, md.offset_ptype, len, n)?;
                let values = self.column(child(0)?, element, true, n)?;
                Form::List {
                    offsets: Some(ListOffsets::UInt32(Buffer::from_vec(offsets))),
                    child: Box::new(values),
                    fixed_size: None,
                }
            }
            (STRUCT, Type::Struct(types)) => {
                let fields = types
                    .iter()
                    .enumerate()
                    .map(|(i, t)| {
                        self.column(child(i + count - required)?, &t.data_type, t.nullable, len)
                    })
                    .collect::<BrewResult<_>>()?;
                Form::Struct { fields }
            }
            _ => return Err(bad()),
        };
        Vector::new_unbounded(ty.clone(), len, valid, form)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bad_footer_ids_and_lengths_are_rejected() -> BrewResult<()> {
        let mut ids = vec![];
        let ty = Type::Int64;
        let v = Vector::from_flat(
            ty.clone(),
            Validity::AllValid,
            Data::Int64(Buffer::from_vec(vec![1, -1, 3])),
        )?;
        let mut bytes = encode(&v, false, &mut ids)?;
        assert!(decode(&bytes, &ty, false, 4, &ids).is_err());
        assert!(decode(&bytes, &ty, false, 3, &[]).is_err());
        assert!(decode(&bytes, &ty, false, 3, &["foreign.codec".into()]).is_err());
        let end = bytes.len();
        bytes[end - 4..].fill(255);
        assert!(decode(&bytes, &ty, false, 3, &ids).is_err());
        Ok(())
    }
    #[test]
    fn list_slice_excludes_other_rows() -> BrewResult<()> {
        let ty = Type::List(Box::new(Type::UInt32));
        let child = Vector::from_flat(
            Type::UInt32,
            Validity::AllValid,
            Data::UInt32(Buffer::from_vec(vec![42, 7, 77])),
        )?;
        let v = Vector::new(
            ty.clone(),
            3,
            Validity::AllValid,
            Form::List {
                offsets: Some(ListOffsets::UInt32(Buffer::from_vec(vec![0, 1, 2, 3]))),
                child: Box::new(child),
                fixed_size: None,
            },
        )?;
        let mut ids = vec![];
        let bytes = encode(&v.slice(1, 1)?, false, &mut ids)?;
        let out = decode(&bytes, &ty, false, 1, &ids)?;
        let Form::List {
            offsets: Some(offsets),
            child,
            ..
        } = out.form()
        else {
            panic!("expected list")
        };
        assert_eq!(offsets.get(0), Some(0));
        assert_eq!(offsets.get(1), Some(1));
        let Form::Flat(Data::UInt32(values)) = child.form() else {
            panic!("expected values")
        };
        assert_eq!(values.as_slice(), &[7]);
        Ok(())
    }
}
