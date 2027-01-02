//! Mapping between the file's root struct and BrewDB's logical schema.
//! List element nullability is absent from LogicalType, so writers always
//! declare nullable elements, even for a batch with no null elements.
use crate::{corrupt, fb::dtype as fb};
use brew_common::{BrewError, BrewResult, Field, LogicalType as Ty, Schema, StructField};
use flatbuffers::{FlatBufferBuilder, WIPOffset};

const MAX_DEPTH: usize = 16;

pub(crate) fn encode(schema: &Schema) -> BrewResult<Vec<u8>> {
    let mut b = FlatBufferBuilder::new();
    let root = Ty::Struct(
        schema
            .iter()
            .map(|f| StructField::new(f.name.clone(), f.logical_type.clone(), f.nullable))
            .collect(),
    );
    let offset = write_type(&mut b, &root, false, 0)?;
    b.finish_minimal(offset);
    Ok(b.finished_data().to_vec())
}

fn write_type<'a>(
    b: &mut FlatBufferBuilder<'a>,
    ty: &Ty,
    nullable: bool,
    depth: usize,
) -> BrewResult<WIPOffset<fb::DType<'a>>> {
    use fb::{PType, Type};
    if depth > MAX_DEPTH {
        return Err(BrewError::unsupported("Vortex type nesting too deep"));
    }
    let (type_type, value) = match ty {
        Ty::Bool => (
            Type::Bool,
            fb::Bool::create(b, &fb::BoolArgs { nullable }).as_union_value(),
        ),
        Ty::Binary => (
            Type::Binary,
            fb::Binary::create(b, &fb::BinaryArgs { nullable }).as_union_value(),
        ),
        Ty::Utf8 => (
            Type::Utf8,
            fb::Utf8::create(b, &fb::Utf8Args { nullable }).as_union_value(),
        ),
        Ty::List(child) => {
            let element_type = Some(write_type(b, child, true, depth + 1)?);
            (
                Type::List,
                fb::List::create(
                    b,
                    &fb::ListArgs {
                        element_type,
                        nullable,
                    },
                )
                .as_union_value(),
            )
        }
        Ty::Struct(fields) => {
            let mut names = Vec::new();
            let mut types = Vec::new();
            for field in fields {
                names.push(b.create_string(&field.name));
                types.push(write_type(b, &field.data_type, field.nullable, depth + 1)?);
            }
            let names = Some(b.create_vector(&names));
            let dtypes = Some(b.create_vector(&types));
            (
                Type::Struct_,
                fb::Struct_::create(
                    b,
                    &fb::Struct_Args {
                        names,
                        dtypes,
                        nullable,
                    },
                )
                .as_union_value(),
            )
        }
        _ => {
            let ptype = match ty {
                Ty::Int32 => PType::I32,
                Ty::Int64 => PType::I64,
                Ty::UInt32 => PType::U32,
                Ty::UInt64 => PType::U64,
                _ => {
                    return Err(BrewError::unsupported(format!(
                        "unsupported Vortex type {ty}"
                    )));
                }
            };
            (
                Type::Primitive,
                fb::Primitive::create(b, &fb::PrimitiveArgs { ptype, nullable }).as_union_value(),
            )
        }
    };
    Ok(fb::DType::create(
        b,
        &fb::DTypeArgs {
            type_type,
            type_: Some(value),
        },
    ))
}

pub(crate) fn decode(bytes: &[u8]) -> BrewResult<Schema> {
    let dtype = fb::root_as_dtype(bytes).map_err(corrupt)?;
    let (Ty::Struct(fields), false) = read_type(dtype, 0)? else {
        return Err(BrewError::unsupported(
            "expected non-nullable Vortex root struct",
        ));
    };
    let schema = Schema::new(
        fields
            .into_iter()
            .map(|f| Field::new(f.name, f.data_type, f.nullable))
            .collect(),
    );
    schema.validate()?;
    Ok(schema)
}

fn read_type(dtype: fb::DType<'_>, depth: usize) -> BrewResult<(Ty, bool)> {
    use fb::PType;
    if depth > MAX_DEPTH {
        return Err(corrupt("type nesting too deep"));
    }
    if let Some(t) = dtype.type__as_primitive() {
        let ty = match t.ptype() {
            PType::I32 => Ty::Int32,
            PType::I64 => Ty::Int64,
            PType::U32 => Ty::UInt32,
            PType::U64 => Ty::UInt64,
            _ => return Err(BrewError::unsupported("unsupported Vortex primitive type")),
        };
        Ok((ty, t.nullable()))
    } else if let Some(t) = dtype.type__as_bool() {
        Ok((Ty::Bool, t.nullable()))
    } else if let Some(t) = dtype.type__as_utf_8() {
        Ok((Ty::Utf8, t.nullable()))
    } else if let Some(t) = dtype.type__as_binary() {
        Ok((Ty::Binary, t.nullable()))
    } else if let Some(t) = dtype.type__as_list() {
        let (child, nullable) = read_type(
            t.element_type()
                .ok_or_else(|| corrupt("missing list type"))?,
            depth + 1,
        )?;
        if !nullable {
            return Err(BrewError::unsupported(
                "Vortex lists require nullable elements",
            ));
        }
        Ok((Ty::List(Box::new(child)), t.nullable()))
    } else if let Some(t) = dtype.type__as_struct_() {
        let names = t.names().ok_or_else(|| corrupt("missing struct names"))?;
        let types = t.dtypes().ok_or_else(|| corrupt("missing struct fields"))?;
        if names.len() != types.len() {
            return Err(corrupt("struct field count mismatch"));
        }
        let mut fields = Vec::new();
        for (name, ty) in names.iter().zip(types.iter()) {
            let (data_type, nullable) = read_type(ty, depth + 1)?;
            fields.push(StructField::new(name, data_type, nullable));
        }
        Ok((Ty::Struct(fields), t.nullable()))
    } else {
        Err(BrewError::unsupported("unsupported Vortex DType"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn non_nullable_list_items_cannot_silently_change_schema() -> BrewResult<()> {
        let mut b = FlatBufferBuilder::new();
        let child = write_type(&mut b, &Ty::Binary, false, 1)?;
        let list = fb::List::create(
            &mut b,
            &fb::ListArgs {
                element_type: Some(child),
                nullable: false,
            },
        );
        let ty = fb::DType::create(
            &mut b,
            &fb::DTypeArgs {
                type_type: fb::Type::List,
                type_: Some(list.as_union_value()),
            },
        );
        b.finish_minimal(ty);
        let root = fb::root_as_dtype(b.finished_data()).map_err(corrupt)?;
        assert!(read_type(root, 0).is_err());
        Ok(())
    }
}
