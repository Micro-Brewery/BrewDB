//! Join the decoded sections of a range spanning multiple flat layouts.
//! A range contained in one section keeps its original buffers and form.

use brew_common::{BrewError, BrewResult, LogicalType};
use brew_vector::{
    Bitmap, Buffer, Data, Form, ListOffsets, ScalarValue, StringView, Validity, Vector,
};

fn mismatch() -> BrewError {
    BrewError::invalid_input("inconsistent decoded Vortex column fragments")
}

pub(super) fn concat(ty: &LogicalType, mut pieces: Vec<Vector>) -> BrewResult<Vector> {
    if pieces.len() == 1 {
        return pieces.pop().ok_or_else(mismatch);
    }
    join(ty, &pieces.iter().collect::<Vec<_>>())
}

fn join(ty: &LogicalType, pieces: &[&Vector]) -> BrewResult<Vector> {
    let len = pieces
        .iter()
        .try_fold(0usize, |n, p| n.checked_add(p.len()).ok_or_else(mismatch))?;
    let validity = if pieces.iter().all(|p| p.validity().is_all_valid()) {
        Validity::all_valid()
    } else {
        let bits: Vec<_> = pieces
            .iter()
            .flat_map(|p| (0..p.len()).map(|i| p.is_valid(i) == Some(true)))
            .collect();
        Validity::from_bools(&bits)
    };
    macro_rules! numeric {
        ($kind:ident) => {{
            let mut out = Vec::with_capacity(len);
            for piece in pieces {
                match piece.form() {
                    Form::Flat(Data::$kind(values)) => out.extend_from_slice(values.as_slice()),
                    Form::Constant(ScalarValue::$kind(value)) => {
                        out.extend(std::iter::repeat_n(*value, piece.len()))
                    }
                    Form::Constant(ScalarValue::Null(_)) => out.resize(out.len() + piece.len(), 0),
                    _ => return Err(mismatch()),
                }
            }
            Form::Flat(Data::$kind(Buffer::from_vec(out)))
        }};
    }
    let form = match ty {
        LogicalType::Int32 => numeric!(Int32),
        LogicalType::Int64 => numeric!(Int64),
        LogicalType::UInt32 => numeric!(UInt32),
        LogicalType::UInt64 => numeric!(UInt64),
        LogicalType::Bool => {
            let mut values = Vec::with_capacity(len);
            for p in pieces {
                match p.form() {
                    Form::Flat(Data::Bool(b)) => {
                        values.extend((0..p.len()).map(|i| b.get(i) == Some(true)))
                    }
                    Form::Constant(ScalarValue::Bool(v)) => {
                        values.resize(values.len() + p.len(), *v)
                    }
                    Form::Constant(ScalarValue::Null(_)) => {
                        values.resize(values.len() + p.len(), false)
                    }
                    _ => return Err(mismatch()),
                }
            }
            Form::Flat(Data::Bool(Bitmap::from_bools(&values)))
        }
        LogicalType::Utf8 | LogicalType::Binary => {
            let mut views = Vec::with_capacity(len);
            let mut arena = Vec::new();
            for p in pieces {
                for i in 0..p.len() {
                    let bytes = match p.form() {
                        Form::StringView { views, arena } => {
                            views.as_slice()[i].as_bytes(arena.as_slice())?
                        }
                        Form::Constant(ScalarValue::Utf8(s)) => s.as_bytes(),
                        Form::Constant(ScalarValue::Binary(b)) => b.as_slice(),
                        Form::Constant(ScalarValue::Null(_)) => &[],
                        _ => return Err(mismatch()),
                    };
                    views.push(StringView::from_bytes_with_arena(bytes, &mut arena)?);
                }
            }
            Form::StringView {
                views: Buffer::from_vec(views),
                arena: Buffer::from_vec(arena),
            }
        }
        LogicalType::Struct(fields) => {
            let mut columns = Vec::with_capacity(fields.len());
            for (i, field) in fields.iter().enumerate() {
                let children = pieces
                    .iter()
                    .map(|p| match p.form() {
                        Form::Struct { fields } => fields.get(i).ok_or_else(mismatch),
                        _ => Err(mismatch()),
                    })
                    .collect::<BrewResult<Vec<_>>>()?;
                columns.push(join(&field.data_type, &children)?);
            }
            Form::Struct { fields: columns }
        }
        LogicalType::List(elem) => {
            // A sliced list can still point into its original child. Only copy
            // the referenced interval, rebasing each prefix onto the new child.
            let mut offsets = vec![0u32];
            let mut children = Vec::with_capacity(pieces.len());
            for p in pieces {
                let Form::List {
                    offsets: Some(src),
                    child,
                    ..
                } = p.form()
                else {
                    return Err(mismatch());
                };
                let start = src.get(0).ok_or_else(mismatch)?;
                let base = *offsets.last().ok_or_else(mismatch)?;
                for i in 1..=p.len() {
                    let delta = src
                        .get(i)
                        .ok_or_else(mismatch)?
                        .checked_sub(start)
                        .ok_or_else(mismatch)?;
                    offsets.push(
                        base.checked_add(u32::try_from(delta).map_err(|_| mismatch())?)
                            .ok_or_else(mismatch)?,
                    );
                }
                children.push(child.slice(start, src.get(p.len()).ok_or_else(mismatch)? - start)?);
            }
            Form::List {
                offsets: Some(ListOffsets::UInt32(Buffer::from_vec(offsets))),
                child: Box::new(concat(elem, children)?),
                fixed_size: None,
            }
        }
        _ => return Err(BrewError::unsupported("unsupported Vortex column type")),
    };
    Vector::new_unbounded(ty.clone(), len, validity, form)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sliced_lists_rebase_their_children_and_nulls() -> BrewResult<()> {
        let ty = LogicalType::List(Box::new(LogicalType::UInt64));
        let child = Vector::new_constant(ScalarValue::UInt64(9), 5)?;
        let list = Vector::new_list(
            ty.clone(),
            ListOffsets::UInt32(Buffer::from_vec(vec![0, 1, 3, 3, 5])),
            child,
            Validity::from_bools(&[true, true, false, true]),
        )?;
        let result = concat(&ty, vec![list.slice(1, 2)?, list.slice(0, 1)?])?;
        assert_eq!(result.is_valid(1), Some(false));
        assert_eq!(result.null_count(), 1);
        let Form::List {
            offsets: Some(ListOffsets::UInt32(offsets)),
            child,
            ..
        } = result.form()
        else {
            panic!("expected list")
        };
        assert_eq!(offsets.as_slice(), &[0, 2, 2, 3]);
        assert_eq!(child.len(), 3);
        Ok(())
    }

    #[test]
    fn empty_nested_range_keeps_its_column_types() -> BrewResult<()> {
        let ty = LogicalType::List(Box::new(LogicalType::Binary));
        let result = concat(&ty, vec![])?;
        assert!(result.is_empty());
        assert_eq!(result.logical_type(), &ty);
        Ok(())
    }
}
