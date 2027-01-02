//! Vortex v1 uses an eight-byte trailer after a variable-length postscript.
use crate::{corrupt, dtype, fb::footer::*, layout};
use brew_common::{BrewError, BrewResult, Schema};
use flatbuffers::{FlatBufferBuilder, WIPOffset};
use std::ops::Range;

pub(crate) const MAGIC: &[u8; 4] = b"VTXF";
const VERSION: u16 = 1;
const TRAILER: usize = 8;

pub(crate) fn append(out: &mut Vec<u8>, bytes: &[u8]) -> BrewResult<SegmentSpec> {
    let len = u32::try_from(bytes.len())
        .map_err(|_| BrewError::invalid_input("Vortex segment too large"))?;
    out.resize(out.len().next_multiple_of(8), 0);
    let spec = SegmentSpec::new(out.len() as u64, len, 3, 0, 0);
    out.extend_from_slice(bytes);
    Ok(spec)
}

fn location<'a>(
    b: &mut FlatBufferBuilder<'a>,
    spec: SegmentSpec,
) -> WIPOffset<PostscriptSegment<'a>> {
    PostscriptSegment::create(
        b,
        &PostscriptSegmentArgs {
            offset: spec.offset(),
            length: spec.length(),
            alignment_exponent: spec.alignment_exponent(),
            ..Default::default()
        },
    )
}

pub(crate) fn finish(
    out: &mut Vec<u8>,
    dtype: &[u8],
    layout: &[u8],
    ids: &[String],
    segments: &[SegmentSpec],
) -> BrewResult<()> {
    let mut b = FlatBufferBuilder::new();
    let arrays = ids
        .iter()
        .map(|s| {
            let id = Some(b.create_string(s));
            ArraySpec::create(&mut b, &ArraySpecArgs { id })
        })
        .collect::<Vec<_>>();
    let layouts = layout::IDS.map(|s| {
        let id = Some(b.create_string(s));
        LayoutSpec::create(&mut b, &LayoutSpecArgs { id })
    });
    let footer = FooterArgs {
        array_specs: Some(b.create_vector(&arrays)),
        layout_specs: Some(b.create_vector(&layouts)),
        segment_specs: Some(b.create_vector(segments)),
        ..Default::default()
    };
    let root = Footer::create(&mut b, &footer);
    b.finish_minimal(root);
    let mut ps = FlatBufferBuilder::new();
    let args = PostscriptArgs {
        dtype: Some(location(&mut ps, append(out, dtype)?)),
        layout: Some(location(&mut ps, append(out, layout)?)),
        footer: Some(location(&mut ps, append(out, b.finished_data())?)),
        ..Default::default()
    };
    let postscript = Postscript::create(&mut ps, &args);
    ps.finish_minimal(postscript);
    let bytes = ps.finished_data();
    let len =
        u16::try_from(bytes.len()).map_err(|_| BrewError::invalid_input("postscript too large"))?;
    out.extend_from_slice(bytes);
    out.extend_from_slice(&VERSION.to_le_bytes());
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(MAGIC);
    Ok(())
}

fn bounds(offset: u64, len: u32, exp: u8, end: usize) -> BrewResult<Range<usize>> {
    let start = usize::try_from(offset).map_err(corrupt)?;
    let stop = start
        .checked_add(len as usize)
        .ok_or_else(|| corrupt("segment overflow"))?;
    if exp > 16 || start < MAGIC.len() || stop > end {
        return Err(corrupt("invalid segment bounds or alignment"));
    }
    Ok(start..stop)
}

#[derive(Debug)]
pub(crate) struct Directory {
    pub schema: Schema,
    pub arrays: Vec<String>,
    pub columns: Vec<Vec<layout::Part>>,
    pub rows: u64,
}

pub(crate) fn parse(file: &[u8]) -> BrewResult<Directory> {
    if file.len() < MAGIC.len() + TRAILER || !file.starts_with(MAGIC) || !file.ends_with(MAGIC) {
        return Err(corrupt("bad magic or missing trailer"));
    }
    let (payload, eof) = file.split_at(file.len() - TRAILER);
    if u16::from_le_bytes([eof[0], eof[1]]) != VERSION {
        return Err(BrewError::unsupported("unsupported Vortex file version"));
    }
    let len = u16::from_le_bytes([eof[2], eof[3]]) as usize;
    let end = payload
        .len()
        .checked_sub(len)
        .filter(|n| *n >= 4 && len <= u16::MAX as usize - TRAILER)
        .ok_or_else(|| corrupt("bad postscript length"))?;
    let ps = flatbuffers::root::<Postscript>(&payload[end..]).map_err(corrupt)?;
    let mut sections = Vec::new();
    let mut section = |segment: Option<PostscriptSegment<'_>>| -> BrewResult<&[u8]> {
        let s = segment.ok_or_else(|| corrupt("missing metadata section"))?;
        if s._compression().is_some() || s._encryption().is_some() {
            return Err(BrewError::unsupported(
                "compressed or encrypted Vortex metadata",
            ));
        }
        let range = bounds(s.offset(), s.length(), s.alignment_exponent(), end)?;
        sections.push(range.clone());
        Ok(&file[range])
    };
    let schema = dtype::decode(section(ps.dtype())?)?;
    let layout = section(ps.layout())?;
    let footer = flatbuffers::root::<Footer>(section(ps.footer())?).map_err(corrupt)?;
    if ps.statistics().is_some() {
        section(ps.statistics())?;
    }
    for item in ps.metadata().into_iter().flatten() {
        section(Some(item.segment()))?;
    }
    sections.sort_unstable_by_key(|range| range.start);
    if sections.windows(2).any(|pair| pair[0].end > pair[1].start) {
        return Err(corrupt("overlapping metadata sections"));
    }
    // The three required sections above have already been verified.
    let data_end = sections[0].start;
    let arrays = footer
        .array_specs()
        .into_iter()
        .flatten()
        .map(|s| s.id().to_owned())
        .collect();
    let names = footer
        .layout_specs()
        .into_iter()
        .flatten()
        .map(|s| s.id())
        .collect::<Vec<_>>();
    let mut segments = vec![];
    let mut last = 0;
    for s in footer
        .segment_specs()
        .ok_or_else(|| corrupt("no segment map"))?
    {
        if s._compression() != 0 || s._encryption() != 0 {
            return Err(BrewError::unsupported("compressed or encrypted segment"));
        }
        let range = bounds(s.offset(), s.length(), s.alignment_exponent(), data_end)?;
        if range.start < last {
            return Err(corrupt("unordered or overlapping segments"));
        }
        last = range.end;
        segments.push(range);
    }
    let (rows, columns) = layout::decode(layout, schema.len(), &names, &segments)?;
    Ok(Directory {
        schema,
        arrays,
        columns,
        rows,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn segment_bounds_reject_overflow_and_header_overlap() {
        assert!(bounds(u64::MAX, 2, 0, 256).is_err());
        assert!(bounds(0, 12, 0, 256).is_err());
        assert!(bounds(255, 2, 0, 256).is_err());
        assert!(bounds(8, 8, 255, 256).is_err());
        assert_eq!(bounds(8, 248, 3, 256).unwrap(), 8..256);
    }
}
