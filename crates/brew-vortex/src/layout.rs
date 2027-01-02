//! Column-major Vortex layouts. Keep absolute physical row ranges even
//! when individual columns have different chunk boundaries.
use crate::{
    corrupt,
    fb::layout::{Layout, LayoutArgs},
};
use brew_common::{BrewError, BrewResult};
use brew_vector::MAX_VECTOR_CHUNK_SIZE;
use flatbuffers::{FlatBufferBuilder, WIPOffset};
use std::ops::Range;

const STRUCT: u16 = 0;
const CHUNKED: u16 = 1;
const FLAT: u16 = 2;
pub(crate) const IDS: [&str; 3] = ["vortex.struct", "vortex.chunked", "vortex.flat"];

fn node<'a>(
    b: &mut FlatBufferBuilder<'a>,
    encoding: u16,
    row_count: u64,
    children: &[WIPOffset<Layout<'a>>],
    segments: &[u32],
) -> WIPOffset<Layout<'a>> {
    let args = LayoutArgs {
        encoding,
        row_count,
        metadata: Some(b.create_vector::<u8>(&[])),
        children: Some(b.create_vector(children)),
        segments: Some(b.create_vector(segments)),
    };
    Layout::create(b, &args)
}

pub(crate) fn encode(width: usize, rows: u64, batches: &[u64]) -> Vec<u8> {
    let mut b = FlatBufferBuilder::new();
    let mut fields = Vec::new();
    for c in 0..width {
        let parts = batches
            .iter()
            .enumerate()
            .map(|(i, n)| node(&mut b, FLAT, *n, &[], &[(i * width + c) as u32]))
            .collect::<Vec<_>>();
        fields.push(if parts.len() == 1 {
            parts[0]
        } else {
            node(&mut b, CHUNKED, rows, &parts, &[])
        });
    }
    let root = node(&mut b, STRUCT, rows, &fields, &[]);
    b.finish_minimal(root);
    b.finished_data().to_vec()
}

#[derive(Debug)]
pub(crate) struct Part {
    pub rows: Range<u64>,
    pub bytes: Range<usize>,
}

pub(crate) fn decode(
    data: &[u8],
    width: usize,
    names: &[&str],
    segments: &[Range<usize>],
) -> BrewResult<(u64, Vec<Vec<Part>>)> {
    let root = flatbuffers::root::<Layout>(data).map_err(corrupt)?;
    let mut columns = (0..width).map(|_| Vec::new()).collect::<Vec<_>>();
    let index = Index { names, segments };
    index.visit(root, 0, &mut columns, true)?;
    Ok((root.row_count(), columns))
}

struct Index<'a> {
    names: &'a [&'a str],
    segments: &'a [Range<usize>],
}

impl Index<'_> {
    fn visit(
        &self,
        node: Layout<'_>,
        start: u64,
        cols: &mut [Vec<Part>],
        root: bool,
    ) -> BrewResult<()> {
        let end = start
            .checked_add(node.row_count())
            .ok_or_else(|| corrupt("layout row overflow"))?;
        let id = *self
            .names
            .get(node.encoding() as usize)
            .ok_or_else(|| corrupt("unknown layout index"))?;
        let children = node.children().unwrap_or_default();
        let segments = node.segments().unwrap_or_default();
        if node.metadata().is_some_and(|m| !m.is_empty()) {
            return Err(BrewError::unsupported(
                "Vortex layout metadata, including inline array trees",
            ));
        }
        if id != "vortex.flat" && !segments.is_empty() {
            return Err(corrupt("unexpected layout payload"));
        }
        match id {
            "vortex.struct" if root => {
                if children.len() != cols.len() {
                    return Err(corrupt("layout schema mismatch"));
                }
                for (child, col) in children.iter().zip(cols) {
                    if child.row_count() != node.row_count() {
                        return Err(corrupt("column length mismatch"));
                    }
                    self.visit(child, start, std::slice::from_mut(col), false)?;
                }
            }
            "vortex.chunked" => {
                let mut at = start;
                for child in children {
                    self.visit(child, at, cols, root)?;
                    at += child.row_count();
                }
                if at != end {
                    return Err(corrupt("chunk lengths mismatch"));
                }
            }
            "vortex.flat" if !root => {
                if segments.len() != 1 || !children.is_empty() {
                    return Err(corrupt("invalid flat layout"));
                }
                if node.row_count() > MAX_VECTOR_CHUNK_SIZE as u64 {
                    return Err(BrewError::unsupported(
                        "flat segment exceeds vector row limit",
                    ));
                }
                let bytes = self
                    .segments
                    .get(segments.get(0) as usize)
                    .ok_or_else(|| corrupt("unknown segment"))?
                    .clone();
                cols[0].push(Part {
                    rows: start..end,
                    bytes,
                });
            }
            _ => {
                return Err(BrewError::unsupported(format!(
                    "unsupported Vortex layout {id} at this position"
                )));
            }
        }
        Ok(())
    }
}
