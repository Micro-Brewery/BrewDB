//! Inspect trusted fixtures through generated Vortex bindings, independently
//! of BrewDB's reader. Encoding names in the registry alone do not prove use.
use crate::fb::{
    array::{Array, ArrayNode},
    footer::{Footer, Postscript, PostscriptSegment},
    layout::Layout,
};

#[derive(Debug)]
struct Node<'a> {
    id: &'a str,
    metadata: &'a [u8],
    buffers: Vec<&'a [u8]>,
    children: Vec<Node<'a>>,
}

fn describe<'a>(footer: Footer<'a>, node: ArrayNode<'a>, buffers: &[&'a [u8]]) -> Node<'a> {
    let id = footer
        .array_specs()
        .unwrap()
        .get(node.encoding() as usize)
        .id();
    Node {
        id,
        metadata: node.metadata().map_or(&[], |v| v.bytes()),
        buffers: node
            .buffers()
            .into_iter()
            .flatten()
            .map(|i| buffers[i as usize])
            .collect(),
        children: node
            .children()
            .into_iter()
            .flatten()
            .map(|n| describe(footer, n, buffers))
            .collect(),
    }
}

fn column(data: &[u8], col: usize) -> Vec<Node<'_>> {
    let (body, end) = data.split_at(data.len() - 8);
    let len = u16::from_le_bytes([end[2], end[3]]) as usize;
    let ps = flatbuffers::root::<Postscript>(&body[body.len() - len..]).unwrap();
    let section = |s: PostscriptSegment<'_>| &data[s.offset() as usize..][..s.length() as usize];
    let footer = flatbuffers::root::<Footer>(section(ps.footer().unwrap())).unwrap();
    let root = flatbuffers::root::<Layout>(section(ps.layout().unwrap())).unwrap();
    let id = |layout: Layout<'_>| {
        footer
            .layout_specs()
            .unwrap()
            .get(layout.encoding() as usize)
            .id()
    };
    assert_eq!(id(root), "vortex.struct");
    let field = root.children().unwrap().get(col);
    let parts = match id(field) {
        "vortex.chunked" => field.children().unwrap().iter().collect(),
        "vortex.flat" => vec![field],
        other => panic!("unexpected layout: {other}"),
    };
    parts
        .into_iter()
        .map(|part| {
            assert_eq!(id(part), "vortex.flat");
            let indices = part.segments().unwrap();
            assert_eq!(indices.len(), 1);
            let spec = footer.segment_specs().unwrap().get(indices.get(0) as usize);
            let segment = &data[spec.offset() as usize..][..spec.length() as usize];
            let (bytes, tail) = segment.split_at(segment.len() - 4);
            let len = u32::from_le_bytes(tail.try_into().unwrap()) as usize;
            let array = flatbuffers::root::<Array>(&bytes[bytes.len() - len..]).unwrap();
            let mut pos = 0;
            let buffers = array
                .buffers()
                .into_iter()
                .flatten()
                .map(|s| {
                    pos += s.padding() as usize;
                    let start = pos;
                    pos += s.length() as usize;
                    &bytes[start..pos]
                })
                .collect::<Vec<_>>();
            describe(footer, array.root().unwrap(), &buffers)
        })
        .collect()
}

fn leaf(node: &Node<'_>, id: &str, metadata: &[u8]) {
    assert_eq!(node.id, id);
    assert_eq!(node.metadata, metadata);
    assert!(node.children.is_empty());
    assert_eq!(node.buffers.len(), 1);
}

fn varbin(node: &Node<'_>, validity: bool) {
    assert_eq!(node.id, "vortex.varbin");
    assert_eq!(node.metadata, [8, 2]); // u32 offsets
    assert_eq!(node.children.len(), 1 + usize::from(validity));
    leaf(&node.children[0], "vortex.primitive", &[]);
    if validity {
        leaf(&node.children[1], "vortex.bool", &[]);
    }
}

// The official fixture is one batch. Brew rewrites it in two batches,
// materializing the tiny compressed columns into plain primitives.
pub(super) fn assert_mixed(data: &[u8], official: bool) {
    for col in 0..9 {
        let parts = column(data, col);
        assert_eq!(parts.len(), if official { 1 } else { 2 });
        for (i, n) in parts.iter().enumerate() {
            match col {
                1 => {
                    assert_eq!(n.id, "vortex.list");
                    let count = if official { 3 } else { 2 - i as u8 };
                    assert_eq!(n.metadata, [8, count, 16, 2]);
                    assert_eq!(n.children.len(), 2);
                    varbin(&n.children[0], i == 0);
                    leaf(&n.children[1], "vortex.primitive", &[]);
                }
                2 if official => leaf(n, "fastlanes.bitpacked", &[8, 2]),
                3 if official => {
                    assert_eq!(n.id, "fastlanes.for");
                    assert_eq!(n.metadata, [32, 244, 3]); // unsigned base 500
                    assert_eq!(n.children.len(), 1);
                    leaf(&n.children[0], "vortex.primitive", &[]);
                }
                4 => {
                    leaf(n, "vortex.constant", &[]);
                    assert_eq!(n.buffers[0], [32, 7]);
                }
                7 => leaf(n, "vortex.bool", &[]),
                8 => varbin(n, official || i == 1),
                _ => leaf(n, "vortex.primitive", &[]),
            }
        }
    }
}

fn single(data: &[u8], col: usize) -> Node<'_> {
    let mut nodes = column(data, col);
    assert_eq!(nodes.len(), 1);
    nodes.pop().unwrap()
}

pub(super) fn assert_for(data: &[u8]) {
    for (col, base) in [(0, &[32, 100][..]), (1, &[32, 244, 3][..])] {
        let n = single(data, col);
        assert_eq!(n.id, "fastlanes.for");
        assert_eq!(n.metadata, base);
        assert_eq!(n.children.len(), 1);
        leaf(&n.children[0], "fastlanes.bitpacked", &[8, 5]);
    }
}

pub(super) fn assert_packed(data: &[u8], col: usize, width: u32) {
    leaf(
        &single(data, col),
        "fastlanes.bitpacked",
        &[8, u8::try_from(width).unwrap()],
    );
}

pub(super) fn assert_primitive(data: &[u8], col: usize) {
    leaf(&single(data, col), "vortex.primitive", &[]);
}

// Compare the two 7-bit FastLanes payloads including their padded tail.
// The checked-in official fixture doubles as the golden byte source.
pub(super) fn assert_golden(data: &[u8]) {
    let golden = include_bytes!("../fixtures/core2026.08.3/packed.vortex");
    for col in 0..2 {
        let expected = single(golden, col);
        let got = single(data, col);
        for n in [&expected, &got] {
            leaf(n, "fastlanes.bitpacked", &[8, 7]);
            assert_eq!(n.buffers[0].len(), 2 * 128 * 7);
        }
        assert_eq!(
            got.buffers, expected.buffers,
            "packed payload for column {col}"
        );
    }
}

/// Locate the actual offset buffer in a trusted file before corrupting it.
pub(super) fn corrupt_list_offset(data: &[u8]) -> Vec<u8> {
    let list = single(data, 1);
    assert_eq!(list.id, "vortex.list");
    let offsets = list.children[1].buffers[0];
    let start = offsets.as_ptr() as usize - data.as_ptr() as usize;
    let mut bad = data.to_vec();
    bad[start + 4..start + 8].copy_from_slice(&u32::MAX.to_le_bytes());
    bad
}

pub(super) fn assert_edge(data: &[u8]) {
    let flag = single(data, 0);
    assert_eq!(flag.id, "vortex.bool");
    assert_eq!(flag.children.len(), 1);
    leaf(&flag.children[0], "vortex.bool", &[]);
    varbin(&single(data, 1), true);
    let list = single(data, 2);
    assert_eq!(list.id, "vortex.list");
    assert_eq!(list.children.len(), 3);
    varbin(&list.children[0], true);
    leaf(&list.children[1], "vortex.primitive", &[]);
    leaf(&list.children[2], "vortex.bool", &[]);
    leaf(&single(data, 3), "vortex.constant", &[]);
}
