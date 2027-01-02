//! Physical file rows borrow either the small inline tail or a sealed column batch.
use crate::manifest::{LeafId, Partition, partition};
use crate::{DataFile, FileSeq, GenerationId, SequenceNumber};
use brew_vector::{Chunk, Data, Form, ScalarValue};
use std::{
    cmp::Ordering,
    num::NonZeroU64,
    sync::{Arc, OnceLock},
};

#[derive(Debug)]
pub(crate) struct EncodedLeaf {
    pub(crate) bytes: Arc<[u8]>,
    pub(crate) checksum: u32,
}

/// Only immutable data is shared. Visibility belongs to the referencing root.
#[derive(Debug)]
pub(crate) struct ManifestLeaf {
    pub(crate) chunks: Vec<Chunk>,
    // Shared by every root referencing this leaf, including masked variants.
    pub(crate) id: OnceLock<LeafId>,
    pub(crate) encoded: OnceLock<EncodedLeaf>,
    pub(crate) min: FileSeq,
    pub(crate) max: FileSeq,
}

impl ManifestLeaf {
    pub(crate) fn rows(&self) -> impl Iterator<Item = DataFileRef<'_>> {
        self.chunks
            .iter()
            .flat_map(|c| (0..c.row_count()).map(move |i| DataFileRef::row(c, i)))
    }
    pub(crate) fn first(&self) -> DataFileRef<'_> {
        DataFileRef::row(&self.chunks[0], 0)
    }
    pub(crate) fn last(&self) -> DataFileRef<'_> {
        let c = self.chunks.last().expect("full leaf");
        DataFileRef::row(c, c.row_count() - 1)
    }
    pub(crate) fn matching(
        &self,
        key: Option<Partition<'_>>,
    ) -> impl Iterator<Item = (usize, DataFileRef<'_>)> {
        // Segment cuts may fall inside a partition. Keep the physical ordinal
        // even for skipped chunks and for a match starting partway through one.
        let mut start = 0;
        self.chunks.iter().flat_map(move |c| {
            let base = start;
            start += c.row_count();
            let boundary = |key, upper| {
                let (mut l, mut h) = (0, c.row_count());
                while l < h {
                    let mid = l + (h - l) / 2;
                    let cmp = DataFileRef::row(c, mid).compare(key);
                    if cmp.is_lt() || (upper && cmp.is_eq()) {
                        l = mid + 1
                    } else {
                        h = mid
                    }
                }
                l
            };
            let range = match key {
                None => 0..c.row_count(),
                Some(k) => boundary(k, false)..boundary(k, true),
            };
            range.map(move |i| (base + i, DataFileRef::row(c, i)))
        })
    }
}

#[derive(Clone, Copy)]
enum Source<'a> {
    Inline(&'a DataFile),
    Row(&'a Chunk, usize),
}

/// Borrowed metadata for one live file. Accessing a field does not copy
/// partition bytes. Use [Self::to_owned] to retain a file beyond this snapshot.
#[derive(Clone, Copy)]
pub struct DataFileRef<'a>(Source<'a>);

impl std::fmt::Debug for DataFileRef<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DataFileRef")
            .field("file_seq", &self.file_seq())
            .field("byte_size", &self.byte_size())
            .finish_non_exhaustive()
    }
}

macro_rules! field {
    ($name:ident,$ty:ty,$column:literal,$kind:ident,$convert:expr) => {
        #[inline]
        pub fn $name(&self) -> $ty {
            match self.0 {
                Source::Inline(f) => f.$name,
                Source::Row(c, i) => {
                    let value = match c.columns()[$column].form() {
                        Form::Flat(Data::$kind(buf)) => buf.as_slice()[i],
                        Form::Constant(ScalarValue::$kind(v)) => *v,
                        _ => unreachable!("checked manifest column"),
                    };
                    ($convert)(value)
                }
            }
        }
    };
}

impl<'a> DataFileRef<'a> {
    pub(crate) fn inline(file: &'a DataFile) -> Self {
        Self(Source::Inline(file))
    }
    // Called only on typed batches constructed from validated files or checked by the decoder.
    pub(crate) fn row(c: &'a Chunk, i: usize) -> Self {
        Self(Source::Row(c, i))
    }
    field!(file_seq, FileSeq, 0, UInt64, |v| FileSeq(
        NonZeroU64::new(v).expect("checked file number")
    ));
    field!(generation_id, GenerationId, 1, UInt64, |v| GenerationId(
        NonZeroU64::new(v).expect("checked generation")
    ));
    field!(row_count, u64, 2, UInt64, std::convert::identity);
    field!(byte_size, u64, 3, UInt64, std::convert::identity);
    field!(min_seq, SequenceNumber, 4, Int64, SequenceNumber::new);
    field!(max_seq, SequenceNumber, 5, Int64, SequenceNumber::new);
    field!(schema_id, u32, 6, UInt32, std::convert::identity);
    field!(partition_spec_id, u32, 7, UInt32, std::convert::identity);
    field!(sort_order_id, u32, 8, UInt32, std::convert::identity);

    /// Partition components in spec order. None and empty bytes remain distinct.
    #[inline]
    pub fn partition(&self) -> impl ExactSizeIterator<Item = Option<&'a [u8]>> + use<'a> {
        let (range, child) = match self.0 {
            Source::Inline(f) => (0..f.partition.len(), None),
            Source::Row(c, i) => {
                let Form::List {
                    offsets: Some(o),
                    child,
                    ..
                } = c.columns()[9].form()
                else {
                    unreachable!("checked partition list")
                };
                (o.get(i).unwrap()..o.get(i + 1).unwrap(), Some(child))
            }
        };
        let source = self.0;
        range.map(move |i| {
            if let Source::Inline(f) = source {
                return f.partition[i].as_deref();
            }
            let child = child.unwrap();
            if !child.is_valid(i).unwrap() {
                return None;
            }
            Some(match child.form() {
                Form::StringView { views, arena } => {
                    views.as_slice()[i].as_bytes(arena.as_slice()).unwrap()
                }
                Form::Constant(ScalarValue::Binary(v)) => v.as_slice(),
                _ => unreachable!("checked partition tag"),
            })
        })
    }
    pub(crate) fn compare(&self, key: Partition<'_>) -> Ordering {
        self.partition_spec_id()
            .cmp(&key.0)
            .then_with(|| self.partition().cmp(key.1.iter().map(Option::as_deref)))
    }
    pub(crate) fn cmp_file(&self, other: &Self) -> Ordering {
        if let (Source::Inline(a), Source::Inline(b)) = (self.0, other.0) {
            return partition(a)
                .cmp(&partition(b))
                .then_with(|| a.file_seq.cmp(&b.file_seq));
        }
        self.partition_spec_id()
            .cmp(&other.partition_spec_id())
            .then_with(|| self.partition().cmp(other.partition()))
            .then_with(|| self.file_seq().cmp(&other.file_seq()))
    }
    #[inline]
    pub fn to_owned(&self) -> DataFile {
        DataFile {
            file_seq: self.file_seq(),
            generation_id: self.generation_id(),
            row_count: self.row_count(),
            byte_size: self.byte_size(),
            min_seq: self.min_seq(),
            max_seq: self.max_seq(),
            schema_id: self.schema_id(),
            partition_spec_id: self.partition_spec_id(),
            sort_order_id: self.sort_order_id(),
            partition: self.partition().map(|v| v.map(<[u8]>::to_vec)).collect(),
        }
    }
}
