//! Immutable file lists. Manifest positions are local to a single leaf and
//! never appear in row locators. Masking a file here hides the entire file,
//! independent of deletion vectors for rows inside a live file.
use crate::{DataFile, FileSeq, TableId, TableMetadata};
use crate::{DataFileRef, manifest_leaf::ManifestLeaf};
use brew_common::{BrewError, BrewResult};
use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::Arc;

brew_common::define_uuid_v7_id!(
    /// Stable identity of one immutable Vortex manifest leaf, independent
    /// of its position and visibility in any particular checkpoint.
    LeafId,
    ordered = false
);

pub(crate) type Partition<'a> = (u32, &'a [Option<Vec<u8>>]);

pub(crate) fn partition(file: &DataFile) -> Partition<'_> {
    (file.partition_spec_id, &file.partition)
}

/// Root bytes plus the immutable Vortex files in directory order.
#[derive(Clone, Debug)]
pub struct EncodedManifest {
    pub root: Vec<u8>,
    pub leaves: Vec<Arc<[u8]>>,
}

/// A root entry shares its immutable leaf with earlier snapshots. Its mask
/// belongs to the root and is copied only when another position is removed.
#[derive(Clone, Debug)]
pub(crate) struct Leaf {
    pub(crate) data: Arc<ManifestLeaf>,
    pub(crate) removed: Arc<Vec<u64>>,
    pub(crate) live: usize,
}

impl Leaf {
    pub(crate) fn masked(&self, position: usize) -> bool {
        self.removed
            .get(position / 64)
            .is_some_and(|word| word & (1 << (position % 64)) != 0)
    }

    pub(crate) fn entries(
        &self,
        filter: Option<Partition<'_>>,
    ) -> impl Iterator<Item = DataFileRef<'_>> {
        self.data
            .matching(filter)
            .filter(|(i, _)| !self.masked(*i))
            .map(|(_, file)| file)
    }

    fn apply(
        &mut self,
        added: &BTreeSet<FileSeq>,
        removed: &mut BTreeSet<FileSeq>,
        on_remove: &mut impl FnMut(DataFileRef<'_>),
    ) -> BrewResult<()> {
        if added.range(self.data.min..=self.data.max).next().is_none()
            && removed
                .range(self.data.min..=self.data.max)
                .next()
                .is_none()
        {
            return Ok(());
        }
        for (i, file) in self.data.rows().enumerate() {
            if added.contains(&file.file_seq()) {
                return Err(BrewError::invalid_input("file number already in manifest"));
            }
            if removed.remove(&file.file_seq()) {
                if self.masked(i) {
                    return Err(BrewError::invalid_input("file already removed"));
                }
                on_remove(file);
                let words = Arc::make_mut(&mut self.removed);
                if words.is_empty() {
                    words.resize(self.live.div_ceil(64), 0);
                }
                words[i / 64] |= 1 << (i % 64);
                self.live -= 1;
            }
        }
        Ok(())
    }
}

/// In-memory root of one table's file list. Each full batch forms immutable
/// leaves. The smaller tail stays inline until another append fills it.
#[derive(Clone, Debug)]
pub struct ManifestRoot {
    pub(crate) table_id: TableId,
    pub(crate) leaf_capacity: NonZeroUsize,
    pub(crate) leaves: Vec<Leaf>,
    pub(crate) inline: Vec<Arc<DataFile>>,
}

impl ManifestRoot {
    /// Capacity counts file entries, independent of file numbering or row count.
    pub fn new(table_id: TableId, leaf_capacity: NonZeroUsize) -> Self {
        Self {
            table_id,
            leaf_capacity,
            leaves: Vec::new(),
            inline: Vec::new(),
        }
    }

    /// Count live files using only the root.
    pub fn len(&self) -> usize {
        self.inline.len() + self.leaves.iter().map(|leaf| leaf.live).sum::<usize>()
    }

    pub fn is_empty(&self) -> bool {
        self.inline.is_empty() && self.leaves.is_empty()
    }

    fn entries(&self, filter: Option<Partition<'_>>) -> impl Iterator<Item = DataFileRef<'_>> {
        self.leaves
            .iter()
            .flat_map(move |leaf| leaf.entries(filter))
            .chain(
                self.inline
                    .iter()
                    .filter(move |f| filter.is_none_or(|key| partition(f) == key))
                    .map(|f| DataFileRef::inline(f)),
            )
    }

    /// Enumerate live files in physical manifest order. This can change on reclustering.
    pub fn files(&self) -> impl Iterator<Item = DataFileRef<'_>> {
        self.entries(None)
    }

    /// Match one exact spec and tag tuple, distinguishing NULL from empty bytes.
    pub fn files_for_partition(
        &self,
        spec_id: u32,
        tags: &[Option<Vec<u8>>],
    ) -> impl Iterator<Item = DataFileRef<'_>> {
        self.entries(Some((spec_id, tags)))
    }

    /// Construct a new root atomically. Additions must use fresh catalog-issued
    /// numbers. Only numbers still represented by this root can be checked here:
    /// the catalog owns non-reuse across reclamation, rollback and other roots.
    pub fn with_changes(
        &self,
        metadata: &TableMetadata,
        added: Vec<DataFile>,
        removed: &[FileSeq],
    ) -> BrewResult<Self> {
        self.apply_changes(metadata, added, removed, |_| {})
    }

    /// Accumulate input statistics during the existing removal pass. The
    /// callback must only touch scratch state since validation can still fail.
    pub(crate) fn apply_changes(
        &self,
        metadata: &TableMetadata,
        added: Vec<DataFile>,
        removed: &[FileSeq],
        mut on_remove: impl FnMut(DataFileRef<'_>),
    ) -> BrewResult<Self> {
        if self.table_id != metadata.table_id() {
            return Err(BrewError::invalid_input(
                "manifest belongs to another table",
            ));
        }
        let mut pending = removed.iter().copied().collect::<BTreeSet<_>>();
        if pending.len() != removed.len() {
            return Err(BrewError::invalid_input("duplicate file removal"));
        }
        let mut ids = BTreeSet::new();
        for file in &added {
            file.validate(metadata)?;
            if pending.contains(&file.file_seq) || !ids.insert(file.file_seq) {
                return Err(BrewError::invalid_input("conflicting file changes"));
            }
        }
        let mut next = self.clone();
        if next.inline.iter().any(|file| ids.contains(&file.file_seq)) {
            return Err(BrewError::invalid_input("file number already in manifest"));
        }
        next.inline.retain(|file| {
            let remove = pending.remove(&file.file_seq);
            if remove {
                on_remove(DataFileRef::inline(file));
            }
            !remove
        });
        for leaf in &mut next.leaves {
            leaf.apply(&ids, &mut pending, &mut on_remove)?;
        }
        if !pending.is_empty() {
            return Err(BrewError::invalid_input("unknown file removal"));
        }
        next.leaves.retain(|leaf| leaf.live != 0);
        if next.inline.len() + added.len() < self.leaf_capacity.get() {
            next.inline.extend(added.into_iter().map(Arc::new));
        } else {
            let mut files = next
                .inline
                .iter()
                .map(|f| DataFileRef::inline(f))
                .chain(added.iter().map(DataFileRef::inline))
                .collect::<Vec<_>>();
            next.inline = Self::seal(&mut files, self.leaf_capacity, &mut next.leaves)?;
        }
        Ok(next)
    }

    /// Repack live rows only. A newly grouped leaf may exceed its partition budget.
    pub fn recluster(&self) -> BrewResult<Self> {
        let mut root = Self::new(self.table_id, self.leaf_capacity);
        let mut files = self.files().collect::<Vec<_>>();
        root.inline = Self::seal(&mut files, self.leaf_capacity, &mut root.leaves)?;
        Ok(root)
    }

    fn seal(
        files: &mut [DataFileRef<'_>],
        capacity: NonZeroUsize,
        leaves: &mut Vec<Leaf>,
    ) -> BrewResult<Vec<Arc<DataFile>>> {
        if files.len() >= capacity.get() {
            files.sort_unstable_by(DataFileRef::cmp_file);
        }
        let mut groups = files.chunks_exact(capacity.get());
        for group in groups.by_ref() {
            leaves.push(Leaf {
                data: Arc::new(ManifestLeaf::seal(group)?),
                removed: Arc::default(),
                live: group.len(),
            });
        }
        Ok(groups
            .remainder()
            .iter()
            .map(|f| Arc::new(f.to_owned()))
            .collect())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::{
        Column, ColumnId, GenerationId, PartitionField, PartitionSpec, PartitionTransform,
        SequenceNumber, SortOrder, TableMetadataParts, TableSchema,
    };
    use brew_common::{Field, LogicalType};
    use std::num::NonZeroU64;

    pub(crate) fn table() -> TableMetadata {
        let column = ColumnId::new(1);
        TableMetadata::try_new(TableMetadataParts {
            table_id: TableId::new_v7(),
            format_version: 1,
            features: Default::default(),
            schemas: vec![TableSchema {
                id: 1,
                columns: vec![Column {
                    id: column,
                    field: Field::new("region", LogicalType::Utf8, true),
                }],
            }],
            current_schema_id: 1,
            last_column_id: column,
            primary_key: vec![],
            partition_specs: (1..=2)
                .map(|id| PartitionSpec {
                    id,
                    fields: vec![PartitionField {
                        source_id: column,
                        transform: PartitionTransform::Identity,
                    }],
                })
                .collect(),
            default_partition_spec_id: 2,
            sort_orders: vec![SortOrder {
                id: 1,
                fields: vec![],
            }],
            default_sort_order_id: 1,
            ttl: None,
            properties: Default::default(),
        })
        .unwrap()
    }

    fn id(n: u64) -> FileSeq {
        FileSeq(NonZeroU64::new(n).unwrap())
    }

    pub(crate) fn file(n: u64) -> DataFile {
        DataFile {
            file_seq: id(n),
            generation_id: GenerationId(NonZeroU64::MIN),
            row_count: 2,
            byte_size: 100,
            min_seq: SequenceNumber::new(1),
            max_seq: SequenceNumber::new(1),
            schema_id: 1,
            partition_spec_id: 1,
            sort_order_id: 1,
            partition: vec![None],
        }
    }

    #[test]
    fn sparse_removals_share_leaves_and_preserve_older_bitmaps() {
        let table = table();
        let empty = ManifestRoot::new(table.table_id(), NonZeroUsize::new(65).unwrap());
        let small = empty.with_changes(&table, vec![file(1)], &[]).unwrap();
        assert!(small.leaves.is_empty());
        let full = small
            .with_changes(&table, (2..=196).rev().map(file).collect(), &[])
            .unwrap();
        let masked = full
            .with_changes(
                &table,
                vec![],
                &[id(1), id(64), id(65), id(66), id(195), id(196)],
            )
            .unwrap();
        assert_eq!(masked.len(), 190);
        assert_eq!(masked.leaves.len(), 3);
        for (a, b) in full.leaves.iter().zip(&masked.leaves) {
            assert!(Arc::ptr_eq(&a.data, &b.data));
            assert!(a.removed.is_empty());
        }
        let newer = masked
            .with_changes(&table, vec![file(197)], &[id(2)])
            .unwrap();
        assert!(Arc::ptr_eq(
            &masked.leaves[1].removed,
            &newer.leaves[1].removed
        ));
        assert_eq!(masked.files().next().unwrap().file_seq(), id(2));
        assert_eq!(newer.files().next().unwrap().file_seq(), id(3));
        assert_eq!(full.files().count(), 196);
        assert_eq!(small.len(), 1);
        let all = newer.files().map(|f| f.file_seq()).collect::<Vec<_>>();
        assert!(newer.with_changes(&table, vec![], &all).unwrap().is_empty());
    }

    #[test]
    fn recluster_preserves_file_identity_and_exact_partition_membership() {
        let table = table();
        let mut root = ManifestRoot::new(table.table_id(), NonZeroUsize::new(3).unwrap());
        for n in 1..=32 {
            let mut entry = file(n);
            entry.partition_spec_id = 1 + (n % 2) as u32;
            entry.partition = vec![match n % 3 {
                0 => None,
                1 => Some(vec![]),
                _ => Some(vec![42]),
            }];
            entry.generation_id = GenerationId(NonZeroU64::new(1 + n / 16).unwrap());
            root = root.with_changes(&table, vec![entry], &[]).unwrap();
        }
        let root = root
            .with_changes(&table, vec![], &[id(1), id(9), id(31)])
            .unwrap();
        let packed = root.recluster().unwrap();
        assert!(packed.leaves.iter().all(|leaf| leaf.removed.is_empty()));
        assert_eq!(root.len(), packed.len());
        for spec in [1, 2] {
            for tag in [None, Some(vec![]), Some(vec![42]), Some(vec![43])] {
                let tags = [tag];
                let mut expected = root
                    .files()
                    .map(|f| f.to_owned())
                    .filter(|f| partition(f) == (spec, &tags[..]))
                    .collect::<Vec<_>>();
                expected.sort_by_key(|f| f.file_seq);
                assert_eq!(
                    packed
                        .files_for_partition(spec, &tags)
                        .map(|f| f.to_owned())
                        .collect::<Vec<_>>(),
                    expected
                );
            }
        }
    }

    #[test]
    fn invalid_batches_do_not_modify_root() {
        let metadata = table();
        let root = ManifestRoot::new(metadata.table_id(), NonZeroUsize::new(2).unwrap())
            .with_changes(&metadata, (1..=3).map(file).collect(), &[])
            .unwrap()
            .with_changes(&metadata, vec![], &[id(1)])
            .unwrap();
        let mut invalid = file(4);
        invalid.schema_id = 0;
        for (added, removed) in [
            (vec![invalid], vec![]),
            (vec![file(1)], vec![]),
            (vec![file(2)], vec![]),
            (vec![file(3)], vec![]),
            (vec![file(4), file(4)], vec![]),
            (vec![file(3)], vec![id(3)]),
            (vec![], vec![id(1)]),
            (vec![], vec![id(2), id(2)]),
            (vec![], vec![id(2), id(3), id(4)]),
        ] {
            assert!(root.with_changes(&metadata, added, &removed).is_err());
        }
        assert!(root.with_changes(&table(), vec![], &[]).is_err());
        assert_eq!(
            root.files().map(|f| f.file_seq()).collect::<Vec<_>>(),
            vec![id(2), id(3)]
        );
    }
}
