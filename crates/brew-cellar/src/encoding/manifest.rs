//! A checksummed directory. Each leaf has exactly capacity physical rows.
//! Boundary keys and masks always describe those rows, even after deletes.
use super::binary::{Decoder, Encoder, MAX_BYTES, MAX_ITEMS, crc32c};
use super::{commit::COMPONENT_COST, manifest_leaf};
use crate::DataFileRef;
use crate::manifest::{Leaf, LeafId, Partition, partition};
use crate::manifest_leaf::{EncodedLeaf, ManifestLeaf};
use crate::{DataFile, EncodedManifest, ManifestRoot, TableId, TableMetadata};
use brew_common::{BrewError, BrewResult};
use std::{num::NonZeroUsize, sync::Arc};

const ROOT: u8 = 3;

fn charge<'a>(tags: impl Iterator<Item = Option<&'a [u8]>>, budget: &mut usize) -> BrewResult<()> {
    for tag in tags {
        *budget = budget
            .checked_sub(COMPONENT_COST)
            .and_then(|n| n.checked_sub(tag.map_or(0, <[u8]>::len)))
            .ok_or_else(|| BrewError::invalid_input("expanded partitions exceed limit"))?;
    }
    Ok(())
}

impl ManifestLeaf {
    fn image(&self) -> BrewResult<&EncodedLeaf> {
        if let Some(cached) = self.encoded.get() {
            return Ok(cached);
        }

        let bytes = manifest_leaf::encode(self)?;
        Ok(self.encoded.get_or_init(|| EncodedLeaf {
            checksum: crc32c(&[], &bytes),
            bytes: bytes.into(),
        }))
    }
}

impl ManifestRoot {
    /// Checkpoints assign IDs in directory order. Encoding a positional
    /// manifest alone does not allocate IDs or change its wire image.
    pub(crate) fn leaf_ids(&self) -> Vec<LeafId> {
        self.leaves
            .iter()
            .map(|leaf| *leaf.data.id.get_or_init(LeafId::new_v7))
            .collect()
    }

    /// Reattach the checkpoint's validated IDs to freshly decoded leaves
    /// before any root or leaf can escape to another reader.
    pub(crate) fn decode_with_ids(
        metadata: &TableMetadata,
        root: &[u8],
        leaves: &[Arc<[u8]>],
        ids: &[LeafId],
    ) -> BrewResult<Self> {
        if ids.len() != leaves.len() {
            return Err(BrewError::corruption("manifest leaf ID count mismatch"));
        }
        let decoded = Self::decode(metadata, root, leaves)?;
        for (leaf, &id) in decoded.leaves.iter().zip(ids) {
            leaf.data.id.set(id).expect("freshly decoded leaf");
        }
        Ok(decoded)
    }

    /// Encode a directory, reusing the immutable Vortex images of unchanged leaves.
    pub fn encode(&self) -> BrewResult<EncodedManifest> {
        if self.table_id.is_nil() {
            return Err(BrewError::invalid_input("nil manifest table"));
        }
        let mut w = Encoder::object(ROOT);
        w.bytes(&self.table_id.to_bytes());
        w.count(self.leaf_capacity.get())?;
        w.count(self.leaves.len())?;
        let mut leaves = Vec::with_capacity(self.leaves.len());
        let mut budget = MAX_BYTES;
        for leaf in &self.leaves {
            let image = leaf.data.image()?;
            w.varint(image.bytes.len() as u64);
            w.u32(image.checksum);
            leaves.push(image.bytes.clone());
            for row in [leaf.data.first(), leaf.data.last()] {
                charge(row.partition(), &mut budget)?;
                w.varint(row.partition_spec_id().into());
                w.partition(row.partition())?;
            }
            w.count(leaf.removed.len())?;
            for word in leaf.removed.iter() {
                w.bytes(&word.to_le_bytes());
            }
        }
        // A missing suffix denotes an empty tail. Inline files use the
        // unflagged AddFiles representation without a commit envelope.
        if !self.inline.is_empty() {
            for file in &self.inline {
                charge(file.partition.iter().map(Option::as_deref), &mut budget)?;
            }
            w.files(&self.inline, 0)?;
        }
        Ok(EncodedManifest {
            root: w.finish()?,
            leaves,
        })
    }

    /// Restore the full manifest and validate all physical rows, including masked rows.
    pub fn decode(metadata: &TableMetadata, root: &[u8], leaves: &[Arc<[u8]>]) -> BrewResult<Self> {
        let directory = Directory::open(metadata, root, leaves.len())?;
        let mut result = Self::new(metadata.table_id(), directory.capacity);
        let mut ids = Vec::new();
        for (entry, bytes) in directory.entries.into_iter().zip(leaves) {
            let leaf = entry.read(metadata, bytes, directory.capacity.get())?;
            ids.extend(leaf.data.rows().map(|f| f.file_seq()));
            result.leaves.push(leaf);
        }
        for file in directory.inline {
            ids.push(file.file_seq);
            result.inline.push(Arc::new(file));
        }
        ids.sort_unstable();
        if ids.windows(2).any(|v| v[0] == v[1]) {
            return Err(BrewError::corruption("duplicate manifest file"));
        }
        Ok(result)
    }
}

type Boundary = (u32, Vec<Option<Vec<u8>>>);
struct Entry {
    len: usize,
    checksum: u32,
    first: Boundary,
    last: Boundary,
    removed: Vec<u64>,
}

fn validate(file: &DataFile, metadata: &TableMetadata) -> BrewResult<()> {
    file.validate(metadata)
        .map_err(|e| BrewError::corruption("invalid manifest file").with_source(e))
}

impl Entry {
    fn removed_count(&self) -> usize {
        self.removed
            .iter()
            .map(|word| word.count_ones() as usize)
            .sum()
    }

    fn masked(&self, row: usize) -> bool {
        self.removed
            .get(row / 64)
            .is_some_and(|word| word & (1 << (row % 64)) != 0)
    }

    fn contains(&self, key: Partition<'_>) -> bool {
        (self.first.0, self.first.1.as_slice()) <= key
            && key <= (self.last.0, self.last.1.as_slice())
    }

    fn verify(&self, bytes: &[u8]) -> BrewResult<()> {
        if bytes.len() != self.len || crc32c(&[], bytes) != self.checksum {
            return Err(BrewError::corruption(
                "manifest leaf length or checksum mismatch",
            ));
        }
        Ok(())
    }

    fn read(self, metadata: &TableMetadata, bytes: &Arc<[u8]>, rows: usize) -> BrewResult<Leaf> {
        self.verify(bytes)?;
        let data = manifest_leaf::decode(bytes.clone(), rows, 0..rows)?;
        if !data.first().compare((self.first.0, &self.first.1)).is_eq()
            || !data.last().compare((self.last.0, &self.last.1)).is_eq()
        {
            return Err(BrewError::corruption("manifest leaf bounds mismatch"));
        }
        let mut previous = None;
        let mut nullable = Vec::new();
        let mut layout = None;
        for file in data.rows() {
            if previous.is_some_and(|p: DataFileRef| !p.cmp_file(&file).is_lt()) {
                return Err(BrewError::corruption("manifest leaf order mismatch"));
            }
            previous = Some(file);
            let key = (
                file.schema_id(),
                file.partition_spec_id(),
                file.sort_order_id(),
            );
            if layout != Some(key) {
                let invalid = || BrewError::corruption("unknown manifest layout");
                let schema = metadata.schema(key.0).ok_or_else(invalid)?;
                let spec = metadata.partition_spec(key.1).ok_or_else(invalid)?;
                spec.validate(schema)
                    .map_err(|e| invalid().with_source(e))?;
                metadata
                    .sort_order(key.2)
                    .ok_or_else(invalid)?
                    .validate(schema)
                    .map_err(|e| invalid().with_source(e))?;
                nullable.clear();
                for field in &spec.fields {
                    nullable.push(
                        schema
                            .column(field.source_id)
                            .ok_or_else(invalid)?
                            .field
                            .nullable,
                    );
                }
                layout = Some(key);
            }
            crate::data_file::validate_bounds(
                file.row_count(),
                file.byte_size(),
                file.min_seq(),
                file.max_seq(),
            )
            .map_err(|e| BrewError::corruption("invalid manifest file").with_source(e))?;
            if file.partition().len() != nullable.len()
                || file
                    .partition()
                    .zip(&nullable)
                    .any(|(v, &ok)| !ok && v.is_none())
            {
                return Err(BrewError::corruption("invalid manifest file"));
            }
        }
        data.encoded.get_or_init(|| EncodedLeaf {
            bytes: bytes.clone(),
            checksum: self.checksum,
        });
        Ok(Leaf {
            data: Arc::new(data),
            live: rows - self.removed_count(),
            removed: Arc::new(self.removed),
        })
    }
}

struct Directory {
    capacity: NonZeroUsize,
    entries: Vec<Entry>,
    inline: Vec<DataFile>,
}

/// Match the checkpoint ID list to the existing checked directory without
/// opening the leaf objects or duplicating lengths and checksums on disk.
pub(super) fn leaf_refs(
    metadata: &TableMetadata,
    root: &[u8],
    ids: &[LeafId],
) -> BrewResult<Vec<crate::LeafRef>> {
    let directory = Directory::open(metadata, root, ids.len())?;
    Ok(directory
        .entries
        .into_iter()
        .zip(ids)
        .map(|(entry, &id)| crate::LeafRef {
            id,
            length: entry.len as u64,
            checksum: entry.checksum,
        })
        .collect())
}

impl Directory {
    fn open(metadata: &TableMetadata, root: &[u8], leaves: usize) -> BrewResult<Self> {
        let mut r = Decoder::object(root, ROOT)?;
        if TableId::from_bytes(r.array()?) != metadata.table_id() {
            return Err(BrewError::corruption("foreign manifest table"));
        }
        let capacity = NonZeroUsize::new(r.var_u32()? as usize)
            .filter(|n| n.get() <= MAX_ITEMS)
            .ok_or_else(|| BrewError::corruption("invalid manifest leaf capacity"))?;
        let rows = capacity.get();
        let count = r.count(10)?;
        if count != leaves {
            return Err(BrewError::corruption("manifest leaf count mismatch"));
        }
        let mut budget = MAX_BYTES;
        let mut entries = Vec::new();
        for _ in 0..count {
            let len = r.var_u32()? as usize;
            let checksum = r.u32()?;
            let first = (r.var_u32()?, r.partition(1, &mut budget)?);
            let last = (r.var_u32()?, r.partition(1, &mut budget)?);
            if !(1..=MAX_BYTES).contains(&len) || first > last {
                return Err(BrewError::corruption("invalid manifest leaf descriptor"));
            }
            let removed = r.list(8, |r| Ok(u64::from_le_bytes(r.array()?)))?;
            let entry = Entry {
                len,
                checksum,
                first,
                last,
                removed,
            };
            if !entry.removed.is_empty() {
                let n = entry.removed_count();
                if n == 0
                    || n >= rows
                    || entry.removed.len() != rows.div_ceil(64)
                    || (rows % 64 != 0 && entry.removed[rows / 64] >> (rows % 64) != 0)
                {
                    return Err(BrewError::corruption("invalid manifest removal mask"));
                }
            }
            entries.push(entry);
        }
        let mut remaining = rows - 1;
        let inline = if r.empty() {
            Vec::new()
        } else {
            r.files(0, &mut remaining, &mut budget)?
        };
        if !r.empty() {
            return Err(BrewError::corruption("trailing manifest bytes"));
        }
        for f in &inline {
            validate(f, metadata)?;
        }
        Ok(Self {
            capacity,
            entries,
            inline,
        })
    }
}

impl EncodedManifest {
    /// Read one physical leaf row. A removed row yields None. The directory
    /// and addressed leaf are checked, unrelated leaf payloads are untouched.
    pub fn read_file(
        &self,
        metadata: &TableMetadata,
        leaf: usize,
        row: usize,
    ) -> BrewResult<Option<DataFile>> {
        let dir = Directory::open(metadata, &self.root, self.leaves.len())?;
        let rows = dir.capacity.get();
        let entry = dir
            .entries
            .get(leaf)
            .filter(|_| row < rows)
            .ok_or_else(|| BrewError::invalid_input("manifest position out of range"))?;
        let bytes = &self.leaves[leaf];
        entry.verify(bytes)?;
        if entry.masked(row) {
            return Ok(None);
        }
        let file = manifest_leaf::decode(bytes.clone(), rows, row..row + 1)?
            .first()
            .to_owned();
        validate(&file, metadata)?;
        if !entry.contains(partition(&file)) {
            return Err(BrewError::corruption(
                "manifest row outside partition bounds",
            ));
        }
        Ok(Some(file))
    }

    /// Prune by inclusive physical partition bounds before opening Vortex files.
    pub fn files_for_partition(
        &self,
        metadata: &TableMetadata,
        spec_id: u32,
        tags: &[Option<Vec<u8>>],
    ) -> BrewResult<Vec<DataFile>> {
        let dir = Directory::open(metadata, &self.root, self.leaves.len())?;
        let key = (spec_id, tags);
        let mut files = Vec::new();
        for (entry, bytes) in dir.entries.into_iter().zip(&self.leaves) {
            if entry.contains(key) {
                let leaf = entry.read(metadata, bytes, dir.capacity.get())?;
                files.extend(leaf.entries(Some(key)).map(|f| f.to_owned()));
            }
        }
        files.extend(dir.inline.into_iter().filter(|file| partition(file) == key));
        Ok(files)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::manifest::tests::{file, table};

    fn reframe(encoded: &mut EncodedManifest, edit: impl FnOnce(&mut Vec<u8>)) {
        let mut body = Decoder::object(&encoded.root, ROOT)
            .unwrap()
            .remaining()
            .to_vec();
        edit(&mut body);
        let mut w = Encoder::object(ROOT);
        w.bytes(&body);
        encoded.root = w.finish().unwrap();
    }

    #[test]
    fn checkpoint_identity_follows_the_shared_leaf() -> BrewResult<()> {
        let metadata = table();
        let root = ManifestRoot::new(metadata.table_id(), NonZeroUsize::new(2).unwrap())
            .with_changes(&metadata, (1..=6).map(file).collect(), &[])?;
        let image = root.encode()?;
        assert!(root.leaves.iter().all(|leaf| leaf.data.id.get().is_none()));
        let masked = root.with_changes(&metadata, vec![], &[file(1).file_seq])?;
        let ids = std::thread::scope(|scope| {
            let task = scope.spawn(|| masked.leaf_ids());
            let ids = root.leaf_ids();
            assert_eq!(task.join().unwrap(), ids);
            ids
        });
        assert_eq!(ids.len(), 3);
        assert!(ids.iter().all(|id| id.version() == 7 && id.variant() == 2));
        assert_eq!(root.encode()?.root, image.root);
        let restore = |ids: &[LeafId]| {
            ManifestRoot::decode_with_ids(&metadata, &image.root, &image.leaves, ids)
        };
        assert!(restore(&ids[..2]).is_err());
        let restored = restore(&ids)?;
        let shifted =
            restored.with_changes(&metadata, vec![], &[file(1).file_seq, file(2).file_seq])?;
        assert_eq!(shifted.leaf_ids(), ids[1..]);
        assert!(
            shifted
                .recluster()?
                .leaf_ids()
                .iter()
                .all(|id| !ids.contains(id))
        );
        Ok(())
    }

    #[test]
    fn canonical_masks_and_tail() -> BrewResult<()> {
        let metadata = table();
        let empty = ManifestRoot::new(metadata.table_id(), NonZeroUsize::new(3).unwrap());
        let mut encoded = empty.encode()?;
        // Empty tail must be absent, never encoded as a zero-length AddFiles.
        reframe(&mut encoded, |b| b.push(0));
        assert!(ManifestRoot::decode(&metadata, &encoded.root, &[]).is_err());
        let full = empty.with_changes(&metadata, (1..=3).map(file).collect(), &[])?;
        let masked = full
            .with_changes(&metadata, vec![], &[file(2).file_seq])?
            .encode()?;
        for invalid in [0u64, 7, 8, u64::MAX] {
            let mut broken = masked.clone();
            reframe(&mut broken, |b| {
                let i = b.len() - 8;
                b[i..].copy_from_slice(&invalid.to_le_bytes());
            });
            assert!(ManifestRoot::decode(&metadata, &broken.root, &broken.leaves).is_err());
        }
        let mut broken = masked.clone();
        reframe(&mut broken, |b| {
            let i = b.len() - 9;
            b[i] = 2;
            b.extend(0u64.to_le_bytes());
        });
        assert!(ManifestRoot::decode(&metadata, &broken.root, &broken.leaves).is_err());
        // Even valid inline files must not reuse masked physical file numbers.
        for values in [
            vec![file(2)],
            vec![file(4), file(4)],
            vec![file(4), file(5), file(6)],
        ] {
            let mut broken = masked.clone();
            let mut w = Encoder::object(ROOT);
            w.files(&values, 0)?;
            let suffix = w.finish()?;
            reframe(&mut broken, |b| {
                b.extend(Decoder::object(&suffix, ROOT).unwrap().remaining())
            });
            assert!(ManifestRoot::decode(&metadata, &broken.root, &broken.leaves).is_err());
        }
        Ok(())
    }

    #[test]
    fn checksummed_but_inconsistent_directory() -> BrewResult<()> {
        let metadata = table();
        let empty = ManifestRoot::new(metadata.table_id(), NonZeroUsize::new(3).unwrap());
        for case in 0..3 {
            let mut root = empty.with_changes(&metadata, (1..=3).map(file).collect(), &[])?;
            let leaf = &mut root.leaves[0];
            let mut files = (1..=3).map(file).collect::<Vec<_>>();
            match case {
                0 => files.swap(0, 1),
                1 => files[1].schema_id = 42,
                _ => files[2].partition_spec_id = 2,
            }
            leaf.data = Arc::new(ManifestLeaf::seal(
                &files.iter().map(DataFileRef::inline).collect::<Vec<_>>(),
            )?);
            let mut broken = root.encode()?;
            if case == 2 {
                // Last key ends with spec=2, one NULL tag, zero mask words.
                reframe(&mut broken, |b| {
                    let i = b.len() - 4;
                    assert_eq!(&b[i..], &[2, 1, 0, 0]);
                    b[i] = 1;
                });
            }
            assert!(ManifestRoot::decode(&metadata, &broken.root, &broken.leaves).is_err());
        }
        Ok(())
    }
}
