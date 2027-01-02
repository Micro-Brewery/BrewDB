//! Cellar v1 checkpoint. The address vector follows manifest directory order.
//! Lengths, checksums and masks remain in the embedded manifest.
use super::binary::{Decoder, Encoder};
use crate::{
    Commit, CommitNumber, GenerationId, LeafId, ManifestRoot, SequenceNumber, TableId,
    TableMetadata, TableState,
};
use brew_common::{BrewError, BrewResult, ConfigOptions};
use std::collections::{HashMap, HashSet};
use std::num::NonZeroU64;
use std::sync::Arc;

const CHECKPOINT: u8 = 4;

/// One immutable Vortex object, independent of any catalog's key layout.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeafRef {
    pub id: LeafId,
    pub length: u64,
    /// CRC32C of the entire Vortex file.
    pub checksum: u32,
}

/// A checksummed root and its immutable objects. Only the catalog can publish
/// them or advance the independent file-number reservation.
#[derive(Clone, Debug)]
pub struct Checkpoint {
    pub root: Vec<u8>,
    pub leaves: HashMap<LeafId, Arc<[u8]>>,
}

impl TableState {
    /// Capture this version. Unchanged leaves retain both their IDs and bytes.
    pub fn encode_checkpoint(&self) -> BrewResult<Checkpoint> {
        let mut w = Encoder::object(CHECKPOINT);
        w.bytes(&self.metadata().table_id().to_bytes());
        w.bytes(&self.commit().get().to_le_bytes());
        w.bytes(&self.seq_high_water().get().to_le_bytes());
        w.bytes(&self.generation_id().0.get().to_le_bytes());
        w.framed(|w| {
            w.bytes(&self.metadata().encode()?);
            Ok(())
        })?;
        let manifest = self.manifest().encode()?;
        w.framed(|w| {
            w.check_size(manifest.root.len())?;
            w.bytes(&manifest.root);
            Ok(())
        })?;
        let ids = self.manifest().leaf_ids();
        w.count(ids.len())?;
        w.check_size(ids.len() * 16)?;
        let mut leaves = HashMap::with_capacity(ids.len());
        for (id, bytes) in ids.into_iter().zip(manifest.leaves) {
            w.bytes(&id.to_bytes());
            if leaves.insert(id, bytes).is_some() {
                return Err(BrewError::invalid_input("duplicate checkpoint leaf ID"));
            }
        }
        Ok(Checkpoint {
            root: w.finish()?,
            leaves,
        })
    }
}

struct Root<'a> {
    commit: CommitNumber,
    water: SequenceNumber,
    generation: GenerationId,
    metadata: TableMetadata,
    manifest: &'a [u8],
    ids: Vec<LeafId>,
}

impl<'a> Root<'a> {
    fn open(root: &'a [u8], baseline: &ConfigOptions) -> BrewResult<Self> {
        let mut r = Decoder::object(root, CHECKPOINT)?;
        let table_id = TableId::from_bytes(r.array()?);
        let commit = CommitNumber::new(u64::from_le_bytes(r.array()?));
        let water = SequenceNumber::new(i64::from_le_bytes(r.array()?));
        if water < SequenceNumber::ZERO
            || (commit == CommitNumber::ZERO && water != SequenceNumber::ZERO)
        {
            return Err(BrewError::corruption(
                "invalid checkpoint sequence high-water mark",
            ));
        }
        let generation = GenerationId(
            NonZeroU64::new(u64::from_le_bytes(r.array()?))
                .ok_or_else(|| BrewError::corruption("invalid checkpoint generation"))?,
        );
        let metadata = TableMetadata::decode_with_config(r.frame()?.remaining(), baseline)?;
        if metadata.table_id() != table_id {
            return Err(BrewError::corruption("foreign checkpoint metadata"));
        }
        let manifest = r.frame()?.remaining();
        let mut seen = HashSet::new();
        let ids = r.list(16, |r| {
            let id = LeafId::from_bytes(r.array()?);
            if id.version() != 7 || id.variant() != 2 || !seen.insert(id) {
                return Err(BrewError::corruption(
                    "invalid or duplicate checkpoint leaf ID",
                ));
            }
            Ok(id)
        })?;
        if !r.empty() {
            return Err(BrewError::corruption("trailing checkpoint bytes"));
        }
        Ok(Self {
            commit,
            water,
            generation,
            metadata,
            manifest,
            ids,
        })
    }
}

impl Checkpoint {
    /// Inspect the directory before fetching any leaf. Leaf contents are
    /// checked during recovery.
    pub fn leaf_refs(root: &[u8]) -> BrewResult<Vec<LeafRef>> {
        Self::leaf_refs_with_config(root, &ConfigOptions::new())
    }

    /// Inspect a checkpoint whose table uses registered configuration overrides.
    pub fn leaf_refs_with_config(
        root: &[u8],
        baseline: &ConfigOptions,
    ) -> BrewResult<Vec<LeafRef>> {
        let root = Root::open(root, baseline)?;
        super::manifest::leaf_refs(&root.metadata, root.manifest, &root.ids)
    }

    /// Verify all referenced objects, then replay consecutive accepted commits
    /// through exactly the requested target. Unreferenced objects are ignored.
    pub fn recover<'a>(
        &self,
        table_id: TableId,
        generation: GenerationId,
        target: CommitNumber,
        suffix: impl IntoIterator<Item = &'a Commit>,
    ) -> BrewResult<TableState> {
        self.recover_with_config(table_id, generation, target, suffix, &ConfigOptions::new())
    }

    /// Recover with the baseline used to validate persisted table overrides.
    pub fn recover_with_config<'a>(
        &self,
        table_id: TableId,
        generation: GenerationId,
        target: CommitNumber,
        suffix: impl IntoIterator<Item = &'a Commit>,
        baseline: &ConfigOptions,
    ) -> BrewResult<TableState> {
        let root = Root::open(&self.root, baseline)?;
        if root.metadata.table_id() != table_id
            || root.generation != generation
            || root.commit > target
        {
            return Err(BrewError::corruption(
                "unexpected checkpoint identity or version",
            ));
        }
        let leaves = root
            .ids
            .iter()
            .map(|id| {
                self.leaves
                    .get(id)
                    .cloned()
                    .ok_or_else(|| BrewError::corruption("missing checkpoint leaf"))
            })
            .collect::<BrewResult<Vec<_>>>()?;
        let manifest =
            ManifestRoot::decode_with_ids(&root.metadata, root.manifest, &leaves, &root.ids)?;
        let state = TableState::from_checkpoint(
            root.commit,
            root.water,
            generation,
            root.metadata,
            manifest,
        )?
        .replay(suffix)?;
        if state.commit() != target {
            return Err(BrewError::corruption(
                "checkpoint replay did not end at target",
            ));
        }
        Ok(state)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encoding::binary::{MAX_BYTES, crc32c};
    use crate::manifest::tests::{file, table};
    use crate::{Action, TxnId};
    use std::num::NonZeroUsize;

    fn fixture() -> TableState {
        let metadata = table();
        let mut high = file(1);
        high.max_seq = SequenceNumber::new(5);
        let append = Commit {
            table_id: metadata.table_id(),
            txn_id: TxnId::new_v7(),
            number: CommitNumber::new(1),
            seq_high_water: high.max_seq,
            actions: vec![Action::AddFiles(vec![high, file(2), file(3), file(4)])],
        };
        let delete = Commit {
            txn_id: TxnId::new_v7(),
            number: CommitNumber::new(2),
            seq_high_water: SequenceNumber::new(6),
            actions: vec![Action::RemoveFiles(vec![file(1).file_seq])],
            ..append.clone()
        };
        TableState::new(
            Arc::new(metadata),
            file(1).generation_id,
            NonZeroUsize::new(2).unwrap(),
        )
        .replay([&append, &delete])
        .unwrap()
    }

    fn reseal(root: &mut [u8]) {
        let len = (root.len() - 16) as u32;
        root[8..12].copy_from_slice(&len.to_le_bytes());
        let crc = crc32c(&root[..12], &root[16..]);
        root[12..16].copy_from_slice(&crc.to_le_bytes());
    }

    #[test]
    fn invalid_references_fail_before_leaf_io() {
        let root = fixture().encode_checkpoint().unwrap().root;
        assert_eq!(&root[..6], b"CLLR\x04\x01");
        let first = root.len() - 32;
        assert_eq!(root[first - 1], 2);
        for fault in 0..9 {
            let mut bad = root.clone();
            match fault {
                0 => bad.copy_within(first..first + 16, first + 16),
                1 => bad[first + 6] ^= 0x10,
                2 => bad[first + 8] ^= 0x40,
                3 => {
                    bad[first - 1] = 1;
                    bad.truncate(first + 16);
                }
                4 => bad.push(0),
                5 => bad[16] ^= 1,
                6 => bad[40..48].fill(0xff),
                7 => bad[48..56].fill(0),
                _ => bad[32..40].fill(0),
            }
            reseal(&mut bad);
            assert!(Checkpoint::leaf_refs(&bad).is_err(), "fault {fault}");
        }
        let mut oversized = root;
        oversized.resize(MAX_BYTES + 1, 0);
        assert!(Checkpoint::leaf_refs(&oversized).is_err());
    }

    #[test]
    fn validate_masked_rows_and_generation_even_with_matching_outer_identity() {
        let state = fixture();
        let mut cp = state.encode_checkpoint().unwrap();
        let table = state.metadata().table_id();
        assert!(state.manifest().files().all(|f| f.max_seq().get() == 1));
        cp.root[40..48].copy_from_slice(&1_i64.to_le_bytes());
        reseal(&mut cp.root);
        assert!(
            cp.recover(table, state.generation_id(), state.commit(), [])
                .is_err()
        );
        cp.root[40..48].copy_from_slice(&6_i64.to_le_bytes());
        cp.root[48..56].copy_from_slice(&2_u64.to_le_bytes());
        reseal(&mut cp.root);
        let wrong = GenerationId(NonZeroU64::new(2).unwrap());
        assert!(cp.recover(table, wrong, state.commit(), []).is_err());
    }
}
