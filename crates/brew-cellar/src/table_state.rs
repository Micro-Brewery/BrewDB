//! Deterministic transitions and logical checkpoints for one table.
use crate::{
    Action, Commit, CommitNumber, DataFile, GenerationId, ManifestRoot, SequenceNumber,
    TableMetadata,
};
use brew_common::{BrewError, BrewResult};
use std::collections::BTreeMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

/// Immutable version. The independent file number reservation survives even
/// when a catalog restores an older version of this state.
#[derive(Clone, Debug)]
pub struct TableState {
    commit: CommitNumber,
    seq_high_water: SequenceNumber,
    generation_id: GenerationId,
    metadata: Arc<TableMetadata>,
    manifest: Arc<ManifestRoot>,
}

impl TableState {
    /// Empty state before the first commit.
    pub fn new(
        metadata: Arc<TableMetadata>,
        generation_id: GenerationId,
        leaf_capacity: NonZeroUsize,
    ) -> Self {
        Self {
            commit: CommitNumber::ZERO,
            seq_high_water: SequenceNumber::ZERO,
            generation_id,
            manifest: Arc::new(ManifestRoot::new(metadata.table_id(), leaf_capacity)),
            metadata,
        }
    }

    pub fn commit(&self) -> CommitNumber {
        self.commit
    }
    pub fn seq_high_water(&self) -> SequenceNumber {
        self.seq_high_water
    }
    pub fn generation_id(&self) -> GenerationId {
        self.generation_id
    }
    pub fn metadata(&self) -> &TableMetadata {
        &self.metadata
    }
    pub fn manifest(&self) -> &ManifestRoot {
        &self.manifest
    }

    /// Validate a proposed write against both current and proposed feature
    /// requirements. Only the catalog can publish the resulting candidate.
    pub fn apply_for_write(&self, commit: &Commit) -> BrewResult<Self> {
        self.metadata.validate_write()?;
        let next = self.apply(commit)?;
        if !Arc::ptr_eq(&self.metadata, &next.metadata) {
            next.metadata.validate_write()?;
        }
        Ok(next)
    }

    /// Apply one accepted commit. Replay checks the format's structural
    /// invariants independently of current writer capabilities.
    pub fn apply(&self, commit: &Commit) -> BrewResult<Self> {
        if commit.table_id != self.metadata.table_id() || commit.txn_id.is_nil() {
            return Err(BrewError::invalid_input("invalid commit identity"));
        }
        if self.commit.next_checked() != Some(commit.number) {
            return Err(BrewError::invalid_input("nonconsecutive table commit"));
        }
        if commit.actions.is_empty() {
            return Err(BrewError::invalid_input("empty commit"));
        }

        let mut next = self.clone();
        let mut added = Vec::new();
        let mut removed = Vec::new();
        let mut appended = None;
        let mut logical_delete = false;
        // Map all maintenance inputs to their own group. Overlapping sequence
        // intervals do not permit exchanging bounds between groups.
        let mut groups = BTreeMap::new();
        let mut outputs = Vec::new();
        for (i, action) in commit.actions.iter().enumerate() {
            match action {
                Action::SetMetadata(metadata) if i == 0 => {
                    validate_successor(&self.metadata, metadata)?;
                    next.metadata = Arc::clone(metadata);
                }
                Action::AddFiles(files) if !files.is_empty() => {
                    for file in files {
                        if file.min_seq <= self.seq_high_water {
                            return Err(BrewError::invalid_input("stale append sequence"));
                        }
                        appended = appended.max(Some(file.max_seq));
                    }
                    added.extend_from_slice(files);
                }
                Action::RemoveFiles(ids) if !ids.is_empty() => {
                    logical_delete = true;
                    removed.extend_from_slice(ids);
                }
                Action::ReplaceFiles {
                    removed: ids,
                    added: files,
                } if !ids.is_empty() && !files.is_empty() => {
                    for id in ids {
                        if groups.insert(*id, outputs.len()).is_some() {
                            return Err(BrewError::invalid_input("duplicate rewrite input"));
                        }
                    }
                    outputs.push(bounds(files));
                    removed.extend_from_slice(ids);
                    added.extend_from_slice(files);
                }
                _ => {
                    return Err(BrewError::invalid_input(
                        "empty file action or misplaced metadata",
                    ));
                }
            }
        }

        if !outputs.is_empty() && (appended.is_some() || logical_delete) {
            return Err(BrewError::invalid_input(
                "rewrite mixed with logical writes",
            ));
        }

        let valid_water = match appended {
            Some(max) => commit.seq_high_water == max,
            None if logical_delete => commit.seq_high_water > self.seq_high_water,
            None => commit.seq_high_water == self.seq_high_water,
        };
        if !valid_water {
            return Err(BrewError::invalid_input("invalid sequence high-water mark"));
        }
        if added.iter().any(|f| f.generation_id != self.generation_id) {
            return Err(BrewError::invalid_input("file outside current generation"));
        }
        if !added.is_empty() || !removed.is_empty() {
            let mut inputs = vec![(SequenceNumber::MAX, SequenceNumber::ZERO); outputs.len()];
            next.manifest =
                Arc::new(
                    self.manifest
                        .apply_changes(&next.metadata, added, &removed, |file| {
                            if let Some(&group) = groups.get(&file.file_seq()) {
                                let (low, high) = &mut inputs[group];
                                *low = (*low).min(file.min_seq());
                                *high = (*high).max(file.max_seq());
                            }
                        })?,
                );
            if inputs != outputs {
                return Err(BrewError::invalid_input("rewrite changed sequence bounds"));
            }
        }
        next.commit = commit.number;
        next.seq_high_water = commit.seq_high_water;
        Ok(next)
    }

    /// Replay an ordered suffix from genesis or any retained checkpoint.
    pub fn replay<'a>(&self, commits: impl IntoIterator<Item = &'a Commit>) -> BrewResult<Self> {
        commits
            .into_iter()
            .try_fold(self.clone(), |state, commit| state.apply(commit))
    }

    /// Pin the current root and its immutable leaves for incremental persistence.
    pub fn checkpoint(&self) -> Self {
        self.clone()
    }

    /// Validate the entire physical image, even rows hidden by removal masks.
    pub(crate) fn from_checkpoint(
        commit: CommitNumber,
        seq_high_water: SequenceNumber,
        generation_id: GenerationId,
        metadata: TableMetadata,
        manifest: ManifestRoot,
    ) -> BrewResult<Self> {
        let physical = manifest
            .leaves
            .iter()
            .flat_map(|leaf| leaf.data.rows())
            .chain(
                manifest
                    .inline
                    .iter()
                    .map(|file| crate::DataFileRef::inline(file)),
            );
        for file in physical {
            if file.generation_id() != generation_id || file.max_seq() > seq_high_water {
                return Err(BrewError::corruption(
                    "file outside checkpoint generation or sequence range",
                ));
            }
        }
        Ok(Self {
            commit,
            seq_high_water,
            generation_id,
            metadata: Arc::new(metadata),
            manifest: Arc::new(manifest),
        })
    }

    /// Explicitly repack the live manifest without changing the logical version.
    pub fn recluster(&self) -> BrewResult<Self> {
        Ok(Self {
            manifest: Arc::new(self.manifest.recluster()?),
            ..self.clone()
        })
    }
}

fn bounds(files: &[DataFile]) -> (SequenceNumber, SequenceNumber) {
    files.iter().fold(
        (SequenceNumber::MAX, SequenceNumber::ZERO),
        |(min, max), file| (min.min(file.min_seq), max.max(file.max_seq)),
    )
}

fn validate_successor(old: &TableMetadata, new: &TableMetadata) -> BrewResult<()> {
    let before = old.parts();
    let after = new.parts();
    if before.table_id != after.table_id
        || before.primary_key != after.primary_key
        || after.last_column_id < before.last_column_id
        || !after.schemas.starts_with(&before.schemas)
        || before
            .partition_specs
            .iter()
            .any(|spec| new.partition_spec(spec.id) != Some(spec))
        || before
            .sort_orders
            .iter()
            .any(|order| new.sort_order(order.id) != Some(order))
    {
        return Err(BrewError::invalid_input("incompatible metadata history"));
    }
    // last_column_id may include gaps beyond the largest ID seen in schemas.
    for schema in &after.schemas[before.schemas.len()..] {
        for column in &schema.columns {
            if column.id <= before.last_column_id
                && old.current_schema().column(column.id).is_none()
            {
                return Err(BrewError::invalid_input("reused reserved column ID"));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::TxnId;
    use std::num::NonZeroU64;

    #[test]
    fn checkpoint_shares_roots_and_commit_numbers_cannot_wrap() {
        let metadata = Arc::new(crate::manifest::tests::table());
        let mut state = TableState::new(
            Arc::clone(&metadata),
            GenerationId(NonZeroU64::MIN),
            NonZeroUsize::MIN,
        );
        state.commit = CommitNumber::new(u64::MAX - 1);
        let mut change = Commit {
            table_id: metadata.table_id(),
            number: CommitNumber::MAX,
            txn_id: TxnId::new_v7(),
            seq_high_water: SequenceNumber::ZERO,
            actions: vec![Action::SetMetadata(metadata)],
        };
        let final_state = state.apply(&change).unwrap();
        let checkpoint = final_state.checkpoint();
        assert!(Arc::ptr_eq(&state.manifest, &final_state.manifest));
        assert!(Arc::ptr_eq(&checkpoint.manifest, &final_state.manifest));
        assert!(Arc::ptr_eq(&checkpoint.metadata, &final_state.metadata));
        change.number = CommitNumber::ZERO;
        assert!(checkpoint.apply(&change).is_err());
    }
}
