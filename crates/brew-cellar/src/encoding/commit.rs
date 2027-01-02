//! Commit v1. Action boundaries preserve the independent rewrite groups.
use super::binary::{Decoder, Encoder, MAX_BYTES, MAX_ITEMS};
use crate::{
    Action, Commit, CommitNumber, DataFile, FileSeq, GenerationId, SequenceNumber, TableId,
    TableMetadata, TxnId,
};
use brew_common::{BrewError, BrewResult, ConfigOptions};
use std::{collections::BTreeSet, num::NonZeroU64, sync::Arc};

const COMMIT: u8 = 2;
const VERSION: u8 = 1;
const SET_METADATA: u16 = 1;
const ADD: u16 = 2;
const REMOVE: u16 = 3;
const REPLACE: u16 = 4;
const REMOVE_DELTA: u8 = 1;
const ADD_DELTA: u8 = 2;
const SHARED_LAYOUT: u8 = 4;
const SHARED_PARTITION: u8 = 8;

// Fixed wire charge, independent of the target's Vec representation.
pub(super) const COMPONENT_COST: usize = 24;
type Partition = Vec<Option<Vec<u8>>>;
type Layout = (GenerationId, u32, u32, u32);

fn layout(f: &DataFile) -> Layout {
    (
        f.generation_id,
        f.schema_id,
        f.partition_spec_id,
        f.sort_order_id,
    )
}

fn flags(removed: &[FileSeq], added: &[DataFile]) -> u8 {
    let mut bits = 0;
    if removed.len() > 1 && removed.windows(2).all(|w| w[0] < w[1]) {
        bits |= REMOVE_DELTA;
    }
    if added.len() > 1 {
        if added.windows(2).all(|w| w[0].file_seq < w[1].file_seq) {
            bits |= ADD_DELTA;
        }
        if added.iter().all(|f| layout(f) == layout(&added[0])) {
            bits |= SHARED_LAYOUT;
        }
        if added.iter().all(|f| f.partition == added[0].partition) {
            bits |= SHARED_PARTITION;
        }
    }
    bits
}

fn groups(a: &Action) -> (u16, &[FileSeq], &[DataFile]) {
    match a {
        Action::SetMetadata(_) => (SET_METADATA, &[], &[]),
        Action::AddFiles(files) => (ADD, &[], files),
        Action::RemoveFiles(ids) => (REMOVE, ids, &[]),
        Action::ReplaceFiles { removed, added } => (REPLACE, removed, added),
    }
}

impl Commit {
    // Only invariants independent of the previous snapshot. TableState::apply
    // checks consecutive numbers, liveness, schema references and input bounds.
    fn validate_record(&self) -> BrewResult<()> {
        if self.table_id.is_nil()
            || self.txn_id.is_nil()
            || self.number == CommitNumber::ZERO
            || self.seq_high_water < SequenceNumber::ZERO
            || self.actions.is_empty()
            || self.actions.len() > MAX_ITEMS
        {
            return Err(BrewError::invalid_input("invalid commit header"));
        }
        let mut ids = BTreeSet::new();
        let mut generation = None;
        let mut rewriting = false;
        let mut logical = false;
        let mut append_max = None;
        let mut budget = MAX_BYTES;
        for (index, action) in self.actions.iter().enumerate() {
            if let Action::SetMetadata(m) = action {
                if index != 0 || m.table_id() != self.table_id {
                    return Err(BrewError::invalid_input(
                        "misplaced or foreign table metadata",
                    ));
                }
                continue;
            }
            let (kind, removed, added) = groups(action);
            rewriting |= kind == REPLACE;
            logical |= kind != REPLACE;
            if (rewriting && logical)
                || (kind != ADD && removed.is_empty())
                || (kind != REMOVE && added.is_empty())
                || removed.len().saturating_add(added.len()) > MAX_ITEMS - ids.len()
            {
                return Err(BrewError::invalid_input("invalid commit file groups"));
            }
            for id in removed
                .iter()
                .copied()
                .chain(added.iter().map(|f| f.file_seq))
            {
                if !ids.insert(id) {
                    return Err(BrewError::invalid_input("conflicting file changes"));
                }
            }
            for file in added {
                file.validate_bounds()?;
                if generation
                    .replace(file.generation_id)
                    .is_some_and(|g| g != file.generation_id)
                    || file.max_seq > self.seq_high_water
                {
                    return Err(BrewError::invalid_input("inconsistent commit files"));
                }
                if kind == ADD {
                    append_max = append_max.max(Some(file.max_seq));
                }
                for tag in &file.partition {
                    budget = budget
                        .checked_sub(COMPONENT_COST)
                        .and_then(|b| b.checked_sub(tag.as_ref().map_or(0, Vec::len)))
                        .ok_or_else(|| {
                            BrewError::invalid_input("expanded partitions exceed limit")
                        })?;
                }
            }
        }
        if append_max.is_some_and(|max| max != self.seq_high_water)
            || (logical && self.seq_high_water == SequenceNumber::ZERO)
        {
            return Err(BrewError::invalid_input("invalid commit high water"));
        }
        Ok(())
    }

    /// Encode one checksummed commit in its original action and file order.
    pub fn encode(&self) -> BrewResult<Vec<u8>> {
        self.validate_record()?;
        let mut w = Encoder::object(COMMIT);
        w.bytes(&self.table_id.to_bytes());
        w.bytes(&self.number.get().to_le_bytes());
        w.bytes(&self.txn_id.to_bytes());
        w.bytes(&self.seq_high_water.get().to_le_bytes());
        w.u32(self.actions.len() as u32);
        for action in &self.actions {
            let (kind, removed, added) = groups(action);
            let bits = flags(removed, added);
            w.bytes(&kind.to_le_bytes());
            w.bytes(&[VERSION, bits]);
            w.framed(|w| {
                if let Action::SetMetadata(m) = action {
                    w.bytes(&m.encode()?);
                }
                if !removed.is_empty() {
                    w.count(removed.len())?;
                    let mut base = 0;
                    for id in removed {
                        w.varint(id.0.get() - base);
                        if bits & REMOVE_DELTA != 0 {
                            base = id.0.get();
                        }
                    }
                }
                if !added.is_empty() {
                    w.files(added, bits)?;
                }
                Ok(())
            })?;
        }
        w.finish()
    }

    /// Decode without registered table properties. Apply to a snapshot to
    /// validate the state transition before publication.
    pub fn decode(bytes: &[u8]) -> BrewResult<Self> {
        Self::decode_with_config(bytes, &ConfigOptions::new())
    }

    /// Use the registered configuration baseline for inline table definitions.
    pub fn decode_with_config(bytes: &[u8], baseline: &ConfigOptions) -> BrewResult<Self> {
        let mut r = Decoder::object(bytes, COMMIT)?;
        let table_id = TableId::from_bytes(r.array()?);
        let number = CommitNumber::new(u64::from_le_bytes(r.array()?));
        let txn_id = TxnId::from_bytes(r.array()?);
        let seq_high_water = SequenceNumber::new(i64::from_le_bytes(r.array()?));
        let count = r.u32()? as usize;
        if count > MAX_ITEMS || count > r.remaining().len() / 8 {
            return Err(BrewError::corruption("invalid action count"));
        }
        let mut actions = Vec::with_capacity(count);
        let mut references = MAX_ITEMS;
        let mut budget = MAX_BYTES;
        for index in 0..count {
            let kind = r.u16()?;
            if r.byte()? != VERSION {
                return Err(BrewError::unsupported("unknown action version"));
            }
            let bits = r.byte()?;
            let mut p = r.frame()?;
            let action = match kind {
                SET_METADATA => {
                    if index != 0 || bits != 0 {
                        return Err(BrewError::corruption("invalid metadata action"));
                    }
                    actions.push(Action::SetMetadata(Arc::new(
                        TableMetadata::decode_with_config(p.remaining(), baseline)?,
                    )));
                    continue;
                }
                ADD => Action::AddFiles(p.files(bits, &mut references, &mut budget)?),
                REMOVE => Action::RemoveFiles(p.removed(bits, &mut references)?),
                REPLACE => Action::ReplaceFiles {
                    removed: p.removed(bits, &mut references)?,
                    added: p.files(bits, &mut references, &mut budget)?,
                },
                _ => return Err(BrewError::unsupported("unknown commit action")),
            };
            let (_, removed, added) = groups(&action);
            if !p.empty() || flags(removed, added) != bits {
                return Err(BrewError::corruption("noncanonical commit action"));
            }
            actions.push(action);
        }
        if !r.empty() {
            return Err(BrewError::corruption("trailing commit bytes"));
        }
        let commit = Self {
            table_id,
            number,
            txn_id,
            seq_high_water,
            actions,
        };
        commit
            .validate_record()
            .map_err(|e| BrewError::corruption("invalid commit").with_source(e))?;
        Ok(commit)
    }
}

impl Encoder {
    fn layout(&mut self, (generation, schema, spec, sort): Layout) {
        self.varint(generation.0.get());
        for id in [schema, spec, sort] {
            self.varint(id.into());
        }
    }

    pub(super) fn partition<'a>(
        &mut self,
        values: impl ExactSizeIterator<Item = Option<&'a [u8]>>,
    ) -> BrewResult<()> {
        self.count(values.len())?;
        for tag in values {
            if let Some(bytes) = tag {
                self.varint(bytes.len() as u64 + 1);
                self.bytes(bytes);
            } else {
                self.byte(0);
            }
        }
        Ok(())
    }

    pub(super) fn files(
        &mut self,
        files: &[impl std::borrow::Borrow<DataFile>],
        bits: u8,
    ) -> BrewResult<()> {
        self.count(files.len())?;
        if bits & SHARED_LAYOUT != 0 {
            self.layout(layout(files[0].borrow()));
        }
        if bits & SHARED_PARTITION != 0 {
            self.partition(files[0].borrow().partition.iter().map(Option::as_deref))?;
        }
        let mut base = 0;
        for f in files {
            let f = f.borrow();
            self.varint(f.file_seq.0.get() - base);
            if bits & ADD_DELTA != 0 {
                base = f.file_seq.0.get();
            }
            self.varint(f.row_count);
            self.varint(f.byte_size);
            self.varint(f.min_seq.get() as u64);
            self.varint(f.max_seq.get() as u64);
            if bits & SHARED_LAYOUT == 0 {
                self.layout(layout(f));
            }
            if bits & SHARED_PARTITION == 0 {
                self.partition(f.partition.iter().map(Option::as_deref))?;
            }
        }
        Ok(())
    }
}

impl Decoder<'_> {
    fn file_count(&mut self, remaining: &mut usize) -> BrewResult<usize> {
        let n = self.count(1)?;
        *remaining = remaining
            .checked_sub(n)
            .ok_or_else(|| BrewError::corruption("too many commit files"))?;
        Ok(n)
    }

    fn file_seq(&mut self, base: &mut u64, delta: bool) -> BrewResult<FileSeq> {
        let n = self.varint()?;
        let id = base
            .checked_add(n)
            .and_then(NonZeroU64::new)
            .ok_or_else(|| BrewError::corruption("invalid file number"))?;
        if delta {
            *base = id.get();
        }
        Ok(FileSeq(id))
    }

    fn removed(&mut self, bits: u8, remaining: &mut usize) -> BrewResult<Vec<FileSeq>> {
        let mut base = 0;
        (0..self.file_count(remaining)?)
            .map(|_| self.file_seq(&mut base, bits & REMOVE_DELTA != 0))
            .collect()
    }

    fn layout(&mut self) -> BrewResult<Layout> {
        let generation = NonZeroU64::new(self.varint()?)
            .ok_or_else(|| BrewError::corruption("zero generation"))?;
        Ok((
            GenerationId(generation),
            self.var_u32()?,
            self.var_u32()?,
            self.var_u32()?,
        ))
    }

    pub(super) fn partition(&mut self, copies: usize, budget: &mut usize) -> BrewResult<Partition> {
        let count = self.count(1)?;
        let mut values = Vec::new();
        for _ in 0..count {
            let encoded = self.var_u32()? as usize;
            let len = encoded.saturating_sub(1);
            *budget = len
                .checked_add(COMPONENT_COST)
                .and_then(|cost| cost.checked_mul(copies))
                .and_then(|cost| budget.checked_sub(cost))
                .ok_or_else(|| BrewError::corruption("expanded partitions exceed limit"))?;
            values.push(if encoded == 0 {
                None
            } else {
                Some(self.take(len)?.to_vec())
            });
        }
        Ok(values)
    }

    pub(super) fn files(
        &mut self,
        bits: u8,
        remaining: &mut usize,
        budget: &mut usize,
    ) -> BrewResult<Vec<DataFile>> {
        let count = self.file_count(remaining)?;
        if count == 0 {
            return Err(BrewError::corruption("empty file list"));
        }
        let common = (bits & SHARED_LAYOUT != 0)
            .then(|| self.layout())
            .transpose()?;
        let partition = (bits & SHARED_PARTITION != 0)
            .then(|| self.partition(count, budget))
            .transpose()?;
        let mut base = 0;
        let mut files = Vec::new();
        for _ in 0..count {
            let file_seq = self.file_seq(&mut base, bits & ADD_DELTA != 0)?;
            let row_count = self.varint()?;
            let byte_size = self.varint()?;
            let min_seq = SequenceNumber::new(self.varint()? as i64);
            let max_seq = SequenceNumber::new(self.varint()? as i64);
            let (generation_id, schema_id, partition_spec_id, sort_order_id) = match common {
                Some(layout) => layout,
                None => self.layout()?,
            };
            let partition = match &partition {
                Some(v) => v.clone(),
                None => self.partition(1, budget)?,
            };
            files.push(DataFile {
                file_seq,
                generation_id,
                row_count,
                byte_size,
                min_seq,
                max_seq,
                schema_id,
                partition_spec_id,
                sort_order_id,
                partition,
            });
        }
        Ok(files)
    }
}
