//! Radix ownership for `COUNT(*)` grouped by one signed integer and cut down by a TopN.
//!
//! `GROUP BY UserID ORDER BY COUNT(*) DESC LIMIT 10` is the query this is for. It has millions of
//! groups, most of them seen a handful of times, and the general table spent its time probing and
//! growing a table of boxed keys and per group states that did not fit in any cache. All the query
//! needs per group is one number, so the rows travel as an eight byte key and a four byte weight
//! and are counted in a flat table of keys once every instance is done.
//!
//! The weight is how many rows in a row had the same key. The ClickBench file is sorted on the
//! counter, the date and the user, so a user's rows mostly sit together, and an instance hands on
//! one record for a run of them rather than one a row. A file in no order at all gets a weight of
//! one on every record and pays four bytes a row for it.
//!
//! The finish splits each radix partition again by more bits of the hash until a split's table sits
//! in the core's own cache, for the reason [`crate::operators::aggregate::sink`]'s fixed exchange does, and keeps only the
//! `bound` largest groups of each split. Nothing outside a split can change a split's counts, so the
//! largest overall are among what the splits keep.

use std::mem::size_of;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Mutex, OnceLock};

use brew_common::{Error, LogicalType, Memory, Reservation, Result, Stage, Value, stage};
use brew_pipeline::Lease;
use brew_vector::{Chunk, Data, VECTOR_SIZE, Vector};

use super::buffer;
use crate::operators::aggregate::pairs::{PARTITIONS, in_parallel};
use crate::operators::aggregate::signed::SignedBlock;
use crate::operators::aggregate::sink::largest;
use crate::operators::common::key::{mix, spread};
use crate::operators::common::partition::{Partition, PartitionedRuns};

/// How many records one split of a partition is sized to hold. See [`crate::operators::aggregate::sink`]'s
/// `FIXED_SPLIT_ROWS`, which this is the same number as for a record of about the same size.
const SPLIT_ROWS: usize = 16_384;

/// How far a key's hash is shifted to pick its radix partition out of the top bits.
const SHIFT: u32 = u64::BITS - PARTITIONS.ilog2();

/// The bucket value that says a bucket is free.
const EMPTY: u32 = u32::MAX;

#[inline]
fn hash(key: i64) -> u64 {
    spread(mix(0, key as u64))
}

/// Which split of `splits` a key belongs to, by bits of its hash that neither the radix partition
/// nor a table of a split's size reads.
#[inline]
fn split(hash: u64, splits: usize) -> usize {
    (hash >> 40) as usize & (splits - 1)
}

/// Keys and how many rows each stands for, one run per instance and partition.
#[derive(Debug, Default)]
struct Run {
    keys: Vec<i64>,
    weights: Vec<u32>,
    // Scattered runs carry their charge. Temporary splits use the merge workspace.
    held: Option<Reservation>,
}

impl Run {
    fn push(&mut self, key: i64, weight: u32) {
        self.keys.push(key);
        self.weights.push(weight);
    }

    #[cold]
    fn grow(&mut self, memory: &Memory) -> Result<()> {
        let capacity = self.len().saturating_mul(2).max(4);
        let bytes = width(capacity.saturating_mul(size_of::<i64>() + size_of::<u32>()));
        let held = self.held.get_or_insert_with(|| memory.reservation());
        held.grow(bytes.saturating_sub(held.bytes()))?;
        let additional = capacity - self.keys.len();
        self.keys
            .try_reserve_exact(additional)
            .map_err(|_| Error::out_of_memory("could not grow counted keys"))?;
        self.weights
            .try_reserve_exact(additional)
            .map_err(|_| Error::out_of_memory("could not grow counted weights"))?;
        let actual = width(self.footprint());
        let held = self.held.as_mut().expect("growth reserved before allocation");
        if actual > held.bytes() {
            held.grow(actual - held.bytes())?;
        }
        Ok(())
    }

    fn len(&self) -> usize {
        self.keys.len()
    }

    fn footprint(&self) -> usize {
        self.keys.capacity() * size_of::<i64>() + self.weights.capacity() * size_of::<u32>()
    }
}

#[derive(Debug)]
pub(crate) struct Exchange {
    key: LogicalType,
    partitions: PartitionedRuns<Run>,
    /// The rows whose key was null, which are one group and never scattered.
    nulls: AtomicI64,
    output: Mutex<Option<Reservation>>,
}

#[derive(Debug)]
pub(crate) struct Local {
    used: bool,
    runs: Vec<Run>,
    directory: Reservation,
    /// The key of the run of rows still being counted and how many rows it has so far.
    pending: Option<(i64, u32)>,
    nulls: i64,
    block: SignedBlock,
    memory: Memory,
}

impl Local {
    pub(crate) fn new(memory: &Memory) -> Self {
        Self {
            used: false,
            runs: Vec::new(),
            directory: memory.reservation(),
            pending: None,
            nulls: 0,
            block: SignedBlock::default(),
            memory: memory.clone(),
        }
    }

    pub(crate) fn used(&self) -> bool {
        self.used
    }

    #[inline]
    fn scatter(&mut self, key: i64, weight: u32) -> Result<()> {
        let run = &mut self.runs[(hash(key) >> SHIFT) as usize];
        if run.len() == run.keys.capacity().min(run.weights.capacity()) {
            run.grow(&self.memory)?;
        }
        run.push(key, weight);
        Ok(())
    }
}

impl Exchange {
    pub(super) fn abort(&self, error: &Error) {
        self.partitions.abort(error.clone());
    }

    /// Takes one chunk's keys into this instance's runs.
    pub(crate) fn buffer(
        slot: &OnceLock<Self>,
        key_type: &LogicalType,
        key: &Vector,
        rows: usize,
        local: &mut Local,
    ) -> Result<()> {
        slot.get_or_init(|| Self {
            key: key_type.clone(),
            partitions: PartitionedRuns::new(PARTITIONS, Run::len, &local.memory),
            nulls: AtomicI64::new(0),
            output: Mutex::new(None),
        });
        if local.runs.is_empty() {
            local.runs = buffer::with_capacity(PARTITIONS, &mut local.directory)?;
            local.runs.resize_with(PARTITIONS, Run::default);
        }
        let timing = stage::Timing::start(Stage::Scatter);
        // The buffer comes out of the instance for the length of the loop, because reading it borrows
        // it and scattering a record into the instance borrows that again.
        let mut block = std::mem::take(&mut local.block);
        block.read(rows, key)?;
        let nulled = block.nulled();
        let values = block.cut(rows)?;
        let mut pending = local.pending.take();
        for (row, &value) in values.iter().enumerate() {
            if nulled && key.is_null_at(row) {
                local.nulls += 1;
                continue;
            }
            pending = match pending {
                Some((held, weight)) if held == value && weight < u32::MAX => {
                    Some((held, weight + 1))
                }
                Some((held, weight)) => {
                    local.scatter(held, weight)?;
                    Some((value, 1))
                }
                None => Some((value, 1)),
            };
        }
        local.pending = pending;
        local.block = block;
        local.used = true;
        timing.stop(0);
        Ok(())
    }

    /// Hands one instance's runs over, by move.
    pub(crate) fn combine(&self, mut local: Local) -> Result<()> {
        if let Some((key, weight)) = local.pending.take() {
            local.scatter(key, weight).map_err(|error| self.partitions.abort(error))?;
        }
        self.partitions.combine(local.runs)?;
        self.nulls.fetch_add(local.nulls, Ordering::Relaxed);
        Ok(())
    }

    /// How many records every instance handed over, which is what the finish is sized by.
    pub(crate) fn records(&self) -> Result<usize> {
        self.partitions.records()
    }

    /// Counts every partition on `degree` threads and keeps the `bound` largest groups of each split.
    pub(crate) fn finish(
        &self,
        threads: &Lease<'_>,
        degree: usize,
        bound: usize,
        memory: &Memory,
    ) -> Result<Vec<Chunk>> {
        let partitions = self.partitions.seal()?;
        let parts = in_parallel(threads, PARTITIONS, degree, "counted radix partition", |at| {
            let runs = partitions.take(at)?;
            count_partition(runs, bound, memory)
        })?;
        drop(partitions);
        let timing = stage::Timing::start(Stage::Emit);
        let nulls = self.nulls.load(Ordering::Relaxed);
        let mut charge = memory.reservation();
        let mut chunks = Vec::new();
        if nulls > 0 {
            let chunk = Chunk::new(vec![
                Vector::constant(self.key.clone(), Value::Null, 1),
                Vector::constant(LogicalType::BigInt, Value::BigInt(nulls), 1),
            ])?;
            charge.grow(chunk.footprint() as u64)?;
            chunks.push(chunk);
        }
        for part in parts {
            for batch in part.chunks(VECTOR_SIZE) {
                let chunk = counted_chunk(&self.key, batch)?;
                charge.grow(chunk.footprint() as u64)?;
                chunks.push(chunk);
            }
        }
        *self.output.lock().map_err(poisoned)? = Some(charge);
        timing.stop(0);
        Ok(chunks)
    }
}

/// Pack a completed batch directly into columns, without one allocated Value row per group.
fn counted_chunk(key: &LogicalType, groups: &[(i64, i64)]) -> Result<Chunk> {
    let values = groups.iter().map(|&(value, _)| value);
    // Keys came from a vector of this exact type; narrowing restores their original width.
    let data = match key {
        LogicalType::TinyInt => {
            Data::Int8(values.map(|value| value as i8).collect::<Vec<_>>().into())
        }
        LogicalType::SmallInt => {
            Data::Int16(values.map(|value| value as i16).collect::<Vec<_>>().into())
        }
        LogicalType::Integer => {
            Data::Int32(values.map(|value| value as i32).collect::<Vec<_>>().into())
        }
        LogicalType::BigInt => Data::Int64(values.collect::<Vec<_>>().into()),
        _ => return Err(Error::internal("a counted exchange has a nonsigned key")),
    };
    let keys = Vector::flat(key.clone(), data)?;
    let counts = Vector::flat(
        LogicalType::BigInt,
        Data::Int64(groups.iter().map(|&(_, count)| count).collect::<Vec<_>>().into()),
    )?;
    Chunk::new(vec![keys, counts])
}

/// One partition's groups and their counts, cut to the `bound` largest of each split.
fn count_partition(
    mut runs: Partition<Run>,
    bound: usize,
    memory: &Memory,
) -> Result<Vec<(i64, i64)>> {
    let total: usize = runs.as_ref().iter().map(Run::len).sum();
    if total == 0 {
        return Ok(Vec::new());
    }
    let reserving = stage::Timing::start(Stage::Reserve);
    let splits = (total / SPLIT_ROWS).max(1).next_power_of_two();
    let share = total.div_ceil(splits);
    let share = (share + share.isqrt() * 4).min(total);
    let capacity = share.saturating_mul(2).max(64).next_power_of_two();
    let mut working = memory.reservation();
    working.grow(width(
        capacity * size_of::<u32>()
            + share * (size_of::<i64>() * 2)
            + if splits > 1 { total * (size_of::<i64>() + size_of::<u32>()) } else { 0 },
    ))?;
    reserving.stop(0);
    let mut split_runs;
    let parts = if splits == 1 {
        runs.as_ref()
    } else {
        let timing = stage::Timing::start(Stage::Merge);
        split_runs = buffer::with_capacity(splits, &mut working)?;
        split_runs.resize_with(splits, || Run {
            keys: Vec::with_capacity(share),
            weights: Vec::with_capacity(share),
            held: None,
        });
        for run in runs.drain() {
            for (&key, &weight) in run.keys.iter().zip(&run.weights) {
                split_runs[split(hash(key), splits)].push(key, weight);
            }
        }
        drop(runs);
        timing.stop(0);
        &split_runs
    };
    let timing = stage::Timing::start(Stage::Fold);
    let mut buckets: Vec<u32> = Vec::with_capacity(capacity);
    let mut keys: Vec<i64> = Vec::with_capacity(share);
    let mut counts: Vec<i64> = Vec::with_capacity(share);
    let mut output = Vec::new();
    // Without splitting, the runs of every instance are one split between them and share a table.
    let groups_of = |parts: &[Run]| parts.iter().map(Run::len).sum::<usize>();
    for batch in parts.chunks(if splits == 1 { parts.len() } else { 1 }) {
        let rows = groups_of(batch);
        let size = rows.saturating_mul(2).max(64).next_power_of_two();
        let mask = size - 1;
        buckets.clear();
        buckets.resize(size, EMPTY);
        keys.clear();
        counts.clear();
        for run in batch {
            for (&key, &weight) in run.keys.iter().zip(&run.weights) {
                let mut at = hash(key) as usize & mask;
                loop {
                    let slot = buckets[at];
                    if slot == EMPTY {
                        buckets[at] = u32::try_from(keys.len())
                            .map_err(|_| Error::internal("a counted radix split is too large"))?;
                        keys.push(key);
                        counts.push(i64::from(weight));
                        break;
                    }
                    if keys[slot as usize] == key {
                        counts[slot as usize] += i64::from(weight);
                        break;
                    }
                    at = (at + 1) & mask;
                }
            }
        }
        for slot in largest(keys.len(), bound, |slot| counts[slot]) {
            output.push((keys[slot], counts[slot]));
        }
    }
    timing.stop(0);
    Ok(output)
}

fn width(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

fn poisoned<T>(_: T) -> Error {
    Error::internal("a counted radix exchange lock was poisoned")
}

#[cfg(test)]
mod tests {
    use std::sync::OnceLock;
    use std::sync::atomic::Ordering;

    use super::{Exchange, Local, Run, SHIFT, count_partition, counted_chunk, hash, width};
    use brew_common::{ErrorCode, LogicalType, Memory, Result, Value};
    use brew_vector::Vector;

    #[test]
    fn pending_key_spans_chunks_and_owns_its_capacity_until_drop() -> Result<()> {
        let memory = Memory::unlimited();
        let slot = OnceLock::new();
        let mut local = Local::new(&memory);
        let keys = Vector::constant(LogicalType::BigInt, Value::BigInt(7), 3);
        for _ in 0..2 {
            Exchange::buffer(&slot, &LogicalType::BigInt, &keys, 3, &mut local)?;
        }
        assert_eq!(memory.used(), width(super::PARTITIONS * size_of::<Run>()));
        let exchange = slot.into_inner().unwrap();
        exchange.combine(local)?;
        assert_eq!(exchange.records()?, 1);
        {
            let partitions = exchange.partitions.seal()?;
            let claimed = partitions.take((hash(7) >> SHIFT) as usize)?;
            let runs = claimed.as_ref();
            assert_eq!(runs[0].keys, [7]);
            assert_eq!(runs[0].weights, [6]);
            drop(partitions);
            assert_eq!(memory.used(), width(runs[0].footprint() + size_of::<Run>()));
        }
        assert_eq!(memory.used(), 0, "the exchange outlives the claimed run");
        Ok(())
    }

    #[test]
    fn a_full_run_cannot_publish_a_tail_that_exceeds_the_budget() -> Result<()> {
        // Alternate two keys routed to the same partition. Fill its initial capacity
        // exactly, leaving one more key pending and a NULL in the local count.
        let other = (1..).find(|&k| hash(k) >> SHIFT == hash(0) >> SHIFT).unwrap();
        let mut run = Run::default();
        run.push(0, 1);
        let capacity = run.keys.capacity().min(run.weights.capacity());
        let limit = width(run.footprint() + super::PARTITIONS * size_of::<Run>());
        let memory = Memory::with_limit(limit);
        let mut values = vec![Value::Null];
        values.extend((0..=capacity).map(|i| Value::BigInt(if i % 2 == 0 { 0 } else { other })));
        let keys = Vector::from_values(LogicalType::BigInt, &values)?;
        let mut local = Local::new(&memory);
        let slot = OnceLock::new();
        Exchange::buffer(&slot, &LogicalType::BigInt, &keys, values.len(), &mut local)?;
        assert_eq!(memory.used(), limit);
        let exchange = slot.into_inner().unwrap();
        let error = exchange.combine(local).unwrap_err();
        assert_eq!(error.code(), ErrorCode::OutOfMemory);
        assert_eq!(exchange.records().unwrap_err(), error);
        assert_eq!(exchange.nulls.load(Ordering::Relaxed), 0);
        assert_eq!(memory.used(), 0);
        Ok(())
    }

    #[test]
    fn late_count_tail_cannot_replace_an_earlier_cancellation() -> Result<()> {
        let parent = Memory::unlimited();
        let _other = parent.reserve(173)?;
        let memory = brew_common::memory::MemoryControl::new(None, Some(&parent));
        let slot = OnceLock::new();
        let keys = Vector::constant(LogicalType::BigInt, Value::BigInt(7), 3);
        let mut late = Local::new(&memory);
        Exchange::buffer(&slot, &LogicalType::BigInt, &keys, 3, &mut late)?;
        let mut done = Local::new(&memory);
        Exchange::buffer(&slot, &LogicalType::BigInt, &keys, 3, &mut done)?;
        let exchange = slot.into_inner().unwrap();
        exchange.combine(done)?;
        let first = brew_common::Error::interrupt("cancelled while counting");
        exchange.abort(&first);
        memory.set_limit(Some(0));
        assert_eq!(exchange.combine(late).unwrap_err(), first);
        assert_eq!(memory.used(), 0);
        assert_eq!(parent.used(), 173);
        Ok(())
    }

    #[test]
    fn a_failed_finish_drops_claimed_and_unclaimed_runs() -> Result<()> {
        let memory = Memory::unlimited();
        let slot = OnceLock::new();
        for value in 0..20 {
            let keys = Vector::constant(LogicalType::BigInt, Value::BigInt(value), 5);
            let mut local = Local::new(&memory);
            Exchange::buffer(&slot, &LogicalType::BigInt, &keys, 5, &mut local)?;
            slot.get().unwrap().combine(local)?;
        }
        let exchange = slot.into_inner().unwrap();
        assert_eq!(exchange.records()?, 20);
        assert!(memory.used() > 0);
        let error = exchange
            .finish(&brew_pipeline::Lease::alone(), 1, 3, &memory.child(Some(0)))
            .unwrap_err();
        assert_eq!(error.code(), ErrorCode::OutOfMemory);
        assert_eq!(memory.used(), 0);
        Ok(())
    }

    #[test]
    fn denied_scatter_does_not_allocate_a_run() {
        for limit in [0, width(super::PARTITIONS * size_of::<Run>())] {
            let memory = Memory::with_limit(limit);
            let mut local = Local::new(&memory);
            let keys = Vector::sequence(1, 1, 2);
            let error =
                Exchange::buffer(&OnceLock::new(), &LogicalType::BigInt, &keys, 2, &mut local)
                    .unwrap_err();
            assert_eq!(error.code(), ErrorCode::OutOfMemory);
            assert!(local.runs.iter().all(|run| run.footprint() == 0));
            assert_eq!(memory.peak(), limit);
            drop(local);
            assert_eq!(memory.used(), 0);
        }
    }

    #[test]
    fn null_only_input_needs_no_run_capacity() -> Result<()> {
        let memory = Memory::unlimited();
        let mut local = Local::new(&memory);
        let slot = OnceLock::new();
        let keys = Vector::constant(LogicalType::BigInt, Value::Null, 4);
        Exchange::buffer(&slot, &LogicalType::BigInt, &keys, 4, &mut local)?;
        let exchange = slot.into_inner().unwrap();
        exchange.combine(local)?;
        assert_eq!(exchange.records()?, 0);
        assert_eq!(exchange.nulls.load(Ordering::Relaxed), 4);
        assert_eq!(
            memory.used(),
            width(super::PARTITIONS * size_of::<Option<super::Partition<Run>>>())
        );
        drop(exchange);
        assert_eq!(memory.used(), 0);
        Ok(())
    }

    #[test]
    fn counted_columns_restore_each_signed_key_width_and_extremes() {
        for (ty, low, high) in [
            (LogicalType::TinyInt, i64::from(i8::MIN), i64::from(i8::MAX)),
            (LogicalType::SmallInt, i64::from(i16::MIN), i64::from(i16::MAX)),
            (LogicalType::Integer, i64::from(i32::MIN), i64::from(i32::MAX)),
            (LogicalType::BigInt, i64::MIN, i64::MAX),
        ] {
            let chunk = counted_chunk(&ty, &[(low, 3), (high, 7)]).expect("typed columns");
            assert_eq!(chunk.types(), vec![ty.clone(), LogicalType::BigInt]);
            for (row, value, count) in [(0, low, 3), (1, high, 7)] {
                assert_eq!(
                    chunk.column(0).expect("keys").value_at(row),
                    crate::operators::aggregate::sink::signed_value(&ty, value).expect("typed key")
                );
                assert_eq!(chunk.column(1).expect("counts").value_at(row), Value::BigInt(count));
            }
        }
    }

    #[test]
    fn a_counted_partition_adds_weights_and_keeps_the_largest() {
        let memory = Memory::unlimited();
        let mut first = Run::default();
        let mut second = Run::default();
        for key in 0..40_000_i64 {
            first.push(key, 1);
        }
        first.push(7, 5);
        second.push(7, 2);
        second.push(-3, 9);
        second.push(40_001, 3);
        let partitions = super::PartitionedRuns::new(1, Run::len, &memory);
        partitions.combine(vec![first]).unwrap();
        partitions.combine(vec![second]).unwrap();
        let runs = partitions.seal().unwrap().take(0).unwrap();
        let mut kept = count_partition(runs, 3, &memory).expect("counted");
        kept.sort_by_key(|&(key, count)| (std::cmp::Reverse(count), key));
        assert_eq!(&kept[..3], &[(-3, 9), (7, 8), (40_001, 3)]);
    }
}
