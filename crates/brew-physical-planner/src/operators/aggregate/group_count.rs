//! Radix ownership for `COUNT(*)` grouped by one signed integer and cut down by a TopN.
//!
//! `GROUP BY UserID ORDER BY COUNT(*) DESC LIMIT 10` is the query this is for. It has millions of
//! groups, most of them seen a handful of times, and the general table spent its time probing and
//! growing a table of boxed keys and per group states that did not fit in any cache. All the query
//! needs per group is one number, so each record carries an eight byte hashed key and a four byte
//! weight. A flat table counts them once every instance is done.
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
use brew_vector::{Chunk, Data, Form, VECTOR_SIZE, Vector};

use super::buffer;
use crate::operators::aggregate::pairs::{PARTITIONS, in_parallel};
use crate::operators::aggregate::signed::SignedBlock;
use crate::operators::aggregate::sink::select_largest;
use crate::operators::common::partition::{Partition, PartitionedRuns};

/// How many records one split of a partition is sized to hold. See [`crate::operators::aggregate::sink`]'s
/// `FIXED_SPLIT_ROWS`, which this is the same number as for a record of about the same size.
const SPLIT_ROWS: usize = 16_384;

/// How far a key's hash is shifted to pick its radix partition out of the top bits.
const SHIFT: u32 = u64::BITS - PARTITIONS.ilog2();

/// The bucket value that says a bucket is free.
const EMPTY: u32 = u32::MAX;

/// For a single signed integer the full hash is a permutation of all 64-bit values.
/// Store it in place of the key so sizing, repartitioning and probing can all
/// reuse the scatter hash. Only selected groups need the original integer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct HashedKey(u64);

// Keep the one-word permutation matching spread(mix(0, key)) beside its inverse.
// A future change to the general hash must not silently break key recovery.
const MULTIPLIER: u64 = 0x517c_c1b7_2722_0a95;
const INVERSE: u64 = 0x2040_003d_7809_70bd;
const _: () = assert!(MULTIPLIER.wrapping_mul(INVERSE) == 1);

impl HashedKey {
    #[inline]
    fn new(key: i64) -> Self {
        let x = (key as u64).wrapping_mul(MULTIPLIER);
        let y = (x ^ (x >> 32)).wrapping_mul(MULTIPLIER);
        Self(y ^ (y >> 29))
    }

    #[inline]
    fn decode(self) -> i64 {
        // Undo each xor with all multiples of its shift below 64 bits.
        let y = self.0 ^ (self.0 >> 29) ^ (self.0 >> 58);
        let x = y.wrapping_mul(INVERSE);
        (x ^ (x >> 32)).wrapping_mul(INVERSE) as i64
    }

    #[inline]
    fn partition(self) -> usize {
        (self.0 >> SHIFT) as usize
    }

    /// Use bits between the radix partition and the probe table index.
    #[inline]
    fn split(self, splits: usize) -> usize {
        (self.0 >> 40) as usize & (splits - 1)
    }
}

/// Keys and how many rows each stands for, one run per instance and partition.
#[derive(Debug, Default)]
struct Run {
    keys: Vec<HashedKey>,
    weights: Vec<u32>,
    // A scattered run and a split each own their two column allocations.
    held: Option<Reservation>,
}

impl Run {
    fn push(&mut self, key: HashedKey, weight: u32) {
        debug_assert!(self.len() < self.keys.capacity().min(self.weights.capacity()));
        self.keys.push(key);
        self.weights.push(weight);
    }

    fn reserve(&mut self, capacity: usize, memory: &Memory) -> Result<()> {
        let held = self.held.get_or_insert_with(|| memory.reservation());
        if self.keys.capacity() < capacity {
            buffer::set_capacity(&mut self.keys, capacity, held)?;
        }
        if self.weights.capacity() < capacity {
            buffer::set_capacity(&mut self.weights, capacity, held)?;
        }
        Ok(())
    }

    fn len(&self) -> usize {
        self.keys.len()
    }

    #[cfg(test)]
    fn footprint(&self) -> usize {
        self.keys.capacity() * size_of::<HashedKey>() + self.weights.capacity() * size_of::<u32>()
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
    /// The key of the run of rows still being counted and how many rows it has so far.
    pending: Option<(i64, u32)>,
    nulls: i64,
    block: SignedBlock,
    scratch: Reservation,
    memory: Memory,
}

impl Local {
    pub(crate) fn new(memory: &Memory) -> Self {
        Self {
            used: false,
            runs: Vec::new(),
            scratch: memory.reservation(),
            pending: None,
            nulls: 0,
            block: SignedBlock::default(),
            memory: memory.clone(),
        }
    }

    pub(crate) fn used(&self) -> bool {
        self.used
    }
}

#[inline]
fn scatter(runs: &mut [Run], key: i64, weight: u32, memory: &Memory) -> Result<()> {
    let key = HashedKey::new(key);
    let run = &mut runs[key.partition()];
    if run.len() == run.keys.capacity().min(run.weights.capacity()) {
        run.reserve(run.len().saturating_mul(2).max(4), memory)?;
    }
    run.push(key, weight);
    Ok(())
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
            local.runs = buffer::with_capacity(PARTITIONS, &mut local.scratch)?;
            local.runs.resize_with(PARTITIONS, Run::default);
        }
        let timing = stage::Timing::start(Stage::Scatter);
        // A complete run already has the weight we'd recover by expanding it and
        // comparing consecutive rows. A prefix or an outer validity mask can cut
        // through a run, so leave those to the ordinary row reader.
        let (key, ends) = match key.run_parts() {
            Some((ends, values)) if rows == key.len() && !key.validity().has_nulls(rows) => {
                (values, Some(ends))
            }
            _ => (key, None),
        };
        let len = ends.map_or(rows, <[u32]>::len);
        let (values, nulled) = if key.form() == Form::Flat
            && let Some(Data::Int64(data)) = key.data()
            && len <= key.len()
            && let Some(values) = data.as_slice().get(..len)
        {
            (values, !key.none_null())
        } else {
            local.block.read_reserved(len, key, &mut local.scratch)?;
            (local.block.cut(len)?, local.block.nulled())
        };
        let mut pending = local.pending.take();
        let mut previous = 0;
        for (row, &value) in values.iter().enumerate() {
            let weight = if let Some(ends) = ends {
                let end = ends[row];
                let weight = end - previous;
                previous = end;
                weight
            } else {
                1
            };
            if nulled && key.is_null_at(row) {
                local.nulls += i64::from(weight);
                continue;
            }
            pending = match pending {
                Some((held, count)) if held == value => {
                    if let Some(total) = count.checked_add(weight) {
                        Some((held, total))
                    } else {
                        // Split at exactly the same row as the expanded input.
                        scatter(&mut local.runs, held, u32::MAX, &local.memory)?;
                        Some((held, weight - (u32::MAX - count)))
                    }
                }
                Some((held, count)) => {
                    scatter(&mut local.runs, held, count, &local.memory)?;
                    Some((value, weight))
                }
                None => Some((value, weight)),
            };
        }
        local.pending = pending;
        local.used = true;
        timing.stop(0);
        Ok(())
    }

    /// Hands one instance's runs over, by move.
    pub(crate) fn combine(&self, mut local: Local) -> Result<()> {
        if let Some((key, weight)) = local.pending.take() {
            scatter(&mut local.runs, key, weight, &local.memory)
                .map_err(|error| self.partitions.abort(error))?;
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
            charge
                .grow(width(size_of::<Chunk>() + 2 * (size_of::<Vector>() + size_of::<Value>())))?;
            let chunk = Chunk::new(vec![
                Vector::constant(self.key.clone(), Value::Null, 1),
                Vector::constant(LogicalType::BigInt, Value::BigInt(nulls), 1),
            ])?;
            debug_assert_eq!(charge.bytes(), width(chunk.footprint()));
            chunks.push(chunk);
        }
        for part in parts {
            for batch in part.groups.chunks(VECTOR_SIZE) {
                chunks.push(counted_chunk(&self.key, batch, &mut charge)?);
            }
        }
        *self.output.lock().map_err(poisoned)? = Some(charge);
        timing.stop(0);
        Ok(chunks)
    }
}

/// Pack a completed batch directly into columns, without one allocated Value row per group.
fn counted_chunk(
    key: &LogicalType,
    groups: &[(i64, i64)],
    held: &mut Reservation,
) -> Result<Chunk> {
    // The two payloads move into the vectors. Only their headers are additional.
    let before = held.bytes();
    held.grow(width(size_of::<Chunk>() + 2 * size_of::<Vector>()))?;
    let values = groups.iter().map(|&(value, _)| value);
    let data = match key {
        LogicalType::TinyInt => Data::Int8(collect_column(values.map(|v| v as i8), held)?.into()),
        LogicalType::SmallInt => {
            Data::Int16(collect_column(values.map(|v| v as i16), held)?.into())
        }
        LogicalType::Integer => Data::Int32(collect_column(values.map(|v| v as i32), held)?.into()),
        LogicalType::BigInt => Data::Int64(collect_column(values, held)?.into()),
        _ => return Err(Error::internal("a counted exchange has a nonsigned key")),
    };
    let keys = Vector::flat(key.clone(), data)?;
    let counts = collect_column(groups.iter().map(|&(_, count)| count), held)?;
    let counts = Vector::flat(LogicalType::BigInt, Data::Int64(counts.into()))?;
    let chunk = Chunk::new(vec![keys, counts])?;
    debug_assert_eq!(held.bytes() - before, width(chunk.footprint()));
    Ok(chunk)
}

fn collect_column<T>(
    values: impl ExactSizeIterator<Item = T>,
    held: &mut Reservation,
) -> Result<Vec<T>> {
    let mut out = buffer::with_capacity(values.len(), held)?;
    out.extend(values);
    Ok(out)
}

/// The selected groups outlive their partition until the emitter packs them.
#[derive(Debug)]
struct SelectedGroups {
    groups: Vec<(i64, i64)>,
    held: Reservation,
}

fn count_partition(
    mut runs: Partition<Run>,
    bound: usize,
    memory: &Memory,
) -> Result<SelectedGroups> {
    let mut output = SelectedGroups { groups: Vec::new(), held: memory.reservation() };
    let total: usize = runs.as_ref().iter().map(Run::len).sum();
    let splits = (total / SPLIT_ROWS).max(1).next_power_of_two();
    if splits == 1 {
        count_split(runs, total, bound, memory, &mut output)?;
        return Ok(output);
    }

    // Count destinations before copying. Skew can put every record in one split.
    let timing = stage::Timing::start(Stage::Merge);
    let mut directory = memory.reservation();
    let mut parts = buffer::with_capacity(splits, &mut directory)?;
    {
        let mut scratch = memory.reservation();
        let mut sizes = buffer::with_capacity(splits, &mut scratch)?;
        sizes.resize(splits, 0_usize);
        for run in runs.as_ref() {
            for &key in &run.keys {
                sizes[key.split(splits)] += 1;
            }
        }
        for size in sizes {
            let mut part = Run::default();
            part.reserve(size, memory)?;
            parts.push(part);
        }
    }
    for run in runs.drain() {
        for (&key, &weight) in run.keys.iter().zip(&run.weights) {
            parts[key.split(splits)].push(key, weight);
        }
    }
    drop(runs);
    timing.stop(0);
    for part in parts {
        let rows = part.len();
        count_split([part], rows, bound, memory, &mut output)?;
    }
    Ok(output)
}

/// All the original runs together, or a single repartitioned run.
fn count_split(
    batch: impl AsRef<[Run]>,
    rows: usize,
    bound: usize,
    memory: &Memory,
    output: &mut SelectedGroups,
) -> Result<()> {
    debug_assert_eq!(rows, batch.as_ref().iter().map(Run::len).sum::<usize>());
    if rows == 0 {
        return Ok(());
    }
    let reserving = stage::Timing::start(Stage::Reserve);
    let size = rows
        .saturating_mul(2)
        .max(64)
        .checked_next_power_of_two()
        .ok_or_else(|| Error::out_of_memory("a counted radix split is too large"))?;
    let mask = size - 1;
    let mut probing = memory.reservation();
    let mut buckets = buffer::with_capacity(size, &mut probing)?;
    buckets.resize(size, EMPTY);
    let mut working = memory.reservation();
    let mut keys = buffer::with_capacity(rows, &mut working)?;
    let mut counts = buffer::with_capacity(rows, &mut working)?;
    reserving.stop(0);
    let timing = stage::Timing::start(Stage::Fold);
    for run in batch.as_ref() {
        for (&key, &weight) in run.keys.iter().zip(&run.weights) {
            let mut at = key.0 as usize & mask;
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
    drop(batch);
    drop(buckets);
    drop(probing);

    let mut slots = memory.reservation();
    let mut best = buffer::with_capacity(bound.min(keys.len()), &mut slots)?;
    select_largest(&mut best, keys.len(), bound, |slot| counts[slot]);
    for slot in best {
        buffer::push(&mut output.groups, (keys[slot].decode(), counts[slot]), &mut output.held)?;
    }
    timing.stop(0);
    Ok(())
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

    use super::{Exchange, HashedKey, Local, Run, count_partition, counted_chunk, width};
    use brew_common::{ErrorCode, LogicalType, Memory, Result, Value};
    use brew_vector::Vector;

    #[test]
    fn hashed_keys_preserve_the_integer_and_its_routing_bits() {
        use crate::operators::common::key::{mix, spread};

        let bits = (0..64).map(|bit| 1_i64 << bit);
        for key in bits.flat_map(|bit| [bit, !bit]).chain([0, -1]) {
            let hashed = HashedKey::new(key);
            assert_eq!(hashed.0, spread(mix(0, key as u64)));
            assert_eq!(hashed.decode(), key);
        }
    }

    #[test]
    fn split_counts_keep_colliding_keys_separate_and_nulls_out_of_the_table() -> Result<()> {
        // Same partition and probe bucket. The last key goes to the other split.
        let first = HashedKey::new(i64::MIN);
        let second = HashedKey(first.0 ^ (1 << 32)).decode();
        let third = HashedKey(first.0 ^ (1 << 40)).decode();
        let pattern = [
            Value::BigInt(i64::MIN),
            Value::BigInt(second),
            Value::Null,
            Value::BigInt(i64::MIN),
            Value::BigInt(third),
        ];
        let values: Vec<_> = (0..1024).flat_map(|_| pattern.clone()).collect();
        let keys = Vector::from_values(LogicalType::BigInt, &values)?;
        let memory = Memory::unlimited();
        let slot = OnceLock::new();
        for _ in 0..2 {
            let mut local = Local::new(&memory);
            for _ in 0..4 {
                Exchange::buffer(&slot, &LogicalType::BigInt, &keys, values.len(), &mut local)?;
            }
            slot.get().unwrap().combine(local)?;
        }
        let exchange = slot.into_inner().unwrap();
        assert_eq!(exchange.records()?, super::SPLIT_ROWS * 2);
        let chunks = exchange.finish(&brew_pipeline::Lease::alone(), 1, 2, &memory)?;
        assert_eq!(chunks[0].value_at(0, 0), Value::Null);
        assert_eq!(chunks[0].value_at(0, 1), Value::BigInt(8192));
        let mut groups = Vec::new();
        for chunk in &chunks[1..] {
            for row in 0..chunk.len() {
                let (Value::BigInt(key), Value::BigInt(count)) =
                    (chunk.value_at(row, 0), chunk.value_at(row, 1))
                else {
                    panic!("expected integer key and count")
                };
                groups.push((key, count));
            }
        }
        groups.sort_unstable();
        let mut expected = [(i64::MIN, 16_384), (second, 8192), (third, 8192)];
        expected.sort_unstable();
        assert_eq!(groups, expected);
        drop(chunks);
        drop(exchange);
        assert_eq!(memory.used(), 0);
        Ok(())
    }

    #[test]
    fn flat_keys_and_run_values_share_the_input_without_expanding_nulls() -> Result<()> {
        let memory = Memory::with_limit(width(super::PARTITIONS * size_of::<Run>()));
        let slot = OnceLock::new();
        let mut local = Local::new(&memory);
        let ty = LogicalType::BigInt;
        let values =
            Vector::from_values(ty.clone(), &[Value::BigInt(-7), Value::Null, Value::BigInt(-7)])?;
        let runs = Vector::runs(vec![2, 5, 9], values.clone())?;
        Exchange::buffer(&slot, &ty, &values, 3, &mut local)?;
        Exchange::buffer(&slot, &ty, &runs, 9, &mut local)?;
        assert_eq!(local.pending, Some((-7, 8)));
        assert_eq!(local.nulls, 4);
        assert_eq!(memory.used(), width(super::PARTITIONS * size_of::<Run>()));
        drop(local);
        assert_eq!(memory.used(), 0);
        Ok(())
    }

    #[test]
    fn a_run_cut_by_a_prefix_or_outer_nulls_counts_only_visible_rows() -> Result<()> {
        let memory = Memory::unlimited();
        let slot = OnceLock::new();
        let mut local = Local::new(&memory);
        let ty = LogicalType::Integer;
        let values = Vector::from_values(ty.clone(), &[Value::Integer(9), Value::Integer(-3)])?;
        let runs = Vector::runs(vec![3, 8], values)?;
        Exchange::buffer(&slot, &ty, &runs, 5, &mut local)?;
        assert_eq!(local.pending, Some((-3, 2)));
        let masked = runs.clone().with_validity(brew_vector::Validity::AllInvalid);
        Exchange::buffer(&slot, &ty, &masked, 8, &mut local)?;
        Exchange::buffer(&slot, &ty, &runs.slice(4, 4)?, 4, &mut local)?;
        assert_eq!(local.pending, Some((-3, 6)));
        assert_eq!(local.nulls, 8);
        let exchange = slot.into_inner().unwrap();
        exchange.combine(local)?;
        assert_eq!(exchange.records()?, 2);
        let out = exchange.finish(&brew_pipeline::Lease::alone(), 1, 2, &memory)?;
        let mut counts: Vec<_> = out
            .iter()
            .flat_map(|chunk| {
                (0..chunk.len()).map(|row| chunk.column(1).unwrap().signed_at(row).unwrap())
            })
            .collect();
        counts.sort_unstable();
        assert_eq!(counts, [3, 6, 8]);
        Ok(())
    }

    #[test]
    fn a_run_crossing_the_weight_limit_keeps_the_full_count() -> Result<()> {
        let memory = Memory::unlimited();
        let slot = OnceLock::new();
        let mut local = Local::new(&memory);
        let ty = LogicalType::BigInt;
        let values = Vector::from_values(ty.clone(), &[Value::BigInt(42)])?;
        let runs = Vector::runs(vec![5], values)?;
        local.pending = Some((42, u32::MAX - 1));
        Exchange::buffer(&slot, &ty, &runs, 5, &mut local)?;
        assert_eq!(local.pending, Some((42, 4)));
        let exchange = slot.into_inner().unwrap();
        exchange.combine(local)?;
        assert_eq!(exchange.records()?, 2);
        let out = exchange.finish(&brew_pipeline::Lease::alone(), 1, 1, &memory)?;
        assert_eq!(out[0].value_at(0, 1), Value::BigInt(i64::from(u32::MAX) + 4));
        Ok(())
    }

    #[test]
    fn empty_count_partition_needs_no_split_budget() -> Result<()> {
        let memory = Memory::unlimited();
        let partitions = super::PartitionedRuns::new(1, Run::len, &memory);
        let runs = partitions.seal()?.take(0)?;
        let workspace = memory.child(Some(0));
        let out = count_partition(runs, 10, &workspace)?;
        assert!(out.groups.is_empty());
        assert_eq!(memory.used(), 0);
        Ok(())
    }

    #[test]
    fn pending_key_spans_chunks_and_owns_its_capacity_until_drop() -> Result<()> {
        let memory = Memory::unlimited();
        let slot = OnceLock::new();
        let mut local = Local::new(&memory);
        let keys = Vector::constant(LogicalType::BigInt, Value::BigInt(7), 3);
        for _ in 0..2 {
            Exchange::buffer(&slot, &LogicalType::BigInt, &keys, 3, &mut local)?;
        }
        assert_eq!(memory.used(), width(super::PARTITIONS * size_of::<Run>() + 3 * 8));
        let exchange = slot.into_inner().unwrap();
        exchange.combine(local)?;
        assert_eq!(exchange.records()?, 1);
        {
            let partitions = exchange.partitions.seal()?;
            let claimed = partitions.take(HashedKey::new(7).partition())?;
            let runs = claimed.as_ref();
            assert_eq!(runs[0].keys, [HashedKey::new(7)]);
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
        let other = (1..)
            .find(|&k| HashedKey::new(k).partition() == HashedKey::new(0).partition())
            .unwrap();
        let capacity = 4;
        let limit = width(capacity * 12 + super::PARTITIONS * size_of::<Run>());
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
    fn replacing_count_columns_charges_only_the_live_allocations() -> Result<()> {
        // Four keys and weights plus eight new keys. By the time the
        // weights grow, the old keys have been released.
        let peak = 4 * 12 + 8 * 8;
        for limit in [peak - 1, peak] {
            let memory = Memory::with_limit(limit);
            let mut run = Run::default();
            run.reserve(4, &memory)?;
            for key in 0..4 {
                run.push(HashedKey::new(key), 1);
            }
            let result = run.reserve(8, &memory);
            if limit < peak {
                assert_eq!(result.unwrap_err().code(), ErrorCode::OutOfMemory);
                assert_eq!(memory.used(), 48);
            } else {
                result?;
                assert_eq!(memory.peak(), peak);
                assert_eq!(memory.used(), 96);
            }
            assert_eq!(run.keys, [0, 1, 2, 3].map(HashedKey::new));
            assert_eq!(run.weights, [1; 4]);
            drop(run);
            assert_eq!(memory.used(), 0);
        }
        Ok(())
    }

    #[test]
    fn skewed_count_split_charges_source_copy_and_table_in_separate_phases() -> Result<()> {
        let rows = super::SPLIT_ROWS * 2;
        // All keys go to one radix partition and its first split.
        let keys: Vec<_> = (0..)
            .filter(|&k| HashedKey::new(k).partition() == 0 && HashedKey::new(k).split(2) == 0)
            .take(rows)
            .collect();
        let descriptor = size_of::<Run>();
        let source = rows * 12 + descriptor;
        let copying = source + 2 * descriptor + 2 * size_of::<usize>() + rows * 12;
        let probing = 2 * descriptor + rows * (12 + 2 * 4 + 16);
        let parent = Memory::unlimited();
        let _other = parent.reserve(173)?;
        for limit in [copying - 1, copying, probing - 1, probing] {
            let memory = brew_common::memory::MemoryControl::new(None, Some(&parent));
            let mut run = Run::default();
            run.reserve(rows, &memory)?;
            for &key in &keys {
                run.push(HashedKey::new(key), 1);
            }
            let parts = super::PartitionedRuns::new(1, Run::len, &memory);
            parts.combine(vec![run])?;
            let partition = parts.seal()?.take(0)?;
            assert_eq!(memory.used(), width(source));
            memory.forget_peak();
            memory.set_limit(Some(width(limit)));
            let result = count_partition(partition, 1, &memory);
            if limit < probing {
                assert_eq!(result.unwrap_err().code(), ErrorCode::OutOfMemory);
                // First refusal is the target weight vector. At the copy
                // boundary, the first failure is instead a table allocation.
                let last = if limit < copying {
                    copying - rows * 4
                } else if limit == copying {
                    copying
                } else {
                    probing - rows * 8
                };
                assert_eq!(memory.peak(), width(last));
            } else {
                let output = result?;
                assert_eq!(memory.peak(), width(probing));
                assert_eq!(output.groups, [(keys[0], 1)]);
                assert_eq!(memory.used(), width(output.groups.capacity() * 16));
            }
            assert_eq!(memory.used(), 0);
            assert_eq!(parent.used(), 173);
        }
        Ok(())
    }

    #[test]
    fn count_selection_holds_both_output_buffers_only_during_growth() -> Result<()> {
        // Nine groups keep the source and probe table smaller than the
        // eight-to-sixteen slot replacement. The source has gone by then.
        let peak = 9 * (16 + size_of::<usize>()) + (8 + 16) * 16;
        for limit in [peak - 1, peak] {
            let memory = Memory::with_limit(width(limit));
            let mut run = Run::default();
            run.reserve(9, &memory)?;
            for key in 0..9 {
                run.push(HashedKey::new(key), 1);
            }
            let mut out = super::SelectedGroups { groups: Vec::new(), held: memory.reservation() };
            let result = super::count_split([run], 9, 9, &memory, &mut out);
            if limit < peak {
                assert_eq!(result.unwrap_err().code(), ErrorCode::OutOfMemory);
                assert_eq!(out.groups.len(), 8);
            } else {
                result?;
                assert_eq!(memory.peak(), width(peak));
                assert_eq!(out.groups.len(), 9);
            }
            assert_eq!(memory.used(), width(out.groups.capacity() * 16));
            drop(out);
            assert_eq!(memory.used(), 0);
        }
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
    fn count_finish_holds_selected_rows_until_packing_even_on_failure() -> Result<()> {
        let pool = brew_pipeline::Pool::new(4);
        let values = Vector::from_values(LogicalType::BigInt, &[Value::Null, Value::BigInt(7)])?;
        let parent = Memory::unlimited();
        let _other = parent.reserve(173)?;
        let headers = size_of::<brew_vector::Chunk>() + 2 * size_of::<Vector>();
        let chunks = 2 * headers + 2 * size_of::<Value>() + 16;
        let peak = width(chunks + 4 * 16);
        for degree in [1, 4] {
            let threads = pool.lease_all(degree);
            assert_eq!(threads.degree(), degree);
            for limit in [peak - 1, peak] {
                let memory = parent.child(None);
                let slot = OnceLock::new();
                for _ in 0..4 {
                    let mut local = Local::new(&memory);
                    Exchange::buffer(&slot, &LogicalType::BigInt, &values, 2, &mut local)?;
                    slot.get().unwrap().combine(local)?;
                }
                let exchange = slot.into_inner().unwrap();
                let workspace = memory.child(Some(limit));
                let result = exchange.finish(&threads, degree, 1, &workspace);
                if limit < peak {
                    assert_eq!(result.unwrap_err().code(), ErrorCode::OutOfMemory);
                    assert!(exchange.output.lock().unwrap().is_none());
                    assert_eq!(memory.used(), 0);
                } else {
                    let out = result?;
                    assert_eq!(out.len(), 2);
                    assert_eq!(out[0].value_at(0, 0), Value::Null);
                    assert_eq!(out[1].value_at(0, 0), Value::BigInt(7));
                    for chunk in &out {
                        assert_eq!(chunk.value_at(0, 1), Value::BigInt(4));
                    }
                    assert_eq!(workspace.peak(), peak);
                    assert_eq!(memory.used(), width(chunks));
                }
                drop(exchange);
                assert_eq!(parent.used(), 173);
            }
        }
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
        let directory = width(super::PARTITIONS * size_of::<Run>());
        for limit in [0, directory, directory + 16] {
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
            let memory = Memory::unlimited();
            let mut held = memory.reservation();
            let chunk =
                counted_chunk(&ty, &[(low, 3), (high, 7)], &mut held).expect("typed columns");
            assert_eq!(memory.peak(), width(chunk.footprint()));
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
        first.reserve(40_001, &memory).unwrap();
        second.reserve(3, &memory).unwrap();
        for key in 0..40_000_i64 {
            first.push(HashedKey::new(key), 1);
        }
        first.push(HashedKey::new(7), 5);
        second.push(HashedKey::new(7), 2);
        second.push(HashedKey::new(-3), 9);
        second.push(HashedKey::new(40_001), 3);
        let partitions = super::PartitionedRuns::new(1, Run::len, &memory);
        partitions.combine(vec![first]).unwrap();
        partitions.combine(vec![second]).unwrap();
        let runs = partitions.seal().unwrap().take(0).unwrap();
        let mut kept = count_partition(runs, 3, &memory).expect("counted");
        kept.groups.sort_by_key(|&(key, count)| (std::cmp::Reverse(count), key));
        assert_eq!(&kept.groups[..3], &[(-3, 9), (7, 8), (40_001, 3)]);
    }
}
