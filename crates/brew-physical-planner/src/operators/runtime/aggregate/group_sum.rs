//! A single exact SUM over a bounded integer key, owned by shared range partitions.
//!
//! Each partition holds one total per possible key, shared by all pipeline instances. Instances
//! decode a chunk once, scatter narrow records, and add them under one lock per nonempty
//! partition. This avoids both a full-range array per instance and repeated hash-state merges.

use std::collections::HashMap;
use std::sync::Mutex;
#[cfg(test)]
use std::sync::TryLockError;
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};

use brew_common::{Error, LogicalType, Memory, Reservation, Result, Stage, stage};
use brew_pipeline::Lease;
use brew_vector::{Chunk, Data, VECTOR_SIZE, Validity, Vector};

use crate::operators::runtime::aggregate::pairs::in_parallel;
use crate::operators::runtime::signed::SignedBlock;

/// 128 range partitions keep each partition's accumulator array under ~200 KiB for 1.5M keys
/// (100% private L2 resident on modern server cores) and let 40+ workers fold in parallel with
/// zero per-chunk mutex contention.
const SUM_PARTITIONS: usize = 128;

#[derive(Clone, Copy, Debug)]
struct Record {
    value: i64,
    place: u32,
    valid: bool,
}

#[derive(Debug)]
struct Totals {
    sums: Vec<i128>,
    flags: Vec<u8>,
    held: Reservation,
}

#[derive(Debug, Default)]
struct Sparse {
    sums: HashMap<Option<i64>, (i128, bool)>,
}

#[derive(Debug)]
pub(crate) struct Exchange {
    key: LogicalType,
    returns: LogicalType,
    low: i64,
    width: usize,
    partitions: Vec<Mutex<Option<Totals>>>,
    runs: Vec<Mutex<Vec<Vec<Record>>>>,
    held_runs: Mutex<Vec<Reservation>>,
    outside: Mutex<Sparse>,
    outside_memory: Mutex<Reservation>,
    output: Mutex<Vec<Reservation>>,
    #[cfg(test)]
    turn: AtomicUsize,
    memory: Memory,
}

#[derive(Debug)]
struct Scratch {
    keys: SignedBlock,
    values: SignedBlock,
    buckets: Vec<Vec<Record>>,
}

#[derive(Debug)]
pub(crate) struct Local {
    scratch: Option<Scratch>,
    held: Reservation,
    decoded: usize,
}

impl Local {
    pub(crate) fn new(memory: &Memory) -> Self {
        Self { scratch: None, held: memory.reservation(), decoded: 0 }
    }
}

impl Exchange {
    pub(crate) fn new(
        key: LogicalType,
        returns: LogicalType,
        low: i64,
        width: usize,
        memory: &Memory,
    ) -> Self {
        Self {
            key,
            returns,
            low,
            width,
            partitions: (0..SUM_PARTITIONS).map(|_| Mutex::new(None)).collect(),
            runs: (0..SUM_PARTITIONS).map(|_| Mutex::new(Vec::new())).collect(),
            held_runs: Mutex::new(Vec::new()),
            outside: Mutex::new(Sparse::default()),
            outside_memory: Mutex::new(memory.reservation()),
            output: Mutex::new(Vec::new()),
            #[cfg(test)]
            turn: AtomicUsize::new(0),
            memory: memory.clone(),
        }
    }

    #[cfg(test)]
    pub(crate) fn count(
        &self,
        key: &Vector,
        argument: &Vector,
        rows: usize,
        local: &mut Local,
    ) -> Result<()> {
        let timing = stage::Timing::start(Stage::Fold);
        if rows > local.decoded {
            local.held.grow(((rows - local.decoded) * 32) as u64)?;
            local.decoded = rows;
        }
        let scratch = local.scratch.get_or_insert_with(|| Scratch {
            keys: SignedBlock::default(),
            values: SignedBlock::default(),
            buckets: (0..SUM_PARTITIONS).map(|_| Vec::new()).collect(),
        });
        let before = scratch.buckets.iter().map(|b| b.capacity()).sum::<usize>();
        for bucket in &mut scratch.buckets {
            bucket.clear();
        }
        scratch.keys.read(rows, key)?;
        scratch.values.read(rows, argument)?;
        let keys = scratch.keys.cut(rows)?;
        let values = scratch.values.cut(rows)?;
        let all_keys = key.none_null();
        let all_values = argument.none_null();
        for (row, (&key_value, &value)) in keys.iter().zip(values).enumerate() {
            let valid_key = all_keys || !key.is_null_at(row);
            let valid_value = all_values || !argument.is_null_at(row);
            let place = key_value.wrapping_sub(self.low) as u64;
            if valid_key && place < self.width as u64 {
                let partition = place as usize & (SUM_PARTITIONS - 1);
                scratch.buckets[partition].push(Record {
                    value,
                    place: (place as usize / SUM_PARTITIONS) as u32,
                    valid: valid_value,
                });
            } else {
                let mut sparse = self.outside.lock().map_err(poisoned)?;
                let group = valid_key.then_some(key_value);
                if !sparse.sums.contains_key(&group) {
                    self.outside_memory.lock().map_err(poisoned)?.grow(128)?;
                }
                let into = sparse.sums.entry(group).or_insert((0, false));
                if valid_value {
                    into.0 = into.0.checked_add(i128::from(value)).ok_or_else(overflowed)?;
                    into.1 = true;
                }
            }
        }
        let after = scratch.buckets.iter().map(|b| b.capacity()).sum::<usize>();
        local.held.grow(((after - before) * size_of::<Record>()) as u64)?;
        let start = self.turn.fetch_add(1, Ordering::Relaxed) & (SUM_PARTITIONS - 1);
        let mut pending = [0; SUM_PARTITIONS];
        let mut deferred = 0;
        for step in 0..SUM_PARTITIONS {
            let at = (start + step) & (SUM_PARTITIONS - 1);
            if scratch.buckets[at].is_empty() {
                continue;
            }
            match self.partitions[at].try_lock() {
                Ok(mut into) => self.fold(at, &scratch.buckets[at], &mut into)?,
                Err(TryLockError::WouldBlock) => {
                    pending[deferred] = at;
                    deferred += 1;
                }
                Err(TryLockError::Poisoned(_)) => return Err(poisoned(())),
            }
        }
        for &at in &pending[..deferred] {
            let mut into = self.partitions[at].lock().map_err(poisoned)?;
            self.fold(at, &scratch.buckets[at], &mut into)?;
        }
        timing.stop(0);
        Ok(())
    }

    /// Lock-free buffered scatter into thread-local partition buckets, handed off once in
    /// [`Self::combine`] and folded in parallel in L2 cache inside [`Self::finish`].
    pub(crate) fn count_buffered(
        &self,
        key: &Vector,
        argument: &Vector,
        rows: usize,
        local: &mut Local,
    ) -> Result<()> {
        let timing = stage::Timing::start(Stage::Fold);
        if rows > local.decoded {
            local.held.grow(((rows - local.decoded) * 32) as u64)?;
            local.decoded = rows;
        }
        let scratch = local.scratch.get_or_insert_with(|| Scratch {
            keys: SignedBlock::default(),
            values: SignedBlock::default(),
            buckets: (0..SUM_PARTITIONS).map(|_| Vec::new()).collect(),
        });
        let before = scratch.buckets.iter().map(|b| b.capacity()).sum::<usize>();
        scratch.keys.read(rows, key)?;
        scratch.values.read(rows, argument)?;
        let keys = scratch.keys.cut(rows)?;
        let values = scratch.values.cut(rows)?;
        let all_keys = key.none_null();
        let all_values = argument.none_null();
        let width = self.width as u64;
        let low = self.low;
        if all_keys && all_values {
            for (&key_value, &value) in keys.iter().zip(values) {
                let place = key_value.wrapping_sub(low) as u64;
                if place < width {
                    let partition = (place as usize) & (SUM_PARTITIONS - 1);
                    scratch.buckets[partition].push(Record {
                        value,
                        place: (place as usize / SUM_PARTITIONS) as u32,
                        valid: true,
                    });
                } else {
                    let mut sparse = self.outside.lock().map_err(poisoned)?;
                    let group = Some(key_value);
                    if !sparse.sums.contains_key(&group) {
                        self.outside_memory.lock().map_err(poisoned)?.grow(128)?;
                    }
                    let into = sparse.sums.entry(group).or_insert((0, false));
                    into.0 = into.0.checked_add(i128::from(value)).ok_or_else(overflowed)?;
                    into.1 = true;
                }
            }
        } else {
            for (row, (&key_value, &value)) in keys.iter().zip(values).enumerate() {
                let valid_key = all_keys || !key.is_null_at(row);
                let valid_value = all_values || !argument.is_null_at(row);
                let place = key_value.wrapping_sub(low) as u64;
                if valid_key && place < width {
                    let partition = (place as usize) & (SUM_PARTITIONS - 1);
                    scratch.buckets[partition].push(Record {
                        value,
                        place: (place as usize / SUM_PARTITIONS) as u32,
                        valid: valid_value,
                    });
                } else {
                    let mut sparse = self.outside.lock().map_err(poisoned)?;
                    let group = valid_key.then_some(key_value);
                    if !sparse.sums.contains_key(&group) {
                        self.outside_memory.lock().map_err(poisoned)?.grow(128)?;
                    }
                    let into = sparse.sums.entry(group).or_insert((0, false));
                    if valid_value {
                        into.0 = into.0.checked_add(i128::from(value)).ok_or_else(overflowed)?;
                        into.1 = true;
                    }
                }
            }
        }
        let after = scratch.buckets.iter().map(|b| b.capacity()).sum::<usize>();
        local.held.grow(((after - before) * size_of::<Record>()) as u64)?;
        timing.stop(0);
        Ok(())
    }

    pub(crate) fn combine(&self, mut local: Local) -> Result<()> {
        if let Some(mut scratch) = local.scratch.take() {
            for (at, bucket) in scratch.buckets.iter_mut().enumerate() {
                if !bucket.is_empty() {
                    let run = std::mem::take(bucket);
                    self.runs[at].lock().map_err(poisoned)?.push(run);
                }
            }
            self.held_runs.lock().map_err(poisoned)?.push(local.held);
        }
        Ok(())
    }

    #[cfg(test)]
    fn fold(&self, at: usize, records: &[Record], into: &mut Option<Totals>) -> Result<()> {
        if into.is_none() {
            let places = self.width.saturating_sub(at).div_ceil(SUM_PARTITIONS);
            let mut held = self.memory.reservation();
            held.grow((places * (size_of::<i128>() + 1)) as u64)?;
            *into = Some(Totals { sums: vec![0; places], flags: vec![0; places], held });
        }
        let into = into.as_mut().expect("made above");
        for record in records {
            let place = record.place as usize;
            into.flags[place] |= if record.valid { 3 } else { 1 };
            if record.valid {
                into.sums[place] = into.sums[place]
                    .checked_add(i128::from(record.value))
                    .ok_or_else(overflowed)?;
            }
        }
        Ok(())
    }

    pub(crate) fn finish(&self, threads: &Lease<'_>) -> Result<Vec<Chunk>> {
        let parts = in_parallel(
            threads,
            SUM_PARTITIONS,
            threads.degree(),
            "finished sum partition",
            |at| {
                let timing = stage::Timing::start(Stage::Emit);
                let mut chunks = Vec::new();
                let mut held = self.memory.reservation();
                let mut out = Output::default();
                let mut totals_opt = self.partitions[at].lock().map_err(poisoned)?.take();
                let buffered = std::mem::take(&mut *self.runs[at].lock().map_err(poisoned)?);
                if !buffered.is_empty() {
                    if totals_opt.is_none() {
                        let places = self.width.saturating_sub(at).div_ceil(SUM_PARTITIONS);
                        let mut part_held = self.memory.reservation();
                        part_held.grow((places * (size_of::<i128>() + 1)) as u64)?;
                        totals_opt = Some(Totals {
                            sums: vec![0; places],
                            flags: vec![0; places],
                            held: part_held,
                        });
                    }
                    let into = totals_opt.as_mut().expect("made above");
                    for run in buffered {
                        for record in &run {
                            let place = record.place as usize;
                            into.flags[place] |= if record.valid { 3 } else { 1 };
                            if record.valid {
                                into.sums[place] = into.sums[place]
                                    .checked_add(i128::from(record.value))
                                    .ok_or_else(overflowed)?;
                            }
                        }
                    }
                }
                if let Some(totals) = totals_opt {
                    for (place, (&sum, &flags)) in totals.sums.iter().zip(&totals.flags).enumerate()
                    {
                        if flags == 0 {
                            continue;
                        }
                        let key = self.low + (place * SUM_PARTITIONS + at) as i64;
                        out.push(Some(key), sum, flags & 2 != 0);
                        if out.keys.len() == VECTOR_SIZE {
                            chunks.push(out.chunk(&self.key, &self.returns, &mut held)?);
                        }
                    }
                    drop(totals.held);
                }
                if !out.keys.is_empty() {
                    chunks.push(out.chunk(&self.key, &self.returns, &mut held)?);
                }
                timing.stop(0);
                Ok((chunks, held))
            },
        )?;
        self.held_runs.lock().map_err(poisoned)?.clear();
        let mut chunks = Vec::new();
        let mut held = self.output.lock().map_err(poisoned)?;
        for (mut part, memory) in parts {
            chunks.append(&mut part);
            held.push(memory);
        }
        let mut out = Output::default();
        let mut memory = self.memory.reservation();
        let sparse = std::mem::take(&mut *self.outside.lock().map_err(poisoned)?);
        for (key, (sum, valid)) in sparse.sums {
            out.push(key, sum, valid);
            if out.keys.len() == VECTOR_SIZE {
                chunks.push(out.chunk(&self.key, &self.returns, &mut memory)?);
            }
        }
        if !out.keys.is_empty() {
            chunks.push(out.chunk(&self.key, &self.returns, &mut memory)?);
        }
        held.push(memory);
        Ok(chunks)
    }
}

#[derive(Default)]
struct Output {
    keys: Vec<i64>,
    sums: Vec<i128>,
    key_valid: Vec<bool>,
    sum_valid: Vec<bool>,
}

impl Output {
    fn push(&mut self, key: Option<i64>, sum: i128, valid: bool) {
        self.keys.push(key.unwrap_or(0));
        self.sums.push(sum);
        self.key_valid.push(key.is_some());
        self.sum_valid.push(valid);
    }

    fn chunk(
        &mut self,
        key: &LogicalType,
        returns: &LogicalType,
        held: &mut Reservation,
    ) -> Result<Chunk> {
        let rows = self.keys.len();
        let keys = std::mem::take(&mut self.keys);
        let data = match key {
            LogicalType::TinyInt => {
                Data::Int8(keys.into_iter().map(|x| x as i8).collect::<Vec<_>>().into())
            }
            LogicalType::SmallInt => {
                Data::Int16(keys.into_iter().map(|x| x as i16).collect::<Vec<_>>().into())
            }
            LogicalType::Integer => {
                Data::Int32(keys.into_iter().map(|x| x as i32).collect::<Vec<_>>().into())
            }
            LogicalType::BigInt => Data::Int64(keys.into()),
            _ => return Err(Error::internal("a shared sum has a nonsigned key")),
        };
        let key_column = Vector::flat(key.clone(), data)?
            .with_validity(Validity::from_iter(rows, |row| self.key_valid[row]));
        let sums =
            Vector::flat(returns.clone(), Data::Int128(std::mem::take(&mut self.sums).into()))?
                .with_validity(Validity::from_iter(rows, |row| self.sum_valid[row]));
        self.key_valid.clear();
        self.sum_valid.clear();
        let chunk = Chunk::with_rows(vec![key_column, sums], rows)?;
        held.grow(chunk.footprint() as u64)?;
        Ok(chunk)
    }
}

fn overflowed() -> Error {
    Error::out_of_range("SUM overflowed its 128 bit total")
}

fn poisoned<T>(_: T) -> Error {
    Error::internal("a shared sum partition lock was poisoned")
}

#[cfg(test)]
mod tests {
    use super::{Exchange, Local};
    use brew_common::{LogicalType, Memory, Value};
    use brew_pipeline::{Lease, Pool};
    use brew_vector::Vector;
    use std::collections::BTreeMap;

    fn answer(exchange: &Exchange, threads: &Lease<'_>) -> BTreeMap<Option<i128>, Option<i128>> {
        let mut out = BTreeMap::new();
        for chunk in exchange.finish(threads).expect("finish") {
            for row in 0..chunk.len() {
                let key = chunk.column(0).expect("key").signed_at(row);
                let value = chunk.column(1).expect("sum").signed_at(row);
                assert!(out.insert(key, value).is_none(), "one answer per key");
            }
        }
        out
    }

    #[test]
    fn exact_totals_keep_null_groups_and_keys_outside_the_range() {
        let memory = Memory::unlimited();
        let exchange = Exchange::new(LogicalType::BigInt, LogicalType::HugeInt, -2, 4, &memory);
        let keys = Vector::from_values(
            LogicalType::BigInt,
            &[
                Value::BigInt(-2),
                Value::BigInt(-1),
                Value::BigInt(-2),
                Value::BigInt(2),
                Value::Null,
            ],
        )
        .expect("keys");
        let values = Vector::from_values(
            LogicalType::BigInt,
            &[
                Value::BigInt(i64::MAX),
                Value::Null,
                Value::BigInt(i64::MAX),
                Value::BigInt(-7),
                Value::BigInt(3),
            ],
        )
        .expect("values");
        for _ in 0..2 {
            let mut local = Local::new(&memory);
            exchange.count(&keys, &values, 5, &mut local).expect("fold");
        }
        assert_eq!(
            answer(&exchange, &Lease::alone()),
            BTreeMap::from([
                (Some(-2), Some(4 * i128::from(i64::MAX))),
                (Some(-1), None),
                (Some(2), Some(-14)),
                (None, Some(6)),
            ])
        );
    }

    #[test]
    fn parallel_dictionary_inputs_share_one_exact_total() {
        let memory = Memory::unlimited();
        let exchange = Exchange::new(LogicalType::BigInt, LogicalType::HugeInt, 0, 4, &memory);
        let keys = Vector::dictionary(
            vec![0, 1, 2, 3],
            Vector::from_values(
                LogicalType::BigInt,
                &[Value::BigInt(0), Value::BigInt(1), Value::BigInt(2), Value::BigInt(3)],
            )
            .expect("dictionary"),
        )
        .expect("keys");
        let values = Vector::constant(LogicalType::BigInt, Value::BigInt(3), 4);
        std::thread::scope(|scope| {
            for _ in 0..8 {
                scope.spawn(|| {
                    let mut local = Local::new(&memory);
                    for _ in 0..100 {
                        exchange.count(&keys, &values, 4, &mut local).expect("fold");
                    }
                });
            }
        });
        let pool = Pool::new(4);
        assert_eq!(
            answer(&exchange, &pool.lease(4)),
            (0..4).map(|key| (Some(key), Some(2400))).collect()
        );
        drop(exchange);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn decimal_scale_is_preserved_and_empty_input_has_no_groups() {
        let memory = Memory::unlimited();
        let returns = LogicalType::decimal(38, 4).expect("return type");
        let exchange = Exchange::new(LogicalType::Integer, returns.clone(), 1, 1, &memory);
        let keys = Vector::constant(LogicalType::Integer, Value::Integer(1), 2);
        let values = Vector::from_values(
            LogicalType::decimal(18, 4).expect("input type"),
            &[
                Value::Decimal { unscaled: 12345, width: 18, scale: 4 },
                Value::Decimal { unscaled: -2345, width: 18, scale: 4 },
            ],
        )
        .expect("values");
        exchange.count(&keys, &values, 2, &mut Local::new(&memory)).expect("fold");
        let chunks = exchange.finish(&Lease::alone()).expect("finish");
        let column = chunks[0].column(1).expect("sum");
        assert_eq!(column.logical_type(), &returns);
        assert_eq!(column.value_at(0), Value::Decimal { unscaled: 10000, width: 38, scale: 4 });
        let empty = Exchange::new(LogicalType::Integer, returns, 0, 1, &memory);
        assert!(empty.finish(&Lease::alone()).expect("finish empty").is_empty());
    }

    #[test]
    fn a_low_budget_fails_without_uncharged_partition_storage() {
        let memory = Memory::with_limit(64);
        let exchange =
            Exchange::new(LogicalType::BigInt, LogicalType::HugeInt, 0, 1_500_000, &memory);
        let keys = Vector::constant(LogicalType::BigInt, Value::BigInt(0), 1);
        let values = Vector::constant(LogicalType::BigInt, Value::BigInt(1), 1);
        assert!(exchange.count(&keys, &values, 1, &mut Local::new(&memory)).is_err());
        assert!(exchange.partitions.iter().all(|part| part.lock().expect("lock").is_none()));
        drop(exchange);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn a_total_overflow_is_reported() {
        let memory = Memory::unlimited();
        let exchange = Exchange::new(LogicalType::BigInt, LogicalType::HugeInt, 0, 1, &memory);
        let key = Vector::constant(LogicalType::BigInt, Value::BigInt(0), 1);
        let value = Vector::constant(LogicalType::BigInt, Value::BigInt(1), 1);
        let mut local = Local::new(&memory);
        exchange.count(&key, &value, 1, &mut local).expect("first value");
        exchange.partitions[0].lock().expect("lock").as_mut().expect("total").sums[0] = i128::MAX;
        assert!(exchange.count(&key, &value, 1, &mut local).is_err());
    }

    #[test]
    fn output_charges_the_retained_capacity_not_only_the_row_count() {
        let memory = Memory::unlimited();
        let mut held = memory.reservation();
        let mut out = super::Output::default();
        for key in 0..1025 {
            out.push(Some(key), 1, true);
        }
        let chunk =
            out.chunk(&LogicalType::BigInt, &LogicalType::HugeInt, &mut held).expect("output");
        assert!(chunk.footprint() > 1025 * 24, "the growing vectors retained slack");
        assert_eq!(memory.used(), chunk.footprint() as u64);
    }
}
