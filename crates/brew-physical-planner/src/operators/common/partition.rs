//! Workers publish complete sets of runs. Each run owns its payload, each
//! partition owns its run descriptors and the directory owns the slots.
//! Readers start after combine, so a failed reservation cannot wait for them.
//! A directory checks the number of runs, not their distribution. The caller
//! owns the key and routing rules, including whether adjacent slots can be
//! consumed together without separating equal keys.

use std::ops::Range;
use std::sync::Mutex;

use brew_common::{Error, Memory, Reservation, Result};

use super::reserved_vec;

#[derive(Debug)]
pub(crate) struct PartitionedRuns<T> {
    state: Mutex<State<T>>,
    count: usize,
    len: fn(&T) -> usize,
    memory: Memory,
}

#[derive(Debug)]
enum State<T> {
    Open(Directory<T>),
    Sealed,
    Failed(Error),
}

impl<T> State<T> {
    fn open(&mut self) -> Result<&mut Directory<T>> {
        match self {
            Self::Open(directory) => Ok(directory),
            Self::Sealed => Err(Error::internal("partitions already sealed")),
            Self::Failed(error) => Err(error.clone()),
        }
    }
}

#[derive(Debug)]
struct Directory<T> {
    // Only a successful claim leaves a vacant slot.
    slots: Vec<Option<Partition<T>>>,
    held: Reservation,
    records: usize,
}

/// Keep descriptor capacity charged through the consumer's last read.
#[derive(Debug)]
pub(crate) struct Partition<T> {
    runs: Vec<T>,
    held: Reservation,
}

impl<T> Partition<T> {
    /// A repartitioning consumer can release each payload as soon as it
    /// finishes scattering it. The descriptor allocation stays with us.
    pub(crate) fn drain(&mut self) -> impl Iterator<Item = T> {
        self.runs.drain(..)
    }
}

impl<T> AsRef<[T]> for Partition<T> {
    fn as_ref(&self) -> &[T] {
        &self.runs
    }
}

impl<T> PartitionedRuns<T> {
    pub(crate) fn new(count: usize, len: fn(&T) -> usize, memory: &Memory) -> Self {
        let directory = Directory { slots: Vec::new(), held: memory.reservation(), records: 0 };
        Self { state: Mutex::new(State::Open(directory)), count, len, memory: memory.clone() }
    }

    // Allocation is fallible, but the aggregate chooses its exchange in OnceLock.
    // Defer allocating the directory to the first publication or an empty seal.
    fn initialize(&self, directory: &mut Directory<T>) -> Result<()> {
        if directory.slots.is_empty() {
            directory.slots = reserved_vec::with_capacity(self.count, &mut directory.held)?;
            directory.slots.resize_with(self.count, || {
                Some(Partition { runs: Vec::new(), held: self.memory.reservation() })
            });
        }
        Ok(())
    }

    pub(crate) fn combine(&self, runs: Vec<T>) -> Result<()> {
        let mut guard = self.state.lock().map_err(poisoned)?;
        let directory = guard.open()?;
        if self.count != runs.len() {
            return Err(Error::internal("worker and sink disagree on the partition count"));
        }
        let result = self.initialize(directory).and_then(|()| {
            for (slot, run) in directory.slots.iter_mut().zip(runs) {
                let records = (self.len)(&run);
                if records == 0 {
                    continue;
                }
                directory.records = directory
                    .records
                    .checked_add(records)
                    .ok_or_else(|| Error::out_of_memory("too many partition records"))?;
                let partition = slot.as_mut().expect("open partition");
                // A descriptor contains the run's vectors and its reservation.
                // Start with one slot for single-worker queries.
                if partition.runs.len() == partition.runs.capacity() {
                    let capacity = partition.runs.len().saturating_mul(2).max(1);
                    reserved_vec::set_capacity(&mut partition.runs, capacity, &mut partition.held)?;
                }
                partition.runs.push(run);
            }
            Ok(())
        });
        // No peer may observe a partially published worker, even before abort.
        if let Err(error) = &result {
            let old = std::mem::replace(&mut *guard, State::Failed(error.clone()));
            drop(guard);
            drop(old);
        }
        result
    }

    pub(crate) fn records(&self) -> Result<usize> {
        let mut guard = self.state.lock().map_err(poisoned)?;
        Ok(guard.open()?.records)
    }

    /// A peer may still be combining when a worker fails. Keep the original
    /// error for that peer and drop any published runs outside the lock.
    pub(crate) fn abort(&self, error: Error) -> Error {
        let mut guard = self.state.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let State::Failed(first) = &*guard {
            return first.clone();
        }
        // After seal the consumer owns both claimed and unread runs. Only
        // the terminal error remains here for subsequent producer calls.
        let old = std::mem::replace(&mut *guard, State::Failed(error.clone()));
        drop(guard);
        drop(old);
        error
    }

    /// Move the directory without rebuilding its slots.
    pub(crate) fn seal(&self) -> Result<SealedPartitions<T>> {
        let mut guard = self.state.lock().map_err(poisoned)?;
        if let Err(error) = self.initialize(guard.open()?) {
            *guard = State::Failed(error.clone());
            return Err(error);
        }
        let State::Open(directory) = std::mem::replace(&mut *guard, State::Sealed) else {
            unreachable!("checked open above")
        };
        Ok(SealedPartitions {
            slots: Mutex::new(directory.slots),
            records: directory.records,
            _held: directory.held,
        })
    }
}

/// The consumer owns the directory from seal until its last claim or early
/// exit. Dropping it releases unclaimed runs. Claimed runs live independently.
#[derive(Debug)]
pub(crate) struct SealedPartitions<T> {
    slots: Mutex<Vec<Option<Partition<T>>>>,
    records: usize,
    _held: Reservation,
}

impl<T> SealedPartitions<T> {
    /// Total at seal, including partitions that have since been claimed.
    pub(crate) fn records(&self) -> usize {
        self.records
    }

    pub(crate) fn take(&self, index: usize) -> Result<Partition<T>> {
        self.take_range(index..index.saturating_add(1))
    }

    /// Claim adjacent radix partitions as a unit. Validate and reserve before
    /// removing any slots, including empty ones. Only descriptors move here.
    pub(crate) fn take_range(&self, range: Range<usize>) -> Result<Partition<T>> {
        let mut directory = self.slots.lock().map_err(poisoned)?;
        let slots = directory
            .get_mut(range)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| Error::internal("partition index out of range"))?;
        if let [slot] = slots {
            return slot.take().ok_or_else(|| Error::internal("partition already taken"));
        }
        let mut total = 0_usize;
        let mut first = 0;
        let mut largest = 0;
        let mut capacity = 0;
        for (i, slot) in slots.iter().enumerate() {
            let partition =
                slot.as_ref().ok_or_else(|| Error::internal("partition already taken"))?;
            if total == 0 && !partition.runs.is_empty() {
                first = i;
            }
            if partition.runs.capacity() > capacity {
                largest = i;
                capacity = partition.runs.capacity();
            }
            total = total
                .checked_add(partition.runs.len())
                .ok_or_else(|| Error::out_of_memory("too many partition runs"))?;
        }
        // Reuse an exact fit. A larger buffer would retain extra capacity
        // during the probe, so use it only if the usual growth fails.
        let mut target = first;
        let destination = slots[first].as_mut().expect("checked partition");
        if capacity == total {
            target = largest;
        } else if destination.runs.capacity() < total
            && let Err(error) =
                reserved_vec::set_capacity(&mut destination.runs, total, &mut destination.held)
        {
            if capacity < total || error.code() != brew_common::ErrorCode::OutOfMemory {
                return Err(error);
            }
            target = largest;
        }
        let mut result = slots[target].take().expect("checked partition");
        let original = result.runs.len();
        for (i, slot) in slots.iter_mut().enumerate() {
            if let Some(mut partition) = slot.take() {
                result.runs.append(&mut partition.runs);
            } else if i != first {
                // Earlier runs were appended after the target's runs.
                // Restore their order before appending the suffix.
                result.runs.rotate_left(original);
            }
        }
        Ok(result)
    }
}

fn poisoned<T>(_: T) -> Error {
    Error::internal("partition lock was poisoned")
}

#[cfg(test)]
mod tests {
    use super::*;
    use brew_common::{ErrorCode, memory::MemoryControl};

    #[test]
    fn only_a_complete_worker_can_publish_and_each_partition_is_taken_once() {
        let memory = Memory::unlimited();
        let partitions = PartitionedRuns::new(3, Vec::len, &memory);
        assert!(partitions.combine(vec![vec![99]]).is_err());
        partitions.combine(vec![vec![1], vec![], vec![2, 3]]).unwrap();
        partitions.combine(vec![vec![4], vec![], vec![]]).unwrap();
        assert_eq!(partitions.records().unwrap(), 4);
        let sealed = partitions.seal().unwrap();
        assert!(partitions.seal().is_err());
        assert!(partitions.combine(vec![vec![], vec![], vec![]]).is_err());
        assert!(sealed.take(usize::MAX).is_err());
        assert_eq!(sealed.take(2).unwrap().runs, [vec![2, 3]]);
        assert_eq!(sealed.records(), 4);
        assert!(sealed.take(2).is_err());
        assert!(sealed.take_range(0..3).is_err());
        assert!(sealed.take(1).unwrap().runs.is_empty());
        assert_eq!(sealed.take(0).unwrap().runs, [vec![1], vec![4]]);
    }

    const SLOT: u64 = size_of::<Option<Partition<u64>>>() as u64;
    const RUN: u64 = size_of::<u64>() as u64;

    #[test]
    fn empty_directory_is_reserved_once_even_without_a_worker() {
        let memory = Memory::with_limit(2 * SLOT);
        let partitions = PartitionedRuns::<u64>::new(2, |_| 1, &memory);
        let sealed = partitions.seal().unwrap();
        assert_eq!(memory.used(), 2 * SLOT);
        assert!(sealed.take_range(0..2).unwrap().runs.is_empty());
        assert!(sealed.take(0).is_err());
        drop(sealed);
        assert_eq!(memory.used(), 0);

        let memory = Memory::with_limit(2 * SLOT - 1);
        let partitions = PartitionedRuns::<u64>::new(2, |_| 1, &memory);
        let error = partitions.seal().unwrap_err();
        assert_eq!(error.code(), ErrorCode::OutOfMemory);
        assert_eq!(partitions.records().unwrap_err(), error);
        assert_eq!(memory.peak(), 0);
    }

    #[test]
    fn combine_failure_releases_every_worker_and_preserves_the_first_error() {
        let parent = Memory::unlimited();
        let _other = parent.reserve(173).unwrap();
        // Fail before allocating the directory, or while growing the second
        // partition after the first already accepted the second worker.
        for limit in [2 * SLOT - 1, 2 * SLOT + 5 * RUN - 1] {
            let memory = parent.child(Some(limit));
            let partitions = PartitionedRuns::new(2, |_| 1, &memory);
            let error = partitions
                .combine(vec![1_u64, 2])
                .and_then(|()| partitions.combine(vec![3, 4]))
                .unwrap_err();
            assert_eq!(error.code(), ErrorCode::OutOfMemory);
            assert_eq!(memory.used(), 0);
            assert_eq!(parent.used(), 173);
            assert_eq!(partitions.abort(Error::internal("later error")), error);
            assert_eq!(partitions.combine(vec![5, 6]).unwrap_err(), error);
            assert_eq!(partitions.seal().unwrap_err(), error);
            assert_eq!(partitions.records().unwrap_err(), error);
        }
    }

    #[test]
    fn skewed_run_growth_and_claim_transfer_capacity_without_recharging() {
        let memory = Memory::with_limit(3 * SLOT + 12 * RUN);
        let partitions = PartitionedRuns::new(3, |&value| usize::from(value != 0), &memory);
        for value in 1_u64..=5 {
            partitions.combine(vec![0, value, 0]).unwrap();
        }
        assert_eq!(memory.peak(), 3 * SLOT + (4 + 8) * RUN);
        assert_eq!(memory.used(), 3 * SLOT + 8 * RUN);
        let sealed = partitions.seal().unwrap();
        let input = sealed.slots.lock().unwrap()[1].as_ref().unwrap().runs.as_ptr();
        let claimed = sealed.take_range(0..3).unwrap();
        assert_eq!(claimed.runs.as_ptr(), input);
        assert_eq!(claimed.runs, [1, 2, 3, 4, 5]);
        drop(sealed);
        assert_eq!(memory.used(), 8 * RUN);
        drop(claimed);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn a_later_partition_can_hold_the_whole_range_without_a_new_reservation() {
        for (rows, limited) in [(5, true), (5, false), (6, true), (6, false)] {
            let memory = MemoryControl::new(None, None);
            let partitions = PartitionedRuns::new(5, |&value| usize::from(value != 0), &memory);
            for value in 1_u64..=rows {
                let side = if value == 1 { 9 } else { 0 };
                partitions.combine(vec![0, side, 0, value, side * 2]).unwrap();
            }
            let sealed = partitions.seal().unwrap();
            let input = sealed.slots.lock().unwrap()[3].as_ref().unwrap().runs.as_ptr();
            let before = memory.used();
            memory.forget_peak();
            memory.set_limit(limited.then_some(before));
            let claimed = sealed.take_range(0..5).unwrap();
            let reuse = limited || rows == 6;
            assert_eq!(claimed.runs.as_ptr() == input, reuse);
            let expected = std::iter::once(9).chain(1..=rows).chain([18]).collect::<Vec<_>>();
            assert_eq!(claimed.runs, expected);
            assert_eq!(memory.peak(), before + if reuse { 0 } else { 7 * RUN });
            for index in 0..5 {
                assert!(sealed.take(index).is_err());
            }
            drop(sealed);
            assert_eq!(memory.used(), if reuse { 8 * RUN } else { 7 * RUN });
            drop(claimed);
            assert_eq!(memory.used(), 0);
        }
    }

    #[test]
    fn merged_claim_reserves_once_or_leaves_the_entire_range_available() {
        let memory = MemoryControl::new(None, None);
        let partitions = PartitionedRuns::new(3, |_| 1, &memory);
        partitions.combine(vec![1_u64, 2, 3]).unwrap();
        let before = 3 * SLOT + 3 * RUN;
        assert_eq!(memory.used(), before);
        memory.set_limit(Some(before));
        let sealed = partitions.seal().unwrap();
        assert_eq!(memory.peak(), before);
        memory.set_limit(Some(before + 2 * RUN - 1));
        assert_eq!(sealed.take_range(0..2).unwrap_err().code(), ErrorCode::OutOfMemory);
        assert_eq!(memory.used(), before);
        memory.set_limit(Some(before + 2 * RUN));
        let claimed = sealed.take_range(0..2).unwrap();
        assert_eq!(claimed.runs, [1, 2]);
        assert_eq!(memory.peak(), before + 2 * RUN);
        assert_eq!(memory.used(), before);
        drop(sealed);
        assert_eq!(memory.used(), 2 * RUN);
        drop(claimed);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn early_exit_releases_unclaimed_runs_and_keeps_the_claimed_payload_live() {
        let memory = Memory::unlimited();
        let partitions = PartitionedRuns::new(4, |r: &Reservation| r.bytes() as usize, &memory);
        for bytes in [1, 2] {
            partitions
                .combine(vec![
                    memory.reservation(),
                    memory.reserve(bytes).unwrap(),
                    memory.reserve(bytes + 2).unwrap(),
                    memory.reserve(9).unwrap(),
                ])
                .unwrap();
        }
        let sealed = partitions.seal().unwrap();
        let claimed = sealed.take_range(0..3).unwrap();
        assert_eq!(sealed.records(), 28);
        let before = memory.used();
        let first = partitions.abort(Error::interrupt("cancelled after claim"));
        assert_eq!(partitions.abort(Error::internal("later error")), first);
        assert_eq!(partitions.seal().unwrap_err(), first);
        assert_eq!(memory.used(), before);
        assert_eq!(claimed.runs.iter().map(Reservation::bytes).collect::<Vec<_>>(), [1, 2, 3, 4]);
        drop(sealed);
        assert_eq!(memory.used(), 10 + 4 * size_of::<Reservation>() as u64);
        drop(claimed);
        assert_eq!(memory.used(), 0);
    }

    #[test]
    fn concurrent_overlapping_claims_have_one_winner() {
        let memory = Memory::unlimited();
        let partitions = PartitionedRuns::new(3, |_| 1, &memory);
        partitions.combine(vec![1_u64, 2, 3]).unwrap();
        let sealed = partitions.seal().unwrap();
        let start = std::sync::Barrier::new(2);
        let left = std::thread::scope(|scope| {
            let peer = scope.spawn(|| {
                start.wait();
                sealed.take_range(0..2)
            });
            start.wait();
            let right = sealed.take_range(1..3);
            let left = peer.join().unwrap();
            assert_ne!(left.is_ok(), right.is_ok());
            left.is_ok()
        });
        assert!(sealed.take(1).is_err());
        let remaining = if left { 2 } else { 0 };
        assert_eq!(sealed.take(remaining).unwrap().runs, [remaining as u64 + 1]);
        drop(sealed);
        assert_eq!(memory.used(), 0);
    }
}
