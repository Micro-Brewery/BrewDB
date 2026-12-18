//! Worker-local runs move into a fixed set of partitions at combine. The
//! producer chooses the routing and owns each run's layout and reservation.
//! Readers run after the last combine, so a full buffer must fail its memory
//! reservation immediately. Waiting for the next pipeline cannot make room.

use std::sync::Mutex;

use brew_common::{Error, Result};

#[derive(Debug)]
pub(crate) struct PartitionedRuns<T> {
    // One lock per combine. No hashing, copying of records or waiting for
    // consumers under this lock. Taking the table ends the write phase.
    partitions: Mutex<State<T>>,
    len: fn(&T) -> usize,
}

#[derive(Debug)]
enum State<T> {
    Open(Vec<Vec<T>>),
    Sealed,
    Failed(Error),
}

impl<T> State<T> {
    fn open(&mut self) -> Result<&mut Vec<Vec<T>>> {
        match self {
            Self::Open(partitions) => Ok(partitions),
            Self::Sealed => Err(Error::internal("partitions already sealed")),
            Self::Failed(error) => Err(error.clone()),
        }
    }
}

impl<T> PartitionedRuns<T> {
    pub(crate) fn new(count: usize, len: fn(&T) -> usize) -> Self {
        Self { partitions: Mutex::new(State::Open((0..count).map(|_| Vec::new()).collect())), len }
    }

    pub(crate) fn combine(&self, runs: Vec<T>) -> Result<()> {
        let mut guard = self.partitions.lock().map_err(poisoned)?;
        let partitions = guard.open()?;
        if partitions.len() != runs.len() {
            return Err(Error::internal("worker and sink disagree on the partition count"));
        }
        for (partition, run) in partitions.iter_mut().zip(runs) {
            if (self.len)(&run) != 0 {
                partition.push(run);
            }
        }
        Ok(())
    }

    pub(crate) fn records(&self) -> Result<usize> {
        let mut guard = self.partitions.lock().map_err(poisoned)?;
        Ok(guard.open()?.iter().flatten().map(self.len).sum())
    }

    /// A peer may still be combining when a worker fails. Keep the original
    /// error for that peer and drop any published runs outside the lock.
    pub(crate) fn abort(&self, error: &Error) {
        let mut guard = self.partitions.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if matches!(*guard, State::Open(_)) {
            let runs = std::mem::replace(&mut *guard, State::Failed(error.clone()));
            drop(guard);
            drop(runs);
        }
    }

    /// The caller owns all unclaimed runs, including on a failed parallel finish.
    pub(crate) fn seal(&self) -> Result<SealedPartitions<T>> {
        let mut guard = self.partitions.lock().map_err(poisoned)?;
        let partitions = std::mem::take(guard.open()?);
        *guard = State::Sealed;
        drop(guard);
        Ok(SealedPartitions(partitions.into_iter().map(|runs| Mutex::new(Some(runs))).collect()))
    }
}

#[derive(Debug)]
pub(crate) struct SealedPartitions<T>(Vec<Mutex<Option<Vec<T>>>>);

impl<T> SealedPartitions<T> {
    /// An empty partition is still a valid claim. Taking it twice is an error.
    pub(crate) fn take(&self, index: usize) -> Result<Vec<T>> {
        self.0
            .get(index)
            .ok_or_else(|| Error::internal("partition index out of range"))?
            .lock()
            .map_err(poisoned)?
            .take()
            .ok_or_else(|| Error::internal("partition already taken"))
    }
}

fn poisoned<T>(_: T) -> Error {
    Error::internal("partition lock was poisoned")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_complete_worker_can_publish_and_each_partition_is_taken_once() {
        let partitions = PartitionedRuns::new(3, Vec::len);
        assert!(partitions.combine(vec![vec![99]]).is_err());
        partitions.combine(vec![vec![1], vec![], vec![2, 3]]).unwrap();
        partitions.combine(vec![vec![4], vec![], vec![]]).unwrap();
        assert_eq!(partitions.records().unwrap(), 4);
        let sealed = partitions.seal().unwrap();
        assert!(partitions.seal().is_err());
        assert!(partitions.combine(vec![vec![], vec![], vec![]]).is_err());
        assert_eq!(sealed.take(2).unwrap(), [vec![2, 3]]);
        assert!(sealed.take(2).is_err());
        assert!(sealed.take(1).unwrap().is_empty());
        assert_eq!(sealed.take(0).unwrap(), [vec![1], vec![4]]);
    }
}
