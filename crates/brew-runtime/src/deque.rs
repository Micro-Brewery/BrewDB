//! Bounded Chase-Lev deque. The unique owner pushes and pops at bottom. Thieves
//! claim one item at a time at top. Only physical indices wrap. At u64::MAX we
//! decline pushes instead of letting a suspended thief win an ABA after wrap.
//!
//! Unlike a speculative read before CAS, claiming *before* reading lets us move
//! arbitrary Rust values without racing a writer. Advancing top alone does not
//! release a slot: a delayed winner keeps it occupied until the move completes.
//! The owner never waits for it. Arc keeps the fixed ring alive for every handle.

use std::cell::{Cell, UnsafeCell};
use std::collections::VecDeque;
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

// Separate the two hot indices even on CPUs that prefetch adjacent lines.
#[repr(align(128))]
struct Index(AtomicU64);

struct Slot<T> {
    occupied: AtomicBool,
    // Option also drops unclaimed tasks when the last handle goes away.
    value: UnsafeCell<Option<T>>,
}

// SAFETY: Only the single owner writes a free slot. Its previous true store
// precedes its next check, so coherence rules out seeing an older false.
// A false released after take synchronizes with the next writer's acquire.
// Only the winner of pop/steal accesses the published value. No &T escapes.
unsafe impl<T: Send> Sync for Slot<T> {}

struct Ring<T> {
    top: Index,
    bottom: Index,
    slots: Box<[Slot<T>]>,
}

impl<T> Ring<T> {
    fn slot(&self, index: u64) -> &Slot<T> {
        &self.slots[index as usize & (self.slots.len() - 1)]
    }

    /// # Safety
    /// The caller must have exclusively claimed this logical index.
    unsafe fn take(&self, index: u64) -> T {
        let slot = self.slot(index);
        // SAFETY: The claim excludes other readers and occupied excludes reuse.
        let value = unsafe { (*slot.value.get()).take() }.expect("claimed slot is occupied");
        slot.occupied.store(false, Ordering::Release);
        value
    }
}

/// Movable into a worker thread, but neither Clone nor Sync.
pub(crate) struct Worker<T> {
    ring: Arc<Ring<T>>,
    _single_owner: PhantomData<Cell<()>>,
}

pub(crate) struct Stealer<T>(Arc<Ring<T>>);

impl<T> Worker<T> {
    pub(crate) fn new(capacity: usize) -> Self {
        assert!(capacity.is_power_of_two());
        let slots = (0..capacity)
            .map(|_| Slot {
                occupied: AtomicBool::new(false),
                value: UnsafeCell::new(None),
            })
            .collect();
        Self {
            ring: Arc::new(Ring {
                top: Index(AtomicU64::new(0)),
                bottom: Index(AtomicU64::new(0)),
                slots,
            }),
            _single_owner: PhantomData,
        }
    }

    pub(crate) fn stealer(&self) -> Stealer<T> {
        Stealer(Arc::clone(&self.ring))
    }

    /// Consecutive reusable slots, capped at the requested batch size.
    /// Only the owner can reduce this count.
    pub(crate) fn spare_capacity(&self, limit: usize) -> usize {
        let bottom = self.ring.bottom.0.load(Ordering::Relaxed);
        (bottom..u64::MAX)
            .take(limit.min(self.ring.slots.len()))
            .take_while(|&i| !self.ring.slot(i).occupied.load(Ordering::Acquire))
            .count()
    }

    pub(crate) fn push(&self, value: T) -> Result<(), T> {
        let bottom = self.ring.bottom.0.load(Ordering::Relaxed);
        let slot = self.ring.slot(bottom);
        // When full, bottom aliases the oldest occupied slot. This also
        // catches a thief that advanced top but hasn't finished its move.
        if bottom == u64::MAX || slot.occupied.load(Ordering::Acquire) {
            return Err(value);
        }
        // SAFETY: Only this owner can reserve the free slot. Publishing
        // bottom with Release makes both writes visible to a thief.
        // A free slot contains None so there is no old value to drop.
        unsafe { slot.value.get().write(Some(value)) };
        slot.occupied.store(true, Ordering::Relaxed);
        self.ring.bottom.0.store(bottom + 1, Ordering::Release);
        Ok(())
    }

    /// Only the owner can claim a range because its bottom is stable.
    /// Any thief winning a concurrent CAS invalidates the whole claim.
    /// A delayed thief may pin a slot without the deque actually being full.
    pub(crate) fn drain_oldest_if_full(&self, dest: &mut VecDeque<T>, limit: usize) -> bool {
        let ring = &self.ring;
        let capacity = ring.slots.len();
        let count = limit.min(capacity);
        // Reserve before reading indices. No allocation, user code or
        // early return between the successful CAS and the last move.
        dest.reserve(count);
        let bottom = ring.bottom.0.load(Ordering::Relaxed);
        let top = ring.top.0.load(Ordering::SeqCst);
        if bottom == u64::MAX || bottom - top != capacity as u64 || limit == 0 {
            return false;
        }
        let end = top + count as u64;
        if ring
            .top
            .0
            .compare_exchange(top, end, Ordering::SeqCst, Ordering::Relaxed)
            .is_err()
        {
            return false;
        }
        for index in top..end {
            // SAFETY: top never repeats and the CAS exclusively claimed
            // every item in [top, end). The sole owner cannot race itself.
            dest.push_back(unsafe { ring.take(index) });
        }
        true
    }

    pub(crate) fn pop(&self) -> Option<T> {
        let ring = &self.ring;
        let bottom = ring.bottom.0.load(Ordering::Relaxed);
        if bottom == ring.top.0.load(Ordering::Acquire) {
            return None;
        }

        // Order this reservation and the following top check against the
        // thief's top/bottom observations and CAS. To steal index, a thief
        // must see top == index before seeing bottom > index. If it saw
        // that before our reservation, our top check sees at least index
        // and we must compete by CAS. Otherwise it sees the reservation.
        let index = bottom - 1;
        ring.bottom.0.store(index, Ordering::SeqCst);
        let top = ring.top.0.load(Ordering::SeqCst);
        if top >= index {
            // Last item: agree on a single winner, then restore the empty
            // interval even if the thief had already consumed it.
            let won = top == index
                && ring
                    .top
                    .0
                    .compare_exchange(top, bottom, Ordering::SeqCst, Ordering::Relaxed)
                    .is_ok();
            ring.bottom.0.store(bottom, Ordering::Release);
            if !won {
                return None;
            }
        }
        // SAFETY: Either index was above top after reservation (thieves
        // must stop before index), or we won the last-item CAS.
        Some(unsafe { ring.take(index) })
    }
}

impl<T> Stealer<T> {
    /// Snapshot for sizing a batch only. Each item needs its own claim.
    pub(crate) fn len(&self) -> usize {
        let top = self.0.top.0.load(Ordering::Acquire);
        self.0
            .bottom
            .0
            .load(Ordering::Acquire)
            .saturating_sub(top)
            .min(self.0.slots.len() as u64) as usize
    }

    pub(crate) fn steal(&self) -> Option<T> {
        let ring = &self.0;
        loop {
            let top = ring.top.0.load(Ordering::SeqCst);
            // Acquire the owner's publication. SeqCst pairs with the
            // owner's reservation even when stealing from a two-item deque.
            if top >= ring.bottom.0.load(Ordering::SeqCst) {
                return None;
            }
            if ring
                .top
                .0
                .compare_exchange(top, top + 1, Ordering::SeqCst, Ordering::Relaxed)
                .is_ok()
            {
                // SAFETY: top never repeats. Only this winner can take it.
                return Some(unsafe { ring.take(top) });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Barrier;
    use std::thread;

    use super::*;

    #[test]
    #[should_panic]
    fn rejects_non_power_of_two() {
        Worker::<usize>::new(3);
    }

    #[test]
    fn full_lifo_fifo_and_ring_wrap() {
        let worker = Worker::new(4);
        let thief = worker.stealer();
        for i in 0..1024 {
            assert_eq!(worker.pop(), None);
            assert_eq!(thief.steal(), None);
            for j in 0..4 {
                worker.push(i + j).unwrap();
            }
            assert_eq!(worker.spare_capacity(8), 0);
            assert_eq!(worker.push(99), Err(99));
            assert_eq!(thief.steal(), Some(i));
            assert_eq!(worker.pop(), Some(i + 3));
            assert_eq!(thief.steal(), Some(i + 1));
            assert_eq!(worker.pop(), Some(i + 2));
        }
    }

    #[test]
    fn logical_indices_cannot_repeat() {
        let worker = Worker::new(2);
        worker.ring.top.0.store(u64::MAX - 1, Ordering::Relaxed);
        worker.ring.bottom.0.store(u64::MAX - 1, Ordering::Relaxed);
        assert_eq!(worker.spare_capacity(2), 1);
        worker.push(1).unwrap();
        assert_eq!(worker.stealer().steal(), Some(1));
        assert_eq!(worker.pop(), None);
        assert_eq!(worker.push(2), Err(2));
        assert!(!worker.drain_oldest_if_full(&mut VecDeque::new(), 1));
    }

    #[test]
    fn delayed_thief_pins_only_its_slot() {
        let worker = Worker::new(2);
        let thief = worker.stealer();
        worker.push(1).unwrap();
        // Pause the thief after claiming top but before moving the value.
        assert_eq!(thief.0.top.0.fetch_add(1, Ordering::SeqCst), 0);
        worker.push(2).unwrap();
        assert_eq!(worker.push(3), Err(3));
        assert_eq!(worker.spare_capacity(2), 0);
        assert_eq!(worker.pop(), Some(2));
        // SAFETY: the simulated thief exclusively claimed index zero above.
        assert_eq!(unsafe { thief.0.take(0) }, 1);
        assert_eq!(worker.spare_capacity(2), 2);
    }

    #[test]
    fn last_item_has_exactly_one_winner() {
        let worker = Worker::new(1);
        let start = Barrier::new(3);
        let finish = Barrier::new(3);
        let mut results = thread::scope(|scope| {
            let mut handles = Vec::new();
            for _ in 0..2 {
                let thief = worker.stealer();
                let (start, finish) = (&start, &finish);
                handles.push(scope.spawn(move || {
                    let mut wins = Vec::new();
                    for _ in 0..2048 {
                        start.wait();
                        wins.extend(thief.steal());
                        finish.wait();
                    }
                    wins
                }));
            }
            let mut wins = Vec::new();
            for id in 0..2048 {
                worker.push(id).unwrap();
                start.wait();
                wins.extend(worker.pop());
                finish.wait();
            }
            for handle in handles {
                wins.extend(handle.join().unwrap());
            }
            wins
        });
        results.sort_unstable();
        assert!(results.into_iter().eq(0..2048));
    }

    #[test]
    fn concurrent_reuse_and_drop_exactly_once() {
        const N: usize = 50_000;
        struct Task<'a>(usize, &'a AtomicU64);
        impl Drop for Task<'_> {
            fn drop(&mut self) {
                self.1.fetch_add(1, Ordering::Relaxed);
            }
        }

        let drops = AtomicU64::new(0);
        let done = AtomicBool::new(false);
        let worker = Worker::new(8);
        let mut ids = thread::scope(|scope| {
            let mut handles = Vec::new();
            for _ in 0..4 {
                let thief = worker.stealer();
                let done = &done;
                handles.push(scope.spawn(move || {
                    let mut ids = Vec::new();
                    while !done.load(Ordering::Acquire) {
                        if let Some(Task(id, _)) = thief.steal() {
                            ids.push(id);
                        } else {
                            thread::yield_now();
                        }
                    }
                    ids
                }));
            }
            let mut ids = Vec::new();
            for id in 0..N {
                let mut task = Task(id, &drops);
                while let Err(returned) = worker.push(task) {
                    task = returned;
                    if let Some(Task(id, _)) = worker.pop() {
                        ids.push(id);
                    } else {
                        thread::yield_now();
                    }
                }
            }
            done.store(true, Ordering::Release);
            for handle in handles {
                ids.extend(handle.join().unwrap());
            }
            while let Some(Task(id, _)) = worker.pop() {
                ids.push(id);
            }
            ids
        });
        ids.sort_unstable();
        assert!(ids.into_iter().eq(0..N));
        assert_eq!(drops.load(Ordering::Relaxed), N as u64);

        // Pending tasks stay alive until the last handle disappears.
        let thief = worker.stealer();
        assert!(worker.push(Task(N, &drops)).is_ok());
        drop(worker);
        assert_eq!(drops.load(Ordering::Relaxed), N as u64);
        drop(thief);
        assert_eq!(drops.load(Ordering::Relaxed), N as u64 + 1);
    }

    #[test]
    fn batch_ignores_delayed_thief_pinning_reused_slot() {
        let owner = Worker::new(4);
        let thief = owner.stealer();
        for n in 0..4 {
            owner.push(n).unwrap();
        }
        assert_eq!(thief.0.top.0.fetch_add(1, Ordering::SeqCst), 0);
        let mut dest = VecDeque::new();
        assert_eq!(owner.push(4), Err(4));
        assert!(!owner.drain_oldest_if_full(&mut dest, 2));
        assert!(dest.is_empty());
        // SAFETY: claimed top zero above.
        assert_eq!(unsafe { thief.0.take(0) }, 0);
        owner.push(4).unwrap();
        assert!(owner.drain_oldest_if_full(&mut dest, 2));
        assert_eq!(dest, [1, 2]);
        assert_eq!(thief.steal(), Some(3));
        assert_eq!(owner.pop(), Some(4));
        assert_eq!(owner.pop(), None);
    }

    #[test]
    fn concurrent_claims_batches_and_drops() {
        const N: usize = 100_000;
        let done = AtomicBool::new(false);
        let dropped = AtomicU64::new(0);
        struct Job<'a>(usize, &'a AtomicU64);
        impl Drop for Job<'_> {
            fn drop(&mut self) {
                self.1.fetch_add(1, Ordering::Relaxed);
            }
        }
        let owner = Worker::<Job>::new(32);
        let mut dest = VecDeque::new();
        let mut ids = vec![];
        for i in 0..32 {
            assert!(owner.push(Job(i, &dropped)).is_ok());
        }
        assert!(owner.drain_oldest_if_full(&mut dest, 16));
        thread::scope(|scope| {
            let mut peers = Vec::new();
            for _ in 0..4 {
                let done = &done;
                let thief = owner.stealer();
                peers.push(scope.spawn(move || {
                    let mut ids = Vec::new();
                    while !done.load(Ordering::Acquire) {
                        if let Some(job) = thief.steal() {
                            ids.push(job.0);
                        } else {
                            thread::yield_now();
                        }
                    }
                    ids
                }));
            }
            for i in 32..N {
                if let Err(job) = owner.push(Job(i, &dropped)) {
                    if owner.drain_oldest_if_full(&mut dest, 16) {
                        assert!(owner.push(job).is_ok());
                    } else {
                        dest.push_back(job);
                    }
                }
                if i % 19 == 0
                    && let Some(job) = owner.pop()
                {
                    ids.push(job.0);
                }
            }
            done.store(true, Ordering::Release);
            for p in peers {
                ids.extend(p.join().unwrap());
            }
        });
        while let Some(job) = owner.pop() {
            ids.push(job.0);
        }
        ids.extend(dest.into_iter().map(|job| job.0));
        ids.sort_unstable();
        assert!(ids.into_iter().eq(0..N));
        assert_eq!(dropped.load(Ordering::Relaxed), N as u64);
    }
}
