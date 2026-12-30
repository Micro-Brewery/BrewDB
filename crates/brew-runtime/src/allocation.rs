//! Explicit managed memory. Only reservations admit work. Trackers observe
//! successful backing allocations and ownership changes on the same tree.

use std::alloc::{Layout, alloc_zeroed, dealloc, realloc};
use std::cell::{Cell, RefCell};
use std::ptr::NonNull;
use std::sync::Arc;

use brew_common::BrewError;

use crate::memory::{AllocationPriority, MemoryReservation, MemoryTracker};

/// Cloneable explicit owner. No thread-local context is needed to attribute a free.
#[derive(Debug, Clone)]
pub struct Allocator {
    tracker: Arc<MemoryTracker>,
    priority: AllocationPriority,
}

impl Allocator {
    pub fn new(tracker: Arc<MemoryTracker>) -> Self {
        Self::with_priority(tracker, AllocationPriority::Normal)
    }

    pub fn with_priority(tracker: Arc<MemoryTracker>, priority: AllocationPriority) -> Self {
        Self { tracker, priority }
    }

    /// Share clones of this allocator across all tasks for one operator.
    pub fn for_operator(&self) -> Self {
        Self::with_priority(self.tracker.operator_tracker(), self.priority)
    }

    pub fn tracker(&self) -> &Arc<MemoryTracker> {
        &self.tracker
    }

    /// Reserve and allocate one nonempty zeroed layout.
    pub fn allocate(&self, layout: Layout) -> Result<Allocation, BrewError> {
        let reservation = self
            .tracker
            .reserve_with_priority(layout.size(), self.priority)?;
        self.allocate_reserved(layout, reservation)
    }

    /// Consume a reservation from exactly this tracker and priority, without
    /// a second admission. Return any surplus. Every error drops the entire
    /// token, subject to the normal reservation slab policy.
    pub fn allocate_reserved(
        &self,
        layout: Layout,
        mut reservation: MemoryReservation,
    ) -> Result<Allocation, BrewError> {
        if !Arc::ptr_eq(reservation.tracker(), &self.tracker)
            || reservation.priority() != self.priority
        {
            return Err(BrewError::invalid_input(
                "reservation tracker or priority mismatch",
            ));
        }
        let bytes = layout.size();
        if bytes == 0 {
            return Err(BrewError::invalid_input("allocation size must be positive"));
        }
        let surplus = reservation
            .reserved_bytes()
            .checked_sub(bytes)
            .ok_or_else(|| {
                self.tracker
                    .attach_error_context(BrewError::memory_limit_exceeded(
                        "reservation is smaller than the allocation layout",
                    ))
            })?;
        reservation.shrink(surplus);
        let raw = allocate_zeroed(layout);
        let ptr = NonNull::new(raw).ok_or_else(|| {
            self.tracker
                .attach_error_context(BrewError::memory_limit_exceeded(
                    "managed allocation failed",
                ))
        })?;
        self.tracker.record_allocation(bytes);
        Ok(Allocation {
            ptr,
            layout,
            reservation,
        })
    }
}

#[cfg(test)]
thread_local! {
    static FAIL_NEXT: Cell<bool> = const { Cell::new(false) };
}

fn allocate_zeroed(layout: Layout) -> *mut u8 {
    #[cfg(test)]
    if FAIL_NEXT.replace(false) {
        return std::ptr::null_mut();
    }
    // SAFETY: Layout guarantees valid alignment and the caller rejects size zero.
    unsafe { alloc_zeroed(layout) }
}

fn checked_layout(bytes: usize, align: usize) -> Result<Layout, BrewError> {
    if bytes == 0 {
        return Err(BrewError::invalid_input("allocation size must be positive"));
    }
    Layout::from_size_align(bytes, align)
        .map_err(|_| BrewError::invalid_input("invalid allocation size or alignment"))
}

/// Exclusive backing storage. Share immutable data with `Arc<Allocation>`.
#[derive(Debug)]
pub struct Allocation {
    ptr: NonNull<u8>,
    layout: Layout,
    reservation: MemoryReservation,
}

// SAFETY: The global allocator supports cross-thread deallocation. This value
// uniquely owns the allocation and its reservation, both independent of TLS.
unsafe impl Send for Allocation {}
// SAFETY: Shared references expose only initialized immutable bytes.
unsafe impl Sync for Allocation {}

impl Allocation {
    pub fn tracker(&self) -> &Arc<MemoryTracker> {
        self.reservation.tracker()
    }

    pub const fn capacity(&self) -> usize {
        self.layout.size()
    }
    pub const fn align(&self) -> usize {
        self.layout.align()
    }
    pub fn priority(&self) -> AllocationPriority {
        self.reservation.priority()
    }

    pub fn as_slice(&self) -> &[u8] {
        // SAFETY: The original zeroed allocation remains live while borrowed.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.capacity()) }
    }

    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: Exclusive access to the entire initialized allocation.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.capacity()) }
    }

    /// Resize at the original alignment. Charge growth before calling the
    /// host, and release shrinkage only on success. The host can briefly use
    /// more RSS while moving storage. A null result preserves the old block.
    pub fn resize(&mut self, bytes: usize) -> Result<(), BrewError> {
        let old = self.capacity();
        if bytes == old {
            return Ok(());
        }
        let layout = checked_layout(bytes, self.align())?;
        let growth = bytes.saturating_sub(old);
        self.reservation.try_grow(growth)?;
        let raw = self.reallocate(layout);
        let Some(ptr) = NonNull::new(raw) else {
            self.reservation.shrink(growth);
            return Err(self
                .tracker()
                .attach_error_context(BrewError::memory_limit_exceeded("managed resize failed")));
        };
        self.ptr = ptr;
        self.layout = layout;
        if growth != 0 {
            // SAFETY: realloc preserves the old prefix. Exclusive access and
            // the validated larger layout cover the entire uninitialized tail.
            unsafe { ptr.as_ptr().add(old).write_bytes(0, growth) };
            self.tracker().record_allocation(growth);
        } else {
            self.tracker().record_free(old - bytes);
            self.reservation.shrink(old - bytes);
        }
        Ok(())
    }

    fn reallocate(&mut self, layout: Layout) -> *mut u8 {
        #[cfg(test)]
        if FAIL_NEXT.replace(false) {
            return std::ptr::null_mut();
        }
        // SAFETY: the unique block still has its original layout. The new
        // size is nonzero and validated with exactly the same alignment.
        unsafe { realloc(self.ptr.as_ptr(), self.layout, layout.size()) }
    }

    /// Move the charge without reallocating or touching common ancestors.
    pub fn transfer_to(&mut self, target: &Arc<MemoryTracker>) -> Result<(), BrewError> {
        self.reservation.transfer(target, true)
    }
}

impl Drop for Allocation {
    fn drop(&mut self) {
        // SAFETY: This is the unique owner, using the original allocation layout.
        unsafe { dealloc(self.ptr.as_ptr(), self.layout) };
        self.tracker().record_free(self.capacity());
        // Drop glue releases the reservation last.
    }
}

/// A movable bump arena for short-lived byte slices. Only backing blocks
/// are accounted. Multiple disjoint slices may be live at once.
///
/// ```compile_fail
/// fn invalid(arena: &mut brew_runtime::Arena) {
///     let slice = arena.allocate(8, 8).unwrap();
///     arena.reset();
///     slice[0] = 1;
/// }
/// ```
#[derive(Debug)]
pub struct Arena {
    allocator: Allocator,
    block_size: usize,
    blocks: RefCell<Vec<Allocation>>,
    offset: Cell<usize>,
}

impl Arena {
    pub fn new(allocator: Allocator, block_size: usize) -> Result<Self, BrewError> {
        checked_layout(block_size, 1)?;
        Ok(Self {
            allocator,
            block_size,
            blocks: RefCell::default(),
            offset: Cell::new(0),
        })
    }

    /// Return fresh disjoint space. Bytes reused after reset have unspecified contents.
    #[allow(clippy::mut_from_ref)] // Monotonic cursor, exclusive reset, !Sync.
    pub fn allocate(&self, bytes: usize, align: usize) -> Result<&mut [u8], BrewError> {
        checked_layout(bytes, align)?;
        let mut blocks = self.blocks.borrow_mut();
        let available = blocks.last().and_then(|block| {
            let cursor = self.offset.get();
            let padding = block.ptr.as_ptr().wrapping_add(cursor).align_offset(align);
            let start = cursor.checked_add(padding)?;
            (bytes <= block.capacity().checked_sub(start)?).then_some((block.ptr, start))
        });
        let (ptr, offset) = match available {
            Some(range) => range,
            None => {
                blocks.try_reserve(1).map_err(|_| {
                    BrewError::memory_limit_exceeded("arena metadata allocation failed")
                })?;
                let block = self
                    .allocator
                    .allocate(checked_layout(bytes.max(self.block_size), align)?)?;
                let ptr = block.ptr;
                blocks.push(block);
                (ptr, 0)
            }
        };
        self.offset.set(offset + bytes);
        // SAFETY: The range fits in a live aligned block. Moving Allocation
        // handles never moves their bytes. No slice of an entire block is
        // formed here. Cursor advances before returning, and reset, clear
        // and drop all require exclusive access once every loan ends.
        Ok(unsafe { std::slice::from_raw_parts_mut(ptr.as_ptr().add(offset), bytes) })
    }

    /// Retain at most one ordinary first block for reuse.
    pub fn reset(&mut self) {
        let blocks = self.blocks.get_mut();
        let keep = blocks
            .first()
            .is_some_and(|b| b.capacity() == self.block_size);
        blocks.truncate(usize::from(keep));
        self.offset.set(0);
    }

    /// Release all backing blocks.
    pub fn clear(&mut self) {
        self.blocks.get_mut().clear();
        self.offset.set(0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AlignedBufferPool, MemoryManager, MemoryManagerConfig, MemoryPool};

    #[test]
    fn null_from_host_rolls_back_after_admission() {
        let mm = MemoryManager::new(
            MemoryManagerConfig {
                thread_slab_bytes: brew_common::ByteSize::from_bytes(1),
                ..Default::default()
            },
            usize::MAX,
        )
        .unwrap();
        let allocator = Allocator::new(mm.pool_tracker(MemoryPool::Background));
        let layout = Layout::new::<[u64; 2]>();
        let token = allocator.tracker().reserve(32).unwrap();
        FAIL_NEXT.set(true);
        assert!(allocator.allocate_reserved(layout, token).is_err());
        assert_eq!(mm.root_tracker().reserved_bytes(), 0);
        assert_eq!(mm.root_tracker().allocation_stats(), Default::default());
        let mut bytes = allocator.allocate(layout).unwrap();
        bytes.as_mut_slice().fill(42);
        let ptr = bytes.as_slice().as_ptr();
        let before = mm.root_tracker().allocation_stats();
        for size in [32, 8] {
            FAIL_NEXT.set(true);
            assert!(bytes.resize(size).is_err());
            assert_eq!(bytes.as_slice().as_ptr(), ptr);
            assert_eq!(bytes.capacity(), layout.size());
            assert_eq!(bytes.align(), layout.align());
            assert!(Arc::ptr_eq(bytes.tracker(), allocator.tracker()));
            assert_eq!(bytes.as_slice(), &[42; 16]);
            assert_eq!(mm.root_tracker().reserved_bytes(), 16);
            assert_eq!(mm.root_tracker().allocation_stats(), before);
        }
        let arena = Arena::new(allocator, 64).unwrap();
        let first = arena.allocate(60, 4).unwrap();
        first[0] = 1;
        FAIL_NEXT.set(true);
        assert!(arena.allocate(16, 8).is_err());
        arena.allocate(4, 4).unwrap()[0] = 2;
        assert_eq!(first[0], 1);
        assert_eq!(mm.root_tracker().reserved_bytes(), 80);
        let pool = AlignedBufferPool::new(4096, 65536, &mm).unwrap();
        FAIL_NEXT.set(true);
        assert!(
            pool.try_acquire(1, 4096, AllocationPriority::Normal)
                .is_err()
        );
        assert_eq!(mm.root_tracker().reserved_bytes(), 80);
        drop((arena, bytes));
        assert_eq!(mm.root_tracker().reserved_bytes(), 0);
        assert_eq!(mm.root_tracker().allocation_stats().allocated_bytes, 80);
        assert_eq!(mm.root_tracker().allocation_stats().freed_bytes, 80);
    }
}
