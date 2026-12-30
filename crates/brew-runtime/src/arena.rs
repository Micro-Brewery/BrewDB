//! Aligned short-lived byte ranges backed by managed allocations.

use std::cell::{Cell, RefCell};

use crate::allocator::{Allocation, Allocator, checked_layout};
use brew_common::BrewError;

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
            let padding = block
                .as_non_null()
                .as_ptr()
                .wrapping_add(cursor)
                .align_offset(align);
            let start = cursor.checked_add(padding)?;
            (bytes <= block.capacity().checked_sub(start)?).then_some((block.as_non_null(), start))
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
                let ptr = block.as_non_null();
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
    use crate::allocator::FAIL_NEXT;
    use crate::{MemoryManager, MemoryManagerConfig, MemoryPool};

    fn manager() -> std::sync::Arc<MemoryManager> {
        MemoryManager::new(
            MemoryManagerConfig {
                thread_slab_bytes: brew_common::ByteSize::from_bytes(1),
                ..Default::default()
            },
            usize::MAX,
        )
        .unwrap()
    }

    #[test]
    fn arena_accounts_whole_blocks_and_reuses_only_after_reset() {
        let mm = manager();
        let owner = Allocator::new(mm.pool_tracker(MemoryPool::Background));
        let mut arena = Arena::new(owner, 128).unwrap();
        let first = arena.allocate(3, 64).unwrap();
        first.fill(11);
        let addr = first.as_ptr();
        let second = arena.allocate(32, 32).unwrap();
        second.fill(2);
        assert_eq!(second.as_ptr() as usize, addr as usize + 32);
        assert_eq!(mm.root_tracker().reserved_bytes(), 128);
        assert!(arena.allocate(usize::MAX, 8).is_err());
        assert!(arena.allocate(8, 3).is_err());
        let large = arena.allocate(513, 4096).unwrap();
        assert_eq!(large.as_ptr() as usize % 4096, 0);
        assert_eq!(first, &[11; 3]);
        assert_eq!(second, &[2; 32]);
        assert_eq!(mm.root_tracker().allocation_stats().live_bytes, 641);
        arena.reset();
        assert_eq!(mm.root_tracker().reserved_bytes(), 128);
        assert_eq!(arena.allocate(128, 64).unwrap().as_ptr(), addr);
        assert_eq!(mm.root_tracker().allocation_stats().allocated_bytes, 641);
        arena.clear();
        assert_eq!(mm.root_tracker().reserved_bytes(), 0);
        assert_eq!(mm.root_tracker().allocation_stats().live_bytes, 0);
    }

    #[test]
    fn failed_block_growth_keeps_existing_loans_and_cursor() {
        let mm = manager();
        let allocator = Allocator::new(mm.pool_tracker(MemoryPool::Background));
        let arena = Arena::new(allocator, 64).unwrap();
        let first = arena.allocate(60, 4).unwrap();
        first[0] = 1;
        FAIL_NEXT.set(true);
        assert!(arena.allocate(16, 8).is_err());
        arena.allocate(4, 4).unwrap()[0] = 2;
        assert_eq!(first[0], 1);
        assert_eq!(mm.root_tracker().reserved_bytes(), 64);
        drop(arena);
        assert_eq!(mm.root_tracker().reserved_bytes(), 0);
    }
}
