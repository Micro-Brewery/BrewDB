//! BrewDB standalone server entry point (Layer 4).

#[cfg(feature = "keg")]
#[global_allocator]
static ALLOCATOR: brew_runtime::KegAllocator = brew_runtime::KegAllocator;

fn main() {
    // Server bootstrap is implemented in M5.1.
}

#[cfg(all(test, feature = "keg"))]
#[test]
fn process_and_managed_storage_share_the_keg_policy() {
    use brew_runtime::{Allocator, MemoryManager};
    let manager = MemoryManager::new(Default::default(), usize::MAX).unwrap();
    let allocator = Allocator::new(manager.root_tracker().clone());
    let bytes = vec![0x55_u8; 512 * 1024];
    std::thread::spawn(move || {
        assert!(bytes.iter().all(|&b| b == 0x55));
        drop(bytes);
    })
    .join()
    .unwrap();
    let block = allocator
        .allocate(std::alloc::Layout::from_size_align(512 * 1024, 4096).unwrap())
        .unwrap();
    assert!(block.as_slice().iter().all(|&b| b == 0));
}
