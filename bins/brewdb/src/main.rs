//! BrewDB standalone server entry point (Layer 4).

#[cfg(feature = "mimalloc")]
mod heap;

#[cfg(feature = "mimalloc")]
#[global_allocator]
static ALLOCATOR: heap::MiMalloc = heap::MiMalloc;

fn main() {
    // Server bootstrap is implemented in M5.1.
}
