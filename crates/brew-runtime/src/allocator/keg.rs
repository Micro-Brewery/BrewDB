//! Shared Keg heap, adapted from brew-cli at 63db6a1a.
//! Dispatch is determined by layout alone so any thread can grow or free a block.
//! The mapping cache never calls Rust allocation while it holds its lock.

use std::alloc::{GlobalAlloc, Layout};
use std::sync::{Mutex, PoisonError};

use libmimalloc_sys::{
    mi_free, mi_malloc, mi_malloc_aligned, mi_realloc, mi_realloc_aligned, mi_zalloc,
    mi_zalloc_aligned,
};

// Use the plain path only when mimalloc guarantees natural alignment.
const GIVEN: usize = 2 * size_of::<usize>();
const fn given(size: usize, align: usize) -> bool {
    align <= GIVEN && align <= size
}

// Reduce the number of medium size classes per thread.
const ROUNDED_FROM: usize = 1025;
const ROUNDED_UPTO: usize = 128 * 1024;
const fn binned(size: usize) -> usize {
    if size >= ROUNDED_FROM && size <= ROUNDED_UPTO {
        size.next_power_of_two()
    } else {
        size
    }
}
const MAPPED_FROM: usize = 256 * 1024;

/// Platforms with the Linux mremap path.
const MAPS: bool = cfg!(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
));

/// The smallest page size Linux has, and so an alignment every mapping has.
const PAGE: usize = 4096;

// Both retained memory and lock-held search time are bounded.
const KEPT_BYTES: usize = 256 << 20;
const KEPT_BLOCKS: usize = 256;

fn paged(size: usize) -> usize {
    // AArch64 kernels may use 16 or 64 KiB pages. Splitting at 4 KiB there
    // could unmap live neighbors. Keep the same 4 KiB routing cutoff.
    #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
    let page = {
        // SAFETY: _SC_PAGESIZE queries a process constant and has no pointer arguments.
        match unsafe { libc::sysconf(libc::_SC_PAGESIZE) } {
            16384 => 16384,
            65536 => 65536,
            4096 => PAGE,
            _ => std::process::abort(), // Cannot safely split an unknown page size.
        }
    };
    #[cfg(not(all(target_os = "linux", target_arch = "aarch64")))]
    let page = PAGE;
    size.div_ceil(page) * page
}

/// Disjoint free page ranges, oldest first. Split on reuse and merge on return.
struct Kept {
    ranges: [(usize, usize); KEPT_BLOCKS],
    count: usize,
    bytes: usize,
    hits: u64,
    misses: u64,
    trimmed: u64,
    unmap_failures: u64,
}

static KEPT: Mutex<Kept> = Mutex::new(Kept::new());

/// Free ranges detached for unmapping after releasing the lock.
type Out = ([(usize, usize); KEPT_BLOCKS + 1], usize);

impl Kept {
    const fn new() -> Self {
        Self {
            ranges: [(0, 0); KEPT_BLOCKS],
            count: 0,
            bytes: 0,
            hits: 0,
            misses: 0,
            trimmed: 0,
            unmap_failures: 0,
        }
    }

    // Take only complete free pages, oldest first. Clip before rounding so
    // even usize::MAX is safe. The detached prefix has a single owner.
    fn detach(&mut self, target: usize) -> Out {
        let mut remaining = paged(target.min(self.bytes));
        let mut out = ([(0, 0); KEPT_BLOCKS + 1], 0);
        let mut removed = 0;
        self.bytes -= remaining;
        while remaining != 0 {
            let (start, len) = self.ranges[removed];
            let take = remaining.min(len);
            out.0[out.1] = (start, take);
            out.1 += 1;
            remaining -= take;
            if take == len {
                removed += 1;
            } else {
                self.ranges[removed] = (start + take, len - take);
            }
        }
        self.ranges.copy_within(removed..self.count, 0);
        self.count -= removed;
        out
    }

    fn remove(&mut self, at: usize) -> (usize, usize) {
        let range = self.ranges[at];
        self.ranges.copy_within(at + 1..self.count, at);
        self.count -= 1;
        self.bytes -= range.1;
        range
    }

    /// The start of `len` bytes cut from the shortest range that holds them, with what is left of
    /// that range still kept.
    fn fit(&mut self, len: usize) -> Option<usize> {
        let lens = self.ranges[..self.count]
            .iter()
            .map(|range| range.1)
            .enumerate();
        let (at, _) = lens
            .filter(|&(_, have)| have >= len)
            .min_by_key(|&(_, have)| have)?;
        let (start, have) = self.ranges[at];
        if have == len {
            self.remove(at);
        } else {
            self.ranges[at] = (start + len, have - len);
            self.bytes -= len;
        }
        Some(start)
    }

    /// The longest range, taken whole, for a block bigger than any of them.
    fn longest(&mut self) -> Option<(usize, usize)> {
        let lens = self.ranges[..self.count]
            .iter()
            .map(|range| range.1)
            .enumerate();
        let (at, _) = lens.max_by_key(|&(_, have)| have)?;
        Some(self.remove(at))
    }

    /// Whether `len` bytes starting at `start` were kept and are now taken, which is how a block
    /// ending at `start` grows where it is.
    fn after(&mut self, start: usize, len: usize) -> bool {
        let Some(at) = self.ranges[..self.count]
            .iter()
            .position(|range| range.0 == start)
        else {
            return false;
        };
        let (_, have) = self.ranges[at];
        if have < len {
            return false;
        }
        if have == len {
            self.remove(at);
        } else {
            self.ranges[at] = (start + len, have - len);
            self.bytes -= len;
        }
        true
    }

    /// Keeps a range, joined to any kept range on either side of it, and returns what had to leave
    /// to keep the set inside its bounds, oldest first. A range past the bound leaves itself.
    fn put(&mut self, mut start: usize, mut len: usize) -> Out {
        loop {
            let ranges = &self.ranges[..self.count];
            if let Some(at) = ranges.iter().position(|range| range.0 + range.1 == start) {
                let (before, more) = self.remove(at);
                (start, len) = (before, len + more);
            } else if let Some(at) = ranges.iter().position(|range| range.0 == start + len) {
                len += self.remove(at).1;
            } else {
                break;
            }
        }
        let mut out = ([(0, 0); KEPT_BLOCKS + 1], 0);
        if len > KEPT_BYTES {
            out.0[0] = (start, len);
            out.1 = 1;
            return out;
        }
        while self.count == KEPT_BLOCKS || self.bytes + len > KEPT_BYTES {
            out.0[out.1] = self.remove(0);
            out.1 += 1;
        }
        self.ranges[self.count] = (start, len);
        self.count += 1;
        self.bytes += len;
        out
    }
}

fn kept() -> std::sync::MutexGuard<'static, Kept> {
    KEPT.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Keeps `len` bytes of mapping at `start` and unmaps whatever that pushed out.
///
/// # Safety
///
/// The range is mapped, on a page at both ends, and nothing reads it after.
unsafe fn keep(start: usize, len: usize) {
    let detached = kept().put(start, len);
    // SAFETY: put returns only disjoint free pages now owned by this call.
    unsafe { release_ranges(detached) };
}

/// # Safety
/// All ranges must be detached from the cache with no live references.
unsafe fn release_ranges((ranges, count): Out) -> usize {
    let mut released = 0;
    for &(start, len) in &ranges[..count] {
        // SAFETY: no allocator lock is held and no other caller owns these pages.
        if unsafe { mmap::unmap(start as *mut u8, len) } {
            released += len;
        } else {
            // Never expose a failed range for reuse or claim it as released.
            let mut cache = kept();
            cache.unmap_failures = cache.unmap_failures.saturating_add(1);
        }
    }
    released
}

/// A mapping for a block of `size` bytes, out of the kept ranges when they have one and fresh
/// otherwise, with how many of its first bytes hold whatever was last in them, which is none for a
/// fresh one.
fn mapping(size: usize) -> (*mut u8, usize) {
    let len = paged(size);
    let (fit, longest) = {
        let mut kept = kept();
        match kept.fit(len) {
            Some(start) => {
                kept.hits = kept.hits.saturating_add(1);
                (Some(start), None)
            }
            None => {
                kept.misses = kept.misses.saturating_add(1);
                (None, kept.longest())
            }
        }
    };
    if let Some(start) = fit {
        return (start as *mut u8, size);
    }
    if let Some((start, have)) = longest {
        let block = start as *mut u8;
        // SAFETY: `block` is `have` bytes of mapping that nothing holds any more.
        let grown = unsafe { mmap::remap(block, have, len) };
        if !grown.is_null() {
            return (grown, have);
        }
        // SAFETY: as above, and the failed resize left it as it was.
        unsafe { keep(start, have) };
    }
    (mmap::map(size), 0)
}

/// A mapped block of `old` bytes made `new` bytes long, keeping its first `old.min(new)` bytes, or
/// null with the block left as it was.
///
/// A block that shrinks keeps its tail rather than unmapping it, and one that grows takes the kept
/// range right after it when there is one, so a vector that doubles into the space a vector before
/// it held grows without a page fault. Failing that it moves into a kept range long enough, which
/// copies what it holds and still faults nothing, and only then asks the kernel to resize it.
///
/// # Safety
///
/// `block` is a mapped block of `old` bytes that [`mapping`] or this made.
unsafe fn remapping(block: *mut u8, old: usize, new: usize) -> *mut u8 {
    let (from, to) = (paged(old), paged(new));
    let start = block as usize;
    if to <= from {
        if to < from {
            // SAFETY: the tail past `to` is the block's own and nothing reads it after.
            unsafe { keep(start + to, from - to) };
        }
        return block;
    }
    let moved = {
        let mut kept = kept();
        if kept.after(start + from, to - from) {
            return block;
        }
        kept.fit(to)
    };
    if let Some(moved) = moved {
        let moved = moved as *mut u8;
        // SAFETY: `moved` is `to` bytes nothing else holds, and the block is `old` bytes apart
        // from it, which are then kept since nothing reads them after.
        unsafe {
            std::ptr::copy_nonoverlapping(block, moved, old);
            keep(start, from);
        }
        return moved;
    }
    // SAFETY: the caller's.
    let grown = unsafe { mmap::remap(block, old, new) };
    if !grown.is_null() {
        return grown;
    }
    // A block put together out of two kept ranges can span two of the kernel's mappings, which
    // `mremap` refuses, so the last way is a fresh mapping and a copy.
    let fresh = mmap::map(new);
    if !fresh.is_null() {
        // SAFETY: as for a kept range above.
        unsafe {
            std::ptr::copy_nonoverlapping(block, fresh, old);
            keep(start, from);
        }
    }
    fresh
}

/// Whether a block of this size and alignment is a mapping of its own.
///
/// A pure function of the layout, so that the call that frees or grows a block, which is given the
/// layout it was made with, reaches the same answer the call that made it did.
const fn mapped(size: usize, align: usize) -> bool {
    MAPS && size >= MAPPED_FROM && align <= PAGE
}

#[cfg(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
))]
mod mmap {

    use libc::{
        MAP_ANONYMOUS, MAP_FAILED, MAP_PRIVATE, MREMAP_MAYMOVE, PROT_READ, PROT_WRITE, mremap,
        munmap,
    };
    /// A fresh zeroed mapping of at least `size` bytes, or null.
    pub(super) fn map(size: usize) -> *mut u8 {
        // SAFETY: an anonymous private mapping at an address of the kernel's choosing touches no
        // memory the program holds.
        let block = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                size,
                PROT_READ | PROT_WRITE,
                MAP_PRIVATE | MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if block == MAP_FAILED {
            std::ptr::null_mut()
        } else {
            block.cast()
        }
    }

    #[cfg(test)]
    thread_local! {
        pub(super) static FAIL_UNMAP: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    }

    /// Gives back a mapping [`map`] or [`remap`] made of `size` bytes.
    ///
    /// # Safety
    ///
    /// `block` is such a mapping and nothing reads it after.
    pub(super) unsafe fn unmap(block: *mut u8, size: usize) -> bool {
        #[cfg(test)]
        if FAIL_UNMAP.replace(false) {
            return false;
        }
        // SAFETY: the caller's. The kernel rounds the length up to the page as it did at the map.
        unsafe { munmap(block.cast(), size) == 0 }
    }

    /// The mapping of `old` bytes at `block` resized to `new`, moved if it has to be, or null with
    /// the old one left as it was.
    ///
    /// # Safety
    ///
    /// `block` is a mapping [`map`] or [`remap`] made of `old` bytes.
    pub(super) unsafe fn remap(block: *mut u8, old: usize, new: usize) -> *mut u8 {
        // SAFETY: the caller's, and a failed resize leaves the mapping where it was.
        let moved = unsafe { mremap(block.cast(), old, new, MREMAP_MAYMOVE) };
        if moved == MAP_FAILED {
            std::ptr::null_mut()
        } else {
            moved.cast()
        }
    }
}

/// The stand in where nothing is mapped, which [`mapped`] never lets anything reach.
#[cfg(not(all(
    target_os = "linux",
    any(target_arch = "x86_64", target_arch = "aarch64")
)))]
mod mmap {
    pub(super) fn map(_size: usize) -> *mut u8 {
        std::ptr::null_mut()
    }

    pub(super) unsafe fn unmap(_block: *mut u8, _size: usize) -> bool {
        false
    }

    pub(super) unsafe fn remap(_block: *mut u8, _old: usize, _new: usize) -> *mut u8 {
        std::ptr::null_mut()
    }
}

/// The same physical heap can serve managed allocations and a binary's
/// global allocator. All instances share one bounded mapping cache.
/// Constructing this value never changes the host's global allocator.
#[derive(Debug)]
pub struct KegAllocator;

/// One process-wide view of free mappings. Totals are cumulative.
/// In-flight detached ranges are neither cached nor counted as released yet.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct KegCacheSnapshot {
    pub cached_bytes: usize,
    pub cached_ranges: usize,
    /// New mapped blocks served in full by a cached range.
    pub hits_total: u64,
    /// No full fit, including when a smaller cached range is later expanded.
    pub misses_total: u64,
    /// Successful trim and purge bytes only. Excludes automatic cap evictions.
    pub trimmed_bytes_total: u64,
    /// Failed munmap calls from both explicit cleanup and cap evictions.
    pub unmap_failures_total: u64,
}

impl KegAllocator {
    /// Register the six process-wide mapping metrics once alongside the Runtime
    /// managers. The mapping cache remains observable after those managers drop.
    pub fn register_metrics(
        registry: &mut brew_common::MetricsRegistry,
    ) -> brew_common::BrewResult<()> {
        use brew_common::{
            MetricDescriptor,
            MetricKind::{Counter, Gauge},
            MetricUnit::{Bytes, Count},
            MetricValue,
        };
        let metric = MetricDescriptor::new;

        registry.register_batch(
            vec![
                metric("keg.cached_bytes", "Free mapped capacity", Gauge, Bytes),
                metric("keg.cached_ranges", "Free mapping ranges", Gauge, Count),
                metric("keg.hits_total", "Full mapping cache fits", Counter, Count),
                metric(
                    "keg.misses_total",
                    "Mappings without a full fit",
                    Counter,
                    Count,
                ),
                metric(
                    "keg.trimmed_bytes_total",
                    "Successfully unmapped by explicit or pressure cleanup",
                    Counter,
                    Bytes,
                ),
                metric(
                    "keg.unmap_failures_total",
                    "Failed unmap calls including automatic evictions",
                    Counter,
                    Count,
                ),
            ],
            move || {
                let s = Self::snapshot();
                Some(vec![
                    MetricValue::Gauge(s.cached_bytes as i128),
                    MetricValue::Gauge(s.cached_ranges as i128),
                    MetricValue::Counter(s.hits_total),
                    MetricValue::Counter(s.misses_total),
                    MetricValue::Counter(s.trimmed_bytes_total),
                    MetricValue::Counter(s.unmap_failures_total),
                ])
            },
        )
    }

    /// Free mapped bytes in the process cache. This is neither RSS nor a reservation.
    pub fn cached_bytes() -> usize {
        kept().bytes
    }

    pub fn snapshot() -> KegCacheSnapshot {
        let cache = kept();
        KegCacheSnapshot {
            cached_bytes: cache.bytes,
            cached_ranges: cache.count,
            hits_total: cache.hits,
            misses_total: cache.misses,
            trimmed_bytes_total: cache.trimmed,
            unmap_failures_total: cache.unmap_failures,
        }
    }

    /// Try to release `target` bytes, rounded up to a page and limited to
    /// available free mappings. Returns only bytes successfully unmapped.
    pub fn trim(target: usize) -> usize {
        let detached = {
            let mut cache = kept();
            if target == 0 || cache.bytes == 0 {
                return 0;
            }
            cache.detach(target)
        };
        // SAFETY: detach removed these free pages under the cache lock.
        let released = unsafe { release_ranges(detached) };
        let mut cache = kept();
        cache.trimmed = cache.trimmed.saturating_add(released as u64);
        released
    }

    /// Release all mappings free at the instant of detachment.
    pub fn purge() -> usize {
        Self::trim(usize::MAX)
    }
}

// SAFETY: layout determines the backend on every thread. Ordinary blocks
// follow mimalloc's natural alignment rules or use its aligned API. Mappings
// satisfy every supported alignment, and only disjoint free ranges enter
// the cache. Each zeroed request clears dirty pages before returning them.
unsafe impl GlobalAlloc for KegAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if mapped(layout.size(), layout.align()) {
            return mapping(layout.size()).0;
        }
        // SAFETY: mimalloc takes any size, and [`given`] picks the call that answers this
        // alignment.
        unsafe {
            if given(layout.size(), layout.align()) {
                mi_malloc(binned(layout.size())).cast()
            } else {
                mi_malloc_aligned(binned(layout.size()), layout.align()).cast()
            }
        }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        if mapped(layout.size(), layout.align()) {
            // A fresh mapping is zeroed by the kernel and a kept one is not. Growing a kept one
            // adds pages the kernel zeroes too, so only the part the last block had is cleared.
            let (block, used) = mapping(layout.size());
            if used > 0 && !block.is_null() {
                // SAFETY: the block is a mapping of `layout.size()` bytes and `used` is no more.
                unsafe { std::ptr::write_bytes(block, 0, used) };
            }
            return block;
        }
        // SAFETY: as [`GlobalAlloc::alloc`], and the zeroing is mimalloc's own.
        unsafe {
            if given(layout.size(), layout.align()) {
                mi_zalloc(binned(layout.size())).cast()
            } else {
                mi_zalloc_aligned(binned(layout.size()), layout.align()).cast()
            }
        }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        // SAFETY: the pointer came from one of the calls above with this layout. A mapped one is
        // unmapped, and the rest are mimalloc's, which `mi_free` takes back whichever call made
        // them.
        unsafe {
            if mapped(layout.size(), layout.align()) {
                keep(ptr as usize, paged(layout.size()));
            } else {
                mi_free(ptr.cast());
            }
        }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        // SAFETY: dispatch by the original layout. On the mimalloc path, `layout.align()` is
        // the alignment the block still has to
        // have. The smaller of the two sizes is the one asked about, because the block has to be
        // aligned enough both as it is and as it will be, and the plain call is only taken when
        // both of those are a size mimalloc aligns anyway.
        unsafe {
            let was = mapped(layout.size(), layout.align());
            let will = mapped(size, layout.align());
            if was && will {
                return remapping(ptr, layout.size(), size);
            }
            if was || will {
                // Across the bound the block changes hands, so it is copied into one the other
                // side made, and the old one is kept if that fails, as `realloc` promises.
                let grown = Layout::from_size_align_unchecked(size, layout.align());
                let moved = self.alloc(grown);
                if !moved.is_null() {
                    std::ptr::copy_nonoverlapping(ptr, moved, layout.size().min(size));
                    self.dealloc(ptr, layout);
                }
                return moved;
            }
            if given(layout.size().min(size), layout.align()) {
                mi_realloc(ptr.cast(), binned(size)).cast()
            } else {
                mi_realloc_aligned(ptr.cast(), binned(size), layout.align()).cast()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::alloc::{GlobalAlloc, Layout};

    use super::{
        GIVEN, KEPT_BLOCKS, KEPT_BYTES, KegAllocator, Kept, MAPPED_FROM, MAPS, PAGE, ROUNDED_FROM,
        ROUNDED_UPTO, binned, given, mapped,
    };

    /// The alignments the engine actually asks for take the plain call, and the ones that would not
    /// be served by it do not.
    #[test]
    fn an_alignment_mimalloc_gives_anyway_is_not_asked_for() {
        assert!(given(16_384, 8), "a column of two thousand i64");
        assert_eq!(given(32_768, 16), GIVEN >= 16);
        assert!(given(1, 1), "a byte");
        assert!(given(GIVEN, GIVEN), "a block exactly its own alignment");

        assert!(
            !given(4_096, 64),
            "a cache line aligned block still has to ask"
        );
        assert!(
            !given(GIVEN / 2, GIVEN),
            "a block narrower than its alignment still has to ask"
        );
        assert!(!given(0, 1), "and a block of nothing is nobody's fast path");
    }

    /// A block from a kilobyte to 128 KiB is rounded up to a power of two and nothing else is
    /// touched.
    #[test]
    fn only_a_block_from_a_kilobyte_to_a_medium_one_is_rounded() {
        assert_eq!(
            binned(ROUNDED_FROM - 1),
            ROUNDED_FROM - 1,
            "a kilobyte is already a class"
        );
        assert_eq!(binned(ROUNDED_FROM), 2 * 1024);
        assert_eq!(binned(5 * 1024), 8 * 1024, "a selection of 1280 rows");
        assert_eq!(
            binned(40 * 1024),
            64 * 1024,
            "a column of five thousand i64"
        );
        assert_eq!(
            binned(64 * 1024),
            64 * 1024,
            "a column of 8192 i64 is already a class"
        );
        assert_eq!(binned(ROUNDED_UPTO), ROUNDED_UPTO);
        assert_eq!(
            binned(ROUNDED_UPTO + 1),
            ROUNDED_UPTO + 1,
            "a large block has a span of its own"
        );
        assert_eq!(binned(0), 0);
    }

    /// Only a block from the bound up, at no more than a page of alignment, is mapped, and only
    /// where mapping is on.
    #[test]
    fn only_a_big_block_is_mapped() {
        assert_eq!(mapped(MAPPED_FROM, 8), MAPS);
        assert_eq!(
            mapped(64 << 20, PAGE),
            MAPS,
            "a page of alignment is a mapping's own"
        );
        assert!(
            !mapped(MAPPED_FROM - 1, 8),
            "a medium block stays with mimalloc"
        );
        assert!(
            !mapped(MAPPED_FROM, 2 * PAGE),
            "and so does one that wants more than a page"
        );
        assert!(!mapped(0, 1));
    }

    /// A block takes its length out of the shortest kept range that holds it, grows into the range
    /// right after it, and ranges freed next to each other join again.
    #[test]
    fn a_kept_range_is_cut_and_joined() {
        const K: usize = 1 << 10;
        let mut kept = Kept::new();
        assert_eq!(kept.put(1 << 30, 64 * K).1, 0);
        assert_eq!(kept.put(2 << 30, 1024 * K).1, 0);
        assert_eq!(
            kept.fit(256 * K),
            Some(2 << 30),
            "the shortest range that holds it"
        );
        assert_eq!(kept.bytes, 832 * K, "and the rest of it stays kept");
        assert!(
            kept.after((2 << 30) + 256 * K, 256 * K),
            "a block grows where it is"
        );
        assert!(
            !kept.after((2 << 30) + 256 * K, 256 * K),
            "but only into what is kept"
        );
        assert_eq!(kept.put(2 << 30, 512 * K).1, 0);
        assert_eq!(kept.count, 2, "the freed block joined the range after it");
        assert_eq!(
            kept.longest(),
            Some((2 << 30, 1024 * K)),
            "and is whole again"
        );
        let (out, left) = kept.put(3 << 30, KEPT_BYTES);
        assert_eq!(
            &out[..left],
            &[(1 << 30, 64 * K)],
            "the oldest goes to make room"
        );
        assert_eq!(
            kept.put((3 << 30) + (512 << 20), KEPT_BYTES + PAGE).1,
            1,
            "a range past the bound leaves"
        );
    }

    #[test]
    fn separated_parallel_workspaces_are_reused_within_the_byte_budget() {
        let mut kept = Kept::new();
        let bytes = 2 << 20;
        for lane in 0..40 {
            let (_, evicted) = kept.put((lane + 1) * bytes * 2, bytes);
            assert_eq!(
                evicted, 0,
                "a parallel workspace still fits the retained working set"
            );
        }
        assert_eq!(kept.bytes, 40 * bytes);
        for _ in 0..40 {
            assert!(kept.fit(bytes).is_some());
        }
        assert_eq!(kept.count, 0);
        assert_eq!(kept.bytes, 0);
    }

    #[test]
    fn retained_workspaces_obey_both_eviction_bounds() {
        let mut kept = Kept::new();
        for lane in 0..KEPT_BLOCKS + 5 {
            let (out, evicted) = kept.put((lane + 1) * PAGE * 2, PAGE);
            assert!(kept.count <= KEPT_BLOCKS);
            assert!(kept.bytes <= KEPT_BYTES);
            assert_eq!(evicted, usize::from(lane >= KEPT_BLOCKS));
            if evicted != 0 {
                assert_eq!(out[0], ((lane + 1 - KEPT_BLOCKS) * PAGE * 2, PAGE));
            }
        }
        let (_, evicted) = kept.put(1 << 30, KEPT_BYTES);
        assert_eq!(evicted, KEPT_BLOCKS);
        assert_eq!(kept.count, 1);
        assert_eq!(kept.bytes, KEPT_BYTES);
        let (out, evicted) = kept.put(2 << 30, KEPT_BYTES + PAGE);
        assert_eq!(evicted, 1);
        assert_eq!(out[0], (2 << 30, KEPT_BYTES + PAGE));
        assert_eq!(kept.bytes, KEPT_BYTES);
    }

    #[test]
    fn detach_spans_whole_ranges_and_leaves_a_partial_tail() {
        let mut cache = Kept::new();
        let unit = super::paged(1);
        for i in 1..=KEPT_BLOCKS {
            cache.put(i * 4 * unit, 2 * unit);
        }
        let (ranges, count) = cache.detach(3 * unit);
        assert_eq!(&ranges[..count], &[(4 * unit, 2 * unit), (8 * unit, unit)]);
        assert_eq!(cache.ranges[0], (9 * unit, unit));
        assert_eq!(cache.count, KEPT_BLOCKS - 1);
        assert_eq!(cache.bytes, (2 * KEPT_BLOCKS - 3) * unit);
        assert_eq!(cache.detach(usize::MAX).1, KEPT_BLOCKS - 1);
        assert_eq!((cache.count, cache.bytes), (0, 0));
    }

    #[cfg(all(
        target_os = "linux",
        any(target_arch = "x86_64", target_arch = "aarch64")
    ))]
    #[test]
    fn failed_unmap_counts_one_failure_and_no_released_bytes() {
        let len = super::paged(1);
        let ptr = super::mmap::map(len);
        assert!(!ptr.is_null());
        let mut batch = ([(0, 0); KEPT_BLOCKS + 1], 1);
        batch.0[0] = (ptr as usize, len);
        let before = KegAllocator::snapshot().unmap_failures_total;
        super::mmap::FAIL_UNMAP.set(true);
        // SAFETY: the batch owns one private page. The injected failure leaves
        // it intact for the real unmap below.
        unsafe {
            assert_eq!(super::release_ranges(batch), 0);
            assert!(super::mmap::unmap(ptr, len));
        }
        assert_eq!(KegAllocator::snapshot().unmap_failures_total, before + 1);
    }

    /// A freed big block comes back to the next one, grown or shrunk to it, and a zeroed one reads
    /// as zeros even though the block before it wrote to every byte.
    #[test]
    fn a_kept_mapping_comes_back_cleared() {
        let heap = KegAllocator;
        for size in [
            MAPPED_FROM * 4,
            MAPPED_FROM * 2 + 5,
            MAPPED_FROM * 8,
            MAPPED_FROM * 8,
        ] {
            let layout = Layout::from_size_align(size, 8).expect("a layout");
            // SAFETY: the block is `size` bytes and is freed with the layout it was made with.
            unsafe {
                let block = heap.alloc_zeroed(layout);
                assert!(!block.is_null());
                assert!(
                    (0..size).step_by(509).all(|at| block.add(at).read() == 0),
                    "{size}"
                );
                assert_eq!(block.add(size - 1).read(), 0, "the last byte of {size}");
                block.write_bytes(0xa5, size);
                heap.dealloc(block, layout);
            }
        }
    }

    /// A block keeps what was written to it as it grows within the mappings, shrinks back across
    /// the bound to mimalloc and grows across it again, and a zeroed one reads as zeros.
    #[test]
    fn a_block_keeps_its_bytes_across_the_bound() {
        let heap = KegAllocator;
        let fill = |block: *mut u8, size: usize| {
            for at in (0..size).step_by(4093) {
                // SAFETY: `at` is inside the block of `size` bytes.
                unsafe { block.add(at).write((at % 251) as u8) };
            }
        };
        let check = |block: *const u8, size: usize| {
            for at in (0..size).step_by(4093) {
                // SAFETY: as in `fill`.
                assert_eq!(
                    unsafe { block.add(at).read() },
                    (at % 251) as u8,
                    "byte {at}"
                );
            }
        };
        // SAFETY: each call is given the layout the block has at that point.
        unsafe {
            let small = 100 * 1024;
            let layout = Layout::from_size_align(MAPPED_FROM + 3, 8).expect("a layout");
            let block = heap.alloc_zeroed(layout);
            assert!(!block.is_null());
            assert!(
                (0..layout.size())
                    .step_by(997)
                    .all(|at| block.add(at).read() == 0)
            );
            fill(block, layout.size());
            let big = 8 << 20;
            let block = heap.realloc(block, layout, big);
            assert!(!block.is_null());
            check(block, layout.size());
            fill(block, big);
            let layout = Layout::from_size_align(big, 8).expect("a layout");
            let block = heap.realloc(block, layout, small);
            assert!(!block.is_null());
            check(block, small);
            let layout = Layout::from_size_align(small, 8).expect("a layout");
            let block = heap.realloc(block, layout, MAPPED_FROM * 2);
            assert!(!block.is_null());
            check(block, small);
            heap.dealloc(
                block,
                Layout::from_size_align(MAPPED_FROM * 2, 8).expect("a layout"),
            );
        }
    }

    #[test]
    fn overaligned_growth() {
        for align in [16, 64, PAGE, 2 * PAGE] {
            let mut layout = Layout::from_size_align(7, align).unwrap();
            // SAFETY: each successful resize replaces the sole live block and layout.
            unsafe {
                let mut block = KegAllocator.alloc_zeroed(layout);
                assert!(!block.is_null());
                block.write_bytes(0x42, 7);
                for size in [1307, MAPPED_FROM + 1, MAPPED_FROM * 3, 7] {
                    block = KegAllocator.realloc(block, layout, size);
                    assert!(!block.is_null());
                    assert_eq!(block as usize % align, 0);
                    assert_eq!(std::slice::from_raw_parts(block, 7), &[0x42; 7]);
                    layout = Layout::from_size_align(size, align).unwrap();
                }
                KegAllocator.dealloc(block, layout);
            }
        }
    }

    #[test]
    fn failed_mapping_growth_preserves_the_original_block() {
        if !MAPS {
            return;
        }
        // This valid layout exceeds Linux's entire userspace address range.
        let size = isize::MAX as usize & !(PAGE - 1);
        assert!(Layout::from_size_align(size, PAGE).is_ok());
        for old in [4096, MAPPED_FROM] {
            let layout = Layout::from_size_align(old, PAGE).unwrap();
            // SAFETY: failed realloc leaves the original allocation live.
            unsafe {
                let block = KegAllocator.alloc(layout);
                assert!(!block.is_null());
                block.write_bytes(0x56, old);
                assert!(KegAllocator.realloc(block, layout, size).is_null());
                assert!(
                    std::slice::from_raw_parts(block, old)
                        .iter()
                        .all(|&b| b == 0x56)
                );
                KegAllocator.dealloc(block, layout);
            }
        }
    }
}
