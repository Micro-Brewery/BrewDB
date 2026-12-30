# BrewDB Columnar Memory Format, Compressed Execution Kernels, and Function System Detailed Design

[中文](../../zh/design/vector-engine.md) · English

This is the third subsystem detailed design document for the BrewDB standalone rewrite. It translates the [Product Positioning and Design Goals (L0)](../arch/goal.md), Sections 2 and 4 of [System Architecture (L1)](../arch/architecture.md), and [Cargo Workspace, Crate Topology, and Foundational Contracts](workspace.md) into an implementation-ready engineering design for three core crates: `brew-vector`, `brew-expr`, and `brew-functions`. It covers the in-process columnar batch format and 11 controlled compressed forms, three-state `Buffer<T>` ownership and exact single-charge accounting, `Validity` and lazy `Selection`, unified 16-byte `StringView`, shared expression IR and Tier-1 arithmetic fused kernels, two-layer `Fallback` slow-path telemetry, built-in function registration and in-place aggregate state contracts, configurable parameters, and module-level acceptance criteria.

## 1. Module Boundaries and Dataflow Overview

### 1.1 Crate Responsibility Boundaries and Dependency Guardrails

Following the 5-layer unidirectional dependency topology defined in [workspace.md](workspace.md), the columnar data plane, expression evaluator, and built-in function system are strictly separated into three orthogonal library crates:

| Crate | Layer | Direct Internal Dependencies | Core Responsibility Boundary | Prohibited Boundary Crossings |
| --- | --- | --- | --- | --- |
| `brew-vector` | Layer 0 | `brew-common` | In-process columnar batch format: `Vector`, 11 controlled `Form`s, schema-free hot-path `Chunk` (holding only `columns`/`row_count`/`selection`, validated on demand via `validate_against(&brew_common::Schema)`), `Selection`, three-state `Buffer<T>` ownership and zero-copy `BufferPin` (`unsafe trait` / ownership-erased borrow), `validate_vector_chunk_size`, `Validity`, `StringView`, `Fsst`, canonicalization and slicing primitives | **Must never depend on `brew-runtime`**, any SQL/Catalog/Planner crate, `arrow`/`parquet`, or any networking/protocol crate |
| `brew-expr` | Layer 3 | `brew-common`, `brew-vector` | Shared logical/physical expression IR (`ExprArena` and staged `ColumnRef`), `ExpressionExecutor` / `ExpressionState`, multi-predicate mask fusion, Tier-1 arithmetic `Fused` kernels, compressed-domain execution, and two-layer `Fallback` slow-path telemetry | Must never depend on `brew-runtime`, `brew-catalog`, `brew-planner`, or `brew-exec`; never schedules worker threads or performs disk I/O |
| `brew-functions` | Layer 3 | `brew-common`, `brew-vector`, `brew-expr`, `brew-catalog` | `FunctionDescriptor` semantic metadata, deterministic overload definitions, compact in-place aggregate state contracts, and vectorized kernels for all built-in scalar, aggregate, dedicated window, and table functions; registered uniformly into the `system` Catalog at Engine startup | **No separate `FunctionRegistry`**; never rewrites relational plans directly; must never depend on `brew-pipeline`, `brew-exec`, or `brew-runtime` |

This split enforces three core engineering boundaries:

1. **Mutual decoupling between `brew-vector` and `brew-runtime`.** `brew-vector` owns `BufferPin` (`unsafe trait` / ownership-erased read-only borrow contract) directly, while common downstream `brew-vortex` / `brew-cellar` zero-copy bridge `brew-runtime::CachedBlockPin` into `Buffer::Pinned` with zero knowledge of thread pools, cache eviction, or I/O scheduling. Consequently, `brew-expr`, `brew-tap`, `brew-pgwire`, and the `brewtap` CLI all reuse `brew-vector` without pulling in `brew-runtime`.
2. **Pure in-memory evaluation loop in `brew-expr`.** The expression evaluator consumes only `brew-vector::Chunk` / `Vector` and pre-bound function handles without touching Catalog, storage, or Runtime schedulers, enabling isolated unit tests and microbenchmarks across all fused and compressed kernels.
3. **Uniform registration of `brew-functions` into the `system` Catalog without a second registry.** All built-in functions are registered once at Engine startup via `brew_functions::register_builtins` into the reserved `system` database Catalog. Table functions inside `brew-functions` expose a `brew-pipeline`-agnostic batch producer contract that `brew-exec`'s `PhysicalTableScan` (or `brew-formats` external file table functions) adapts into a `brew-pipeline::Source` for Morsel scheduling.

### 1.2 End-to-End Dataflow Architecture Diagram

The diagram below traces columnar batches from storage scans into `brew-vector`, through `brew-expr` / `brew-functions` compressed fast paths or canonicalization fallbacks, and onward to downstream operators:

```text
+------------------------------------------------------------------------------+
| Scan Boundary: Vortex (brew-vortex) / Cellar (brew-cellar) / Parquet & CSV   |
|  - Cellar-managed blocks: CachedBlockPin bridged to BufferPin by vortex/cellar |
|  - Private buffers / external raw files: direct decode into Owned / Shared   |
+--------------------------------------+---------------------------------------+
                                       | emits Chunk (default VECTOR_SIZE = 8192)
                                       v
+------------------------------------------------------------------------------+
| brew-vector (Layer 0 · in-process columnar format; depends on brew-common)   |
|                                                                              |
|  Chunk { row_count, columns: Vec<Vector>, selection: Option<Selection> }     |
|    +-- Buffer<T> 3-state: Owned(Vec<T>) | Shared{Arc<Vec<T>>,from,len} | Pin |
|    +-- Validity  3-state: AllValid | AllInvalid | Mask(Bitmap) + Live<'l>    |
|    +-- 11 controlled #[non_exhaustive] Forms:                                |
|    |     Flat | Constant | Sequence | Dictionary | Gathered | BitPacked |    |
|    |     Rle  | StringView(16B) | Fsst | List(MAP/ARRAY) | Struct(UNION)     |
|    +-- Lazy Selection: { mask: Option<Box<[u64]>>, kept, OnceLock<Vec<u32>> }|
+--------------------------------------+---------------------------------------+
                                       | zero-copy compressed Vector + lazy Selection
                                       v
+------------------------------------------------------------------------------+
| brew-expr + brew-functions (Layer 3 · evaluation, fused kernels & functions) |
|                                                                              |
|   +------------------------------------+   +------------------------------+  |
|   | Compressed & Fused Path (0 Fallback) |   | #[non_exhaustive] Fallback   |  |
|   | - 64-row word mask (MASK_FLOOR=64) |   | - canonicalize_to_flat()     |  |
|   | - Tier-1 Fused math (BLOCK=256 +   |   | - generic Flat + Selection   |  |
|   |   Chunk interval overflow proof)   |   | - 2-layer Fallback telemetry:|  |
|   | - BitPacked/Dict/Rle/Fsst/Const    |   |   (1) process atomic matrix  |  |
|   | - In-place compact batch aggregate |   |   (2) thread delta -> Profile|  |
|   +-----------------+------------------+   +--------------+---------------+  |
|                     +------------------+------------------+                  |
+----------------------------------------+-------------------------------------+
                                         | compressed/canonical Chunks & agg states
                                         v
+------------------------------------------------------------------------------+
| Downstream Consumers: brew-exec (Filter / Projection / HashJoin / HashAgg /  |
|   Sort / Window / Write) · brew-cellar (Compaction) · brew-tap / brew-pgwire |
+------------------------------------------------------------------------------+
```

### 1.3 Default Execution Batch Size `VECTOR_SIZE = 8192`

`brew-vector` defines the compile-time default execution batch size constant **`pub const VECTOR_SIZE: usize = 8192;`**, aligned with the startup-frozen `vector_chunk_size = 8192` parameter in [runtime.md](runtime.md) (configurable as any positive integer multiple of `1024` up to `65536`):

1. **Exact multiple of FastLanes 1024-row SIMD width:** `8192 = 8 × 1024`, aligning cleanly with `BitPacked` and Vortex FastLanes 1024-row SIMD lane blocks without cross-block stitching;
2. **Empirical sweet spot balancing dispatch overhead and L2 cache residency:** Derived from measurements on original `main` across ClickBench and TPC-H—compared to `2048` rows, per-batch operator dispatch, expression step scheduling, cancellation checks, and state lookups drop by 4×, while fixed-width columns (`8192 × 8B = 64 KiB`), `Validity` bitmaps (`1 KiB`), and 16-byte `StringView` arrays (`8192 × 16B = 128 KiB`) still fit comfortably inside per-core L2 cache (typically 256 KiB–1 MiB) without spilling out of L2;
3. **Clean Morsel divisibility:** Default `scan_morsel_rows = 65536` divides cleanly into `8` standard `8192`-row Chunks; individual Chunks in flight may carry `0..=vector_chunk_size` rows (e.g., file tail batches or post-compaction chunks).

## 2. `Buffer<T>` Ownership, `BufferPin`, and Exact Accounting (`brew-vector`)

### 2.1 Why `'static` Handles Instead of Rust Lifetimes `'a`

In a Morsel-driven multithreaded columnar engine, attaching a borrow lifetime `'a` to `Buffer<'a, T>` causes severe lifetime contagion across the entire codebase:

- `'a` propagates transitively through `Buffer<'a, T>` → `Vector<'a>` → `Chunk<'a>` → operator `LocalState` / `GlobalState` → cross-thread `WorkerPool` task queues (`RunnableTask: Send + Sync + 'static`);
- When a `PipelineTask` suspends on slow I/O or output backpressure, it must retain its in-progress input `Chunk` inside `LocalState` and resume on another worker thread; Rust's borrow checker cannot express cross-suspension slices into pinned cache blocks without unsafe self-referential structs;
- Protocol encoders (`brew-tap`) and external batch streams must send `Chunk`s across bounded async channels.

Consequently, `brew-vector` enforces a unified **`'static + Send + Sync` handle contract**: `Buffer<T>`, `Vector`, `Chunk`, `Selection`, and `BufferPin` are all `Send + Sync + 'static`, eliminating lifetime contagion and self-referential `unsafe`.

### 2.2 Three-State Storage `Store<T>` and Ownership Transitions

`Buffer<T>` (where `T: Pod + Send + Sync + 'static`, ensuring fixed-width scalars and `StringView` can be safely reinterpreted when aligned) wraps a three-state `Store<T>` that transitions cleanly between mutable ownership, zero-copy shared windows, and pinned cache-block borrows:

```rust
use std::sync::Arc;
use brew_common::BrewError;
use crate::BufferPin; // `unsafe trait BufferPin` (StableDeref soundness) or ownership-erased pin

/// In-process columnar backing buffer; strictly Send + Sync + 'static with no lifetime contagion.
#[derive(Clone)]
pub struct Buffer<T: Pod> {
    store: Store<T>,
}

#[derive(Clone)]
enum Store<T: Pod> {
    /// 1. Mutable build state: exclusive Vec<T>, billed exactly to the owning operator's MemoryReservation.
    Owned(Vec<T>),
    /// 2. Immutable shared window: frozen once via zero-copy into_page(); slice() adjusts offsets + refcount.
    Shared {
        page: Arc<Vec<T>>,
        from: usize,
        len: usize,
    },
    /// 3. Zero-copy read-only borrow of a cache block: stability-, bounds-, and alignment-verified.
    Pinned {
        pin: Arc<dyn BufferPin>,
        byte_offset: usize,
        len: usize,
    },
}

impl<T: Pod> Buffer<T> {
    pub fn from_vec(vec: Vec<T>) -> Self;

    /// Constructs a zero-copy read-only buffer over a BufferPin;
    /// strictly validates byte_offset + len * size_of::<T>() bounds and align_of::<T>(), failing on mismatch.
    pub fn from_pin(
        pin: Arc<dyn BufferPin>,
        byte_offset: usize,
        len: usize,
    ) -> Result<Self, BrewError>;

    /// O(1) contiguous read-only slice access across all three states.
    #[inline]
    pub fn as_slice(&self) -> &[T];

    /// Freezes Owned into a Shared window once with zero copy; no-op copy for Shared/Pinned.
    pub fn into_page(self) -> Self;

    /// O(1) zero-copy sub-slice: freezes Owned if needed; Shared/Pinned adjust offset and len only.
    pub fn slice(&self, offset: usize, len: usize) -> Self;

    /// Copy-on-write mutable access:
    /// - Owned: returns &mut Vec<T> in place;
    /// - Shared: reclaims the Vec<T> in place with zero copy if Arc is unique; otherwise COW copies to Owned;
    /// - Pinned: must copy into a managed Owned buffer and release the BufferPin immediately.
    pub fn to_mut(&mut self) -> &mut Vec<T>;

    /// Returns true if holding a shared cache block pin; must detach before Hash Table / Sort / CTE / Spill.
    #[inline]
    pub fn is_pinned(&self) -> bool;

    /// Detaches from a Pinned cache block by copying into a managed Owned buffer and dropping BufferPin.
    pub fn detach_pin(&mut self);
}
```

Key behavioral and performance invariants across the three states:

| State | Backing Ownership | `slice()` Cost | `to_mut()` Behavior | Long-Lived Materialization / Reuse Rules |
| --- | --- | --- | --- | --- |
| `Owned(Vec<T>)` | Exclusive heap buffer owned by current operator | Zero-copy freeze to `Shared` via `into_page()`, then O(1) slice | Zero-copy in-place mutation | Supports atomic exclusive handoff via `MemoryReservation::transfer_to` |
| `Shared { page, from, len }` | Immutable shared `Arc<Vec<T>>` page | O(1) offset adjustment + single `Arc::clone` atomic increment | Zero-copy in-place reclaim when `Arc::strong_count == 1` covering the page; otherwise COW copy into new `Owned` | Readers/Scanners can reuse released large pages via `Arc::get_mut` to avoid repeated `mmap`/`munmap` and OS page-fault overhead |
| `Pinned { pin, byte_offset, len }` | Read-only borrow of a `BufferManager` cache block | O(1) `byte_offset` adjustment + single `Arc::clone` | **Mandatory copy into managed `Owned` buffer and immediate `pin` release** | **Must** invoke `detach_pin()` before entering Hash Table payloads, Sort/CTE buffers, or Spill blocks to avoid pinning cache blocks indefinitely or hitting per-query pin caps |

> Alignment safety invariant: before reinterpreting `&[u8]` as `&[T]`, `Buffer::from_pin` strictly verifies `(pin.as_bytes().as_ptr().add(byte_offset) as usize) % align_of::<T>() == 0` and `byte_offset.checked_add(len.checked_mul(size_of::<T>())?) <= pin.as_bytes().len()`. Vortex blocks and `BufferManager`'s 4 KiB aligned pool guarantee natural alignment; any unaligned external page must fall back to an aligned copy into `Owned`, never constructing an unaligned reference.

### 2.3 Exact Single-Charge Memory Accounting

Historical prototypes approximated shared-buffer memory via `capacity / strong_count`, which drifts under concurrent clones/drops, diverges from actual physical allocations, and breaks `MemoryManager`'s zero-delta `transfer_to` invariant. The rewrite replaces heuristic amortization with **exact single-charge accounting** aligned with [runtime.md](runtime.md) Section 4:

1. **`Owned` buffers:** Billed once in full to the owning operator's `MemoryReservation` (`QueryBudget` or `PoolBudget`); growth requires `try_grow`, shrinkage/drop returns bytes immediately, and exclusive handoff uses `transfer_to` with zero net delta on `EngineBudget.used`.
2. **`Shared` pages:** The underlying `Arc<Vec<T>>` page is billed **exactly once** upon creation or transfer; subsequent `slice()` or cross-task clones incur zero extra charges, and capacity returns only when the last `Arc` drops and frees (or recycles via `Arc::get_mut`) the page.
3. **`Pinned` cache blocks:** Physical block bytes remain billed once exclusively to `BufferManager`'s `PoolBudget::BufferManager`; per-query borrows count only toward the query's **per-`BlockId` deduplicated pin cap** (`max_query_pin_bytes`) in `BufferManager`, never double-charging `QueryBudget`.
4. **Layer isolation:** `brew-vector` remains strictly free of `brew-runtime` dependencies and exposes byte-inspection helpers (`owned_bytes()`, `shared_page_bytes()`, `pinned_bytes()`) so upper layers (`brew-exec`, `brew-vortex`, `brew-cellar`) drive exact `MemoryReservation` updates.

## 3. `Validity` (NULL Bitmap) and Lazy `Selection`

### 3.1 Three-State `Validity` and Automatic `normalize(len)` Collapsing

Per-column NULL metadata is represented by three-state `Validity`, freeing the overwhelming majority of all-valid and all-null batches from per-row bit testing:

```rust
/// Three-state column validity: 1 bit/row (LSB-first: bit=1 valid, bit=0 NULL).
#[derive(Clone)]
pub enum Validity {
    /// Zero-allocation sentinel: no NULLs present; 90%+ non-null batches run branchless SIMD fast paths.
    AllValid,
    /// Zero-allocation sentinel: all rows are NULL; Strict scalar/comparison/aggregate kernels short-circuit in O(1).
    AllInvalid,
    /// u64 word-aligned LSB-first bitmap backed by 3-state Buffer<u64> (supports zero-copy Pinned borrow).
    Mask(Bitmap),
}

#[derive(Clone)]
pub struct Bitmap {
    words: Buffer<u64>,
    bit_offset: usize, // Enables O(1) arbitrary-offset slicing
    len: usize,
}
```

Core engineering invariants:

- **LSB-first bit layout and canonical zeroed tail bits:** Row `i`'s validity bit resides at word `(bit_offset + i) / 64`, bit `(bit_offset + i) % 64` (`1` = Valid, `0` = NULL). For canonical owned bitmaps (`bit_offset == 0`), unused high bits beyond `len` in the final `u64` word are strictly zeroed so hardware `POPCNT`, bitwise `&`, and whole-word checks need no boundary masks.
- **Word-level `u64` construction and bitwise combination:** Combining validity across Strict binary/n-ary arguments executes word-by-word `dst[w] = lhs[w] & rhs[w]` (256/512 rows per SIMD instruction) without per-row branches.
- **Trailing `normalize(len)` collapsing:** Every bitmap construction, combination, or slice concludes with `validity.normalize(len)`, summing `count_ones()` across words: if `valid_count == len`, release the bitmap and collapse back to `Validity::AllValid`; if `valid_count == 0`, collapse to `Validity::AllInvalid`. Downstream operators immediately recover branchless SIMD fast paths once NULL rows are filtered out.

### 3.2 `Copy` View `Live<'l>` Eliminating Compiler Aliasing Reloads

In tight row loops holding `&Validity` while writing into an output buffer, LLVM often cannot prove that output writes do not alias `Validity`'s enum discriminant or inner buffer pointer—causing repeated discriminant reloads inside the inner loop and blocking auto-vectorization.

`Validity::live()` returns a small register-resident `Copy` view `Live<'l>`, hoisting the three-way dispatch completely outside the row loop:

```rust
#[derive(Clone, Copy)]
pub enum Live<'l> {
    AllValid,
    AllInvalid,
    /// Word slice and starting bit offset held purely in registers (24-byte Copy value).
    Mask { words: &'l [u64], bit_offset: usize },
}

impl Validity {
    #[inline]
    pub fn live(&self) -> Live<'_> {
        match self {
            Validity::AllValid => Live::AllValid,
            Validity::AllInvalid => Live::AllInvalid,
            Validity::Mask(bm) => Live::Mask {
                words: bm.words.as_slice(),
                bit_offset: bm.bit_offset,
            },
        }
    }
}
```

Every hot kernel follows the same pattern: **`match validity.live()` outside the row loop**, running pure-data SIMD on `AllValid`, O(1) exit on `AllInvalid`, and 64-row word-level processing on `Mask` (fast-pathing all-1 words, skipping all-0 words, bit-scanning mixed words).

### 3.3 Dual-Representation Lazy `Selection` and Per-Operator Compaction Policy

`Chunk` represents active row filtering via `selection: Option<Selection>`, **strictly distinguishing two states**:

- **`selection: None`:** Unfiltered—all `0..row_count` rows are active;
- **`selection: Some(sel)` with `sel.kept() == 0`:** Empty selection (0 surviving rows)—downstream operators short-circuit in O(1) without confusing "empty" with "unfiltered".

`Selection` pairs a **word-level filter mask** with **on-demand lazy index materialization**:

```rust
use std::sync::OnceLock;

pub struct Selection {
    /// Logical row count of the underlying Chunk (valid bit width of mask)
    source_rows: usize,
    /// Exact surviving row count (always available in O(1))
    kept: usize,
    /// 64-row word bitmap produced directly by predicate evaluation (LSB-first, 1=active, zero-padded tail)
    mask: Option<Box<[u64]>>,
    /// Lazily materialized compact surviving row indices (allocated only if an operator requests random indices)
    indices: OnceLock<Vec<u32>>,
}

impl Selection {
    pub fn from_mask(source_rows: usize, mask: Box<[u64]>, kept: usize) -> Self;
    pub fn from_indices(source_rows: usize, indices: Vec<u32>) -> Self;

    #[inline]
    pub fn kept(&self) -> usize { self.kept }

    #[inline]
    pub fn is_empty(&self) -> bool { self.kept == 0 }

    #[inline]
    pub fn mask_words(&self) -> Option<&[u64]> { self.mask.as_deref() }

    /// First call extracts compact u32 row indices from the 64-bit mask via tzcnt / blsr; subsequent calls are O(1).
    pub fn as_indices(&self) -> &[u32];
}
```

Key performance mechanisms:

1. **Zero-expansion fast path:** For `SELECT COUNT(*) FROM t WHERE ...`, `EXISTS`, or filter chains with no subsequent column reads, operators inspect only `sel.kept()` or combine `mask` words via `&=`—**`indices: OnceLock<Vec<u32>>` is never allocated or materialized**.
2. **Two-layer late materialization:**
   - **Scan-boundary late column fetch:** `PhysicalTableScan` and Vortex Reader evaluate predicate and Runtime Filter columns first to build `Selection`, then fetch projected columns lazily only for surviving row blocks/ranges;
   - **Operator-level lazy compaction:** `Filter` and `Projection` propagate `Selection` in place rather than eagerly compacting (chained filters combine directly via word-level `mask &= next_mask` and recompute `kept`).
3. **Per-operator compaction policy (no single global magic number):** Because compaction break-even depends strongly on schema width and operator access pattern (compacting a 30-column wide batch costs far more than a 2-column narrow batch, while random-probe Hash Joins benefit earlier than sequential scans), `chunk.compact()` is invoked only when the consuming operator explicitly benefits:
   - Surviving selectivity drops below that operator's measured compaction break-even threshold;
   - Rows are entering contiguous long-lived structures (Hash Table payload, Sort run, Materialized CTE, Spill block, or BrewTap wire frame);
   - A heavily filtered batch still holds `Buffer::Pinned` blocks that should be detached early to free `max_query_pin_bytes` headroom.

## 4. Unified 16B `StringView` and 11 Controlled `Form`s

### 4.1 Unified 16-Byte `StringView` (Eliminating Owned/Shared Dual Branches)

Splitting owned variable-length strings (offsets + bytes) from shared/sliced view strings duplicates every string kernel branch. `brew-vector` unifies all `VARCHAR` and `BLOB` representations into a single **16-byte `StringView`** backed by the exact same three-state `Buffer<u8>` arena from Section 2 (`Owned` while building, `Shared` when slicing/sharing, `Pinned` when borrowing Vortex/cache blocks directly):

```text
16-Byte StringView Memory Layout (#[repr(C, align(8))], 100% Safe Rust, Copy + Send + Sync + 'static)

Case A: Inline Short String (length <= 12)
+-------------------+---------------------------------------------------+
|   length: u32     |            inline payload: [u8; 12]               |
|    (4 bytes)      |  [0..length] = payload bytes, [length..12] = 0x00 |
+-------------------+---------------------------------------------------+
 0                 4                                                  16

Case B: Outlined Long String (length > 12)
+-------------------+-------------------+-------------------------------+
|   length: u32     |  prefix: [u8; 4]  |      arena_offset: u64        |
|    (4 bytes)      | (first 4 bytes)   |  (single-arena byte offset LE)|
+-------------------+-------------------+-------------------------------+
 0                 4                   8                              16
```

Design advantages and core acceleration primitives:

1. **Single-arena `u64` offset beats `buf_idx(4B) + offset(4B)`:**
   - 100% safe Rust with zero raw pointers in the 16-byte view (`Copy + Send + Sync + 'static`);
   - Eliminates one indirect table lookup (`arenas[buf_idx]`) on every long-string dereference compared to 4B `buf_idx` + 4B `offset` designs, and cleanly removes the 4 GiB single-buffer ceiling;
   - Both `views: Buffer<StringView>` and `arena: Buffer<u8>` reuse the three-state `Buffer<T>`, unifying zero-copy `Pinned` borrowing, `Shared` slicing, and `Owned` writing.
2. **Single-instruction short-string comparison/sort key `inline_key() -> Option<u128>`:**
   - For `length <= 12`, because trailing bytes `[length..12]` are strictly zero-padded, packing the 12 payload bytes big-endian into the upper 96 bits and `length: u32` into the lower 32 bits forms a single `u128`:
     - `key = (u128::from_be_bytes([0, 0, 0, 0, p0, p1, ..., p11]) << 32) | (length as u128)`;
   - **Exact correctness for embedded `\0` bytes and non-UTF-8 `BLOB`s:** If two strings first differ at index `k`, the big-endian upper 96 bits determine exact byte order; if the shorter string is a prefix of the longer string and the suffix contains any non-zero byte, the zero-padded `0 < b[m]` again orders `shorter < longer` in the upper 96 bits; if the extra suffix consists solely of embedded `\0` bytes (e.g., `"a"` vs. `"a\0"`), the upper 96 bits tie and the lower 32-bit length `1 < 2` breaks the tie accurately. Thus **one `u128` comparison instruction replaces `memcmp` with 100% equivalence** for both `VARCHAR` and arbitrary binary `BLOB`s.
3. **Zero-dereference long-string rejection via `prefix()` / `known_order()`:**
   - `prefix_be(&self) -> u32` reads `payload[0..4]` big-endian (preserving the same prefix ordering invariant even for `< 4B` zero-padded strings);
   - `known_order(&self, other: &Self) -> Option<Ordering>` compares the 4-byte `prefix_be`: whenever `prefix_a != prefix_b`, exact ordering (and inequality) is decided in O(1) without touching the arena—**rejecting 95%+ of non-matching long strings without dereferencing the arena** during equality filters, Hash Join key probes, and sorting. Only when prefixes match and length `> 12` does comparison read the remaining bytes at `arena_offset`.

```rust
use std::cmp::Ordering;

#[derive(Clone, Copy, Debug)]
#[repr(C, align(8))]
pub struct StringView {
    length: u32,
    payload: [u8; 12],
}

impl StringView {
    pub const MAX_INLINE_LEN: usize = 12;

    #[inline]
    pub fn len(&self) -> usize { self.length as usize }

    #[inline]
    pub fn is_inline(&self) -> bool { (self.length as usize) <= Self::MAX_INLINE_LEN }

    /// Returns a big-endian u128 key 100% equivalent to byte order when length <= 12 (incl. embedded '\0' and BLOBs).
    #[inline]
    pub fn inline_key(&self) -> Option<u128> {
        if !self.is_inline() {
            return None;
        }
        let mut be = [0u8; 16];
        be[4..16].copy_from_slice(&self.payload);
        Some((u128::from_be_bytes(be) << 32) | (self.length as u128))
    }

    #[inline]
    pub fn prefix_be(&self) -> u32 {
        u32::from_be_bytes([
            self.payload[0],
            self.payload[1],
            self.payload[2],
            self.payload[3],
        ])
    }

    #[inline]
    pub fn arena_offset(&self) -> u64 {
        debug_assert!(!self.is_inline());
        u64::from_le_bytes(self.payload[4..12].try_into().unwrap())
    }

    /// Attempts exact byte-order comparison without dereferencing the arena; returns None only when arena access is needed.
    #[inline]
    pub fn known_order(&self, other: &Self) -> Option<Ordering> {
        if let (Some(a), Some(b)) = (self.inline_key(), other.inline_key()) {
            return Some(a.cmp(&b));
        }
        match self.prefix_be().cmp(&other.prefix_be()) {
            Ordering::Equal => None,
            ord => Some(ord),
        }
    }
}
```

### 4.2 Complete Inventory of `#[non_exhaustive] pub enum Form` (11 Forms)

To uphold the L1 guardrail that `brew-vector` owns memory encodings and every consumer maintains a `Flat` fallback, `Form` is marked **`#[non_exhaustive]`** and strictly bounded to the following **11 controlled physical forms** (never exposing arbitrary deeply nested file encoding trees across operators):

| # | `Form` Variant | Physical Layout | Typical Use Cases | Supported Hot Operations | Canonicalization Fallback Rule |
| --- | --- | --- | --- | --- | --- |
| 1 | `Flat(Data)` | Contiguous fixed-width `Buffer<T>` or physical `Data` array | Universal baseline form, operator materialized outputs, high-entropy numeric columns | All SIMD arithmetic, comparisons, hashing, aggregation, sorting, and writes | Already canonical; compacts into dense `Flat` when `Selection` requires |
| 2 | `Constant(ScalarValue)` | Single scalar value (zero `N`-row array allocation) | Literals, constant-folding outputs, constant partition columns, default-filled columns | O(1) constant folding, scalar-vector broadcast comparisons/math/aggregates, `Fused` constant operands | Materializes `len` copies to `Flat` only when a downstream kernel requires a dense array |
| 3 | `Sequence { base, step }` | Starting `base` and arithmetic stride `step` (`i64`/`u64`/`i128`) | Monotonic surrogate keys, row numbers, `generate_series`, evenly spaced timestamps | O(1) range-predicate interval solving, `MIN`/`MAX`/arithmetic-series `SUM`, O(1) `Fused` interval bounds | Expands `base + i * step` to `Flat` for non-linear scalar functions or mixed ops |
| 4 | `Dictionary { codes, values, is_stable }` | Compact integer `codes: Buffer<u16/u32>` + local/stable shared `values: Arc<Vector>` | Low/medium-cardinality strings, enums, status codes, observability labels (ClickBench & telemetry) | **Evaluate once over `values`** (filters, regex, `LIKE`, scalar transforms) then map via `codes`; group and hash directly on codes only with compatible mappings | Gathers by `codes` to `Flat` / `StringView` when dictionary cardinality is too high or combining incompatible dictionaries |
| 5 | `Gathered { indices, source, fold_over_source }` | Row-index array `indices: Buffer<u32>` + large source column `source: Arc<Vector>` (`fold_over_source = false` by default) | Late-materialized `take`, Join probe outputs, sparse projections over large base tables | Lazy slicing, point lookup, and secondary filtering; **deliberately separated from `Dictionary` with `fold_over_source = false` to prevent kernels from eagerly evaluating the entire large source table** | Gathers only active `indices` into dense `Flat` before dense-scan kernels or long-lived materialization |
| 6 | `BitPacked { base, bit_width, packed }` | Frame-of-Reference `base` + FastLanes 1024-row SIMD-lane-aligned bit-packed `Buffer<u64>` | Narrow-range integers, `DATE`, `DECIMAL` deltas, direct Vortex scan pass-through | Packed comparisons/`BETWEEN`/`IN` (shifting thresholds by `base` in narrow bit width), packed `SUM`/`MIN`/`MAX`, Tier-1 `Fused` inputs | Unpacks via SIMD lane unpack into `Flat` for unsupported widths or complex scalar functions |
| 7 | `Rle { values, run_ends, runs_laid_out }` | Run `values: Box<Vector>` + cumulative `run_ends: Buffer<u32>` + optional lazy `runs_laid_out` random-access view | Sort-key clustered partition columns, repetitive service/tenant/date columns | Run-weighted aggregates (`SUM` × run length, `COUNT`/`MIN`/`MAX`), run-level comparisons and boolean ops, O(log R) or laid-out random access | Expands to `Flat` when `Selection` is highly sparse or combined row-wise with misaligned columns |
| 8 | `StringView { views, arena }` | 16B `Buffer<StringView>` + unified three-state `Buffer<u8>` single arena | All general variable-length `VARCHAR` and `BLOB` columns (eliminating owned/shared dual types) | Single-instruction `inline_key()` sort/compare, zero-dereference `prefix()` rejection, `LIKE`/prefix/equality, zero-copy slice & `Pinned` borrow | Already canonical for varlen columns; compacts into fresh `Owned` arena only to detach `Pinned` or reclaim excessive dead arena bytes |
| 9 | `Fsst { symbols, codes, offsets }` | Single `Arc<FsstSymbolTable>` + row-level random-access compressed `codes: Buffer<u8>` + `offsets: Buffer<u32>` | Long URLs, trace payloads, JSON logs, and highly compressible text columns | **Compressed-code-space equality filtering** (pre-compress constant with same symbol table and match compressed bytes directly without decompression), per-row selective decompression | Decompresses surviving rows only to `StringView` for cross-column concat, substring/regex, or unrepresentable constants |
| 10 | `List { offsets, child, fixed_size }` | Row `offsets: Buffer<u32/u64>` (omitted for fixed-size `ARRAY`) + independently compressed `child: Box<Vector>` | SQL `LIST`, `MAP` (physically `List<Struct<K, V>>`), fixed-size `ARRAY` | Offset-based slicing, `cardinality`/element indexing, independent child compression (e.g., `List<Dictionary>`, `List<BitPacked>`) | Normalizes offsets and compacts surviving child slices when flattening or serializing |
| 11 | `Struct { fields }` | Ordered child `fields: Vec<Vector>` (each child independently chooses its optimal `Form`) | SQL `STRUCT`, composite tuples, `UNION` (via compact `tag` child column + member child columns) | O(1) zero-copy field extraction (`s.field` clones child handle directly), field pruning, independent per-field compressed execution | Canonicalizes only accessed fields on demand, never touching unreferenced fields |

**Dictionary code comparisons.** `is_stable` guarantees code meanings within one dictionary. Grouping, hashing and equality joins across batches may use raw codes only if inputs share an immutable values vector or the scan proves they use [one generation of the same table-column global dictionary](cellar.md) with append-only versions. In both cases code equality must agree with SQL equality. Handle NULL according to operator semantics. Otherwise choose a common mapping or value-based evaluation before building the hash table and apply the same rule on probe. Code assignment order does not imply sort order.

### 4.3 Decoupling Physical `Data` from `LogicalType` and the `for_each_layout!` Macro

`Vector` separates **physical storage layout** from **logical SQL semantics**:

```rust
pub struct Vector {
    logical_type: LogicalType,
    len: usize,
    validity: Validity,
    form: Form,
}

/// Physical storage enum shared by Flat and compressed payloads (organized by width/layout, not per SQL type).
#[derive(Clone)]
pub enum Data {
    Bool(Bitmap),
    Int8(Buffer<i8>),
    Int16(Buffer<i16>),
    Int32(Buffer<i32>),     // Shared by INT32, DATE, etc.
    Int64(Buffer<i64>),     // Shared by INT64, TIMESTAMP*, TIME, DECIMAL64, etc.
    Int128(Buffer<i128>),   // Shared by INT128, DECIMAL128, UUID, etc.
    UInt8(Buffer<u8>),
    UInt16(Buffer<u16>),
    UInt32(Buffer<u32>),
    UInt64(Buffer<u64>),
    Float32(Buffer<f32>),
    Float64(Buffer<f64>),
    StringView { views: Buffer<StringView>, arena: Buffer<u8> }, // Shared by VARCHAR and BLOB
    List { offsets: Buffer<u64>, child: Box<Vector>, fixed_size: Option<u32> },
    Struct(Vec<Vector>),
}
```

- **Physical kernel reuse with semantic isolation:** `DATE` and `INT32` share all `Data::Int32(Buffer<i32>)` SIMD comparison, sort, and hash kernels; `DECIMAL64` and `INT64` share `Data::Int64`, with `LogicalType` governing scale adjustment, overflow bounds, formatting, and casts; `VARCHAR` and `BLOB` share `StringView` storage while `LogicalType` governs UTF-8 validation and string semantics.
- **Exhaustive compile-time coverage via `for_each_layout!`:** `brew-vector` provides `for_each_layout!` (for all fixed-width physical types) and `for_each_data!` macros to generate `slice`, `take`, `compact`, `copy_rows`, `hash_batch`, and `eq_batch`, guaranteeing at compile time that adding any new physical layout covers every core primitive.

## 5. `brew-expr`: Shared Expression IR, Flattened Evaluation, and Fused Kernels

### 5.1 Shared Logical/Physical Expression IR and Staged Validation

Implementing [architecture.md](../arch/architecture.md) Section 2, logical optimization and physical execution **share one expression node definition stored in a flat contiguous `ExprArena`** (`Vec<ExprNode>` indexed by `ExprId(u32)`—zero pointer-chasing heap trees and natural DAG subexpression sharing):

```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ExprId(pub u32);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ColumnRef {
    /// Logical stage: binds to a specific relation instance and stable ColumnId, eliminating self-join ambiguity.
    Bound { relation: RelationId, column: ColumnId },
    /// Physical stage: resolved to the exact column slot in the current operator's input Chunk.
    Input(usize),
}

pub enum ExprNode {
    Column { col: ColumnRef, ty: LogicalType },
    Literal(ScalarValue),
    BinaryOp { op: BinaryOp, lhs: ExprId, rhs: ExprId, ty: LogicalType },
    UnaryOp { op: UnaryOp, arg: ExprId, ty: LogicalType },
    Cast { arg: ExprId, target_ty: LogicalType, try_cast: bool },
    Case { branches: Vec<(ExprId, ExprId)>, else_expr: Option<ExprId>, ty: LogicalType },
    InList { expr: ExprId, list: Vec<ExprId>, negated: bool },
    IsNull { arg: ExprId, negated: bool },
    ScalarCall { func: BoundScalarId, args: Vec<ExprId>, ty: LogicalType },
}
```

- **Strict per-stage validation:**
  - Logical planning enforces `validate_logical()`: every `ColumnRef` must be `Bound`, forbidding premature `Input` references;
  - Physical planning enforces `validate_physical(input_schema)` after layout remapping: every `ColumnRef` must be `Input(idx)` with `idx < input_schema.len()` and `ty == input_schema.field(idx).logical_type()`, permanently preventing self-join projection column-swap bugs.

### 5.2 Separating `ExpressionExecutor` (`Send + Sync`) from `ExpressionState` (Per-Thread `LocalState`)

Expression evaluation strictly separates **once-per-plan immutable compilation** from **per-thread lock-free batch execution**:

```rust
/// Immutable compiled evaluation plan; Send + Sync, shared across all concurrent PipelineTasks.
pub struct ExpressionExecutor {
    steps: Vec<EvalStep>,          // Post-order flattened steps (including fused + fallback steps)
    root_slots: Vec<SlotId>,       // Output slot per root expression
    slot_count: usize,
    slot_last_use: Vec<u32>,       // Final step index reading each slot (drives immediate release)
    held_constants: Vec<HeldConst>,// Pre-built constants (4B prefix, inline_key, IN hash set, FSST codes)
    prepared_funcs: Vec<Option<Arc<dyn PreparedState>>>,
}

/// Per-thread mutable evaluation state housed in PipelineTask::LocalState; completely lock-free.
pub struct ExpressionState {
    slots: Vec<Option<Vector>>,    // Reused slot table; entries dropped immediately at slot_last_use
    scratch_i64: Box<[i64; 256]>,  // L1-blocked scratch buffers for Tier-1 Fused arithmetic
    scratch_i128: Box<[i128; 256]>,
    local_fallbacks: FallbackDelta,// Thread-local slow-path counters flushed into query Profile
}
```

Six compile-time passes performed once when building `ExpressionExecutor`:

1. **Post-order flattening into `steps`:** Linearizes the expression DAG so execution loops flatly with zero recursion overhead;
2. **Column slot resolution & CSE sharing:** Identical subexpressions across a Projection or Filter list share one `SlotId` and evaluate once;
3. **Pre-bound types, function handles, and error templates:** Zero Catalog lookups or dynamic type dispatch during batch evaluation;
4. **Constant-side `Held` pre-construction:** Pre-builds constant scalars, 4-byte `StringView` prefixes and `inline_key()`s, flat/hash lookup tables for `IN` lists, and compiled regex/`LIKE` automatons;
5. **Fusion detection with dual-track fallback:** Identifies multi-predicate mask chains and Tier-1 arithmetic fusion subgraphs while keeping equivalent non-fused `EvalStep` sequences ready for seamless fallback;
6. **`last_use` / `last_root` slot liveness analysis:** Computes the exact final consuming step `last_use[slot]` (and `last_root` for outputs). Immediately after step `s` completes, all temporary slots with `last_use[slot] == s` drop their `Vector`s immediately (releasing/unpinning buffers early), keeping working sets tight inside L1/L2 cache.

### 5.3 Three Core Execution Optimizations (No JIT in Phase 1 to Protect Short-Query P99)

BrewDB Phase 1 **deliberately omits LLVM / Cranelift JIT compilation** so sub-millisecond interactive queries and point lookups never pay multi-millisecond codegen latency that hurts P99, instead delivering near-native analytical throughput via three deterministic vectorized optimizations:

#### 1. Multi-Predicate Mask Fusion (`MASK_FLOOR = 64`)

For conjunction chains `WHERE p1 AND p2 AND ... AND pk`:

- **Branchless 64-row word mask first:** Starts from an all-1 `u64` bitmap (64 rows per word), evaluates predicates directly on compressed/packed columns, and combines via `mask[w] &= pred_word`;
- **Whole-word short-circuiting:** Whenever `mask[w] == 0` after earlier predicates, all subsequent predicates skip that 64-row word completely without reading or decompressing those rows;
- **Sparse index threshold (`MASK_FLOOR = 64`):** After each cheap predicate, check selectivity: once `kept * mask_selectivity_floor < row_count` (selectivity `< 1 / 64`, fewer than 1 surviving row per 64-row word) and expensive predicates remain (`LIKE`, regex, long-string decompression, heavy math), lazily materialize `Selection::as_indices()` and switch to sparse row-index evaluation so 98%+ eliminated rows never execute heavy kernels.

#### 2. Tier-1 Arithmetic Fusion (`Fused`)

Targets multi-step fixed-point and integer arithmetic chains characteristic of OLAP / TPC-H (e.g., `l_extendedprice * (1 - l_discount) * (1 + l_tax)`):

- **Step 1: Chunk-level Interval Arithmetic overflow proof**
  - Before running the fused loop on a Chunk, obtain `[min, max]` bounds for every input column (`[c, c]` for `Constant`, `[base, base + (1 << bit_width) - 1]` in O(1) for `BitPacked`, endpoints in O(1) for `Sequence`, or a cheap SIMD min/max scan for `Flat` when bounds are absent);
  - Propagate exact intervals in widened `i128` arithmetic through every node (`+`, `-`, `*`: `[a, b] * [c, d] -> [min(ac,ad,bc,bd), max(ac,ad,bc,bd)]`);
  - If every intermediate and output interval falls strictly inside its target integer/decimal `[TYPE_MIN, TYPE_MAX]`, **zero overflow is mathematically proven for the entire Chunk**.
- **Step 2: L1-blocked pure-register loop (`BLOCK = 256` rows)**
  - When the overflow proof succeeds, all inputs are `AllValid`, and all input forms are supported (`Flat` / `Constant` / `BitPacked`), execute the entire expression chain in `fused_block_rows = 256`-row slices (`256 × 8B = 2 KiB` per intermediate in stack/L1 scratch arrays and SIMD registers), **completely eliminating intermediate `Vector` allocations and main-memory writebacks**.
- **Step 3: Seamless semantic-preserving fallback**
  - If interval arithmetic cannot rule out overflow, any input contains NULLs (`Mask`/`AllInvalid`), or an unsupported `Form` appears, execute the pre-compiled non-fused `EvalStep` sequence (with per-row checked overflow and standard SQL NULL propagation), guaranteeing **100% identical error and NULL semantics**.

#### 3. Compressed-Domain Direct Execution

| Target `Form` | Direct Execution Strategy | Primary Benefit |
| --- | --- | --- |
| `BitPacked` | Subtract `base` from right-hand constant thresholds and execute SIMD comparisons, `BETWEEN`, `IN`, and blocked aggregates directly in packed bit width | Zero unpack allocations; 2–8× memory bandwidth reduction |
| `Dictionary` | Evaluate predicates/scalars **once over deduplicated `values`** (`D << N`) and map via `codes`; explicitly block full-source folding on `Gathered` via `fold_over_source == false` | 10–100× speedup on string filters, regex, and `LIKE`, without regressing on large `Gathered` sources |
| `Rle` | Evaluate comparisons and boolean ops per run producing compressed `Rle` or 64-bit masks; weight `SUM`/`COUNT`/`MIN`/`MAX` by run length | Reduces compute from row count `N` to run count `R` |
| `Fsst` | Pre-compress constant literals using the batch's FSST symbol table and execute equality (`=`/`!=`/`IN`) directly on compressed byte codes | Zero decompression and zero arena allocations on long-text equality filters |
| `Constant` | Fold constant-only subtrees at compile time; run scalar-vector broadcast kernels without materializing `VECTOR_SIZE` copies | Eliminates redundant broadcast allocations |

### 5.4 Two-Layer `Fallback` Slow-Path Telemetry

To avoid combinatorial code bloat from hand-writing all `11 × 11` form pairs while driving specialization strictly from real workload evidence, `brew-expr` implements two-layer slow-path telemetry:

```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum KernelKind {
    Compare = 0,
    Scalar = 1,
    Logic = 2,
    Cast = 3,
    Aggregate = 4,
    Select = 5,
    Membership = 6,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum FormTag {
    None = 0, // Placeholder for right operand in unary kernels
    Flat = 1, Constant = 2, Sequence = 3, Dictionary = 4, Gathered = 5,
    BitPacked = 6, Rle = 7, StringView = 8, Fsst = 9, List = 10, Struct = 11,
}

/// Invoked solely on canonicalization slow paths; never touched on fast paths (zero fast-path overhead).
#[cold]
#[inline(never)]
pub fn record(kernel: KernelKind, left: FormTag, right: FormTag) {
    if FALLBACK_TELEMETRY_ENABLED.load(Ordering::Relaxed) {
        let idx = (kernel as usize) * 144 + (left as usize) * 12 + (right as usize);
        GLOBAL_FALLBACK_MATRIX[idx].fetch_add(1, Ordering::Relaxed);
    }
}
```

1. **Layer 1 — Process-wide static atomic matrix:** Fixed `[AtomicU64; 1008]` array (`7 KernelKinds × 12 × 12`, ~8 KiB), annotated `#[cold] #[inline(never)]`, incremented with `Relaxed` ordering only when falling back through `canonicalize_to_flat`. **Strictly zero overhead on fast paths.** ClickBench/TPC-H runs and `system` views rank top fallback cells to prioritize future kernel specialization by real impact.
2. **Layer 2 — Thread-local per-query delta counters:** Each `ExpressionState` and operator `LocalState` maintains plain `u64` `FallbackDelta` counters (slow-path triggers and canonicalized row counts), flushed at Morsel boundaries through `brew-common` metrics hooks into per-`QueryId` operator Profiles so `EXPLAIN ANALYZE` attributes canonicalization overhead to exact operators and expressions.

## 6. `brew-functions`: Built-in Function Registration, Overloading, and Vectorized Contracts

### 6.1 Uniform Registration into `system` Catalog (No Separate `FunctionRegistry`)

Strictly following [architecture.md](../arch/architecture.md) Section 2 and [workspace.md](workspace.md):

- **Single authoritative index:** At Engine startup, `brew_functions::register_builtins(system_catalog)` registers all built-in scalar, aggregate, dedicated window, and table functions once into the reserved `system` database's Catalog (scalar, aggregate, and dedicated window functions share one `CatalogSet` namespace; table functions occupy their own `CatalogSet` namespace). **No separate `FunctionRegistry` exists.**
- **Runtime immutability and zero-copy sharing:** Built-in entries remain immutable for the lifetime of the Engine with no MetaStore persistence required; all sessions and attached databases share them via the `system` Catalog without copying on `ATTACH`.
- **Prepared-statement optimization:** Because built-in definitions never mutate at runtime, prepared statements skip definition-version checks for built-ins (while still verifying search-path and shadowing dependencies).

### 6.2 Semantic Descriptor `FunctionDescriptor` and Deterministic Overload Resolution

Every built-in function declares an explicit `FunctionDescriptor`; **whenever a safety property or capability is omitted, the optimizer must treat it conservatively and must never assume the corresponding optimization is safe**:

```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Volatility {
    /// Pure function: identical inputs always yield identical outputs (foldable, CSE-safe, pushdown-safe)
    Immutable,
    /// Stable within a single statement/snapshot (e.g., current_timestamp; intra-statement CSE only)
    Stable,
    /// Output may vary per call (e.g., random(); never constant-folded or merged by CSE)
    Volatile,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NullBehavior {
    /// Any NULL input yields NULL (short-circuited by brew-expr by default)
    Strict,
    /// Explicitly handles NULL inputs (e.g., COALESCE, IS DISTINCT FROM, COUNT(*))
    CalledOnNull,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ErrorBehavior {
    /// Cannot raise runtime errors on valid constant inputs; safe for compile-time folding
    Foldable,
    /// May throw at runtime (e.g., division by zero, out-of-range cast); must not fold speculatively across branches
    ExecutionOnly,
}

pub struct FunctionDescriptor {
    pub name: &'static str,
    pub category: FunctionCategory, // Scalar | Aggregate | DedicatedWindow | Table
    pub volatility: Volatility,
    pub null_behavior: NullBehavior,
    pub error_behavior: ErrorBehavior,
    pub side_effects: bool,
    pub parallel_safe: bool,
    pub retry_safe: bool,
    pub supports_partial_aggregate: bool,
    pub supports_predicate_pushdown: bool,
    pub stats_propagator: Option<StatsPropagatorFn>,
}
```

Deterministic overload resolution rules:

1. **Candidate lookup by name and call context:** Binder retrieves matching candidates from the `system` Catalog and applies any function-specific parameter constraints.
2. **Unified type-promotion cost scoring (completely independent of registration order):** Candidates are ranked using `brew-common`'s unified type-promotion cost rules (exact match < lossless widening < controlled implicit cast); the unique minimum-cost candidate wins and explicit `Cast` nodes are inserted.
3. **Explicit bind-time failure on miss or tie:** Zero valid candidates or multiple tied minimum-cost candidates deterministically fail at bind time with `ErrorKind::Binding` / `ErrorKind::Type`; registration order never breaks ties.
4. **Bind-time return type derivation:** Parameterized return types (`DECIMAL(p, s)` precision/scale, `LIST<T>`, `TableFunction` output `Schema`) are resolved once during binding and frozen in IR nodes with zero per-batch name lookups.

### 6.3 Vectorized Execution Contracts for Four Function Categories

#### 1. Scalar Functions (`ScalarFunction`)

```rust
pub struct ScalarArgs<'a> {
    pub inputs: &'a [&'a Vector],
    pub selection: Option<&'a Selection>,
    pub row_count: usize,
    pub output_type: &'a LogicalType,
}

pub trait ScalarFunction: Send + Sync {
    fn descriptor(&self) -> &FunctionDescriptor;

    /// Optional: pre-compiles immutable state from literal arguments at ExpressionExecutor build time (regex/LIKE).
    fn prepare(&self, _literal_args: &[Option<ScalarValue>]) -> Result<Option<Arc<dyn PreparedState>>, BrewError> {
        Ok(None)
    }

    /// Defaults to false: for Strict functions, brew-expr automatically short-circuits AllInvalid and
    /// merges output Validity masks; override to true only for custom compressed/mask handling.
    fn handles_strict_nulls(&self) -> bool { false }

    /// Batch vectorized evaluation entry point.
    fn evaluate(
        &self,
        args: &ScalarArgs<'_>,
        prepared: Option<&dyn PreparedState>,
    ) -> Result<Vector, BrewError>;
}
```

#### 2. Aggregate Functions (`AggregateFunction`) — In-Place Compact Byte-State Layout Contract

To eliminate millions of per-group `Box<dyn Accumulator>` heap allocations, pointer chases, and per-row virtual calls in high-cardinality Hash Aggregation, `AggregateFunction` adopts an **In-Place compact byte-state layout contract** (aligned with DuckDB and Velox):

```rust
/// Aggregates never box per-group heap objects; instead they declare a compact byte layout so Hash Aggregation
/// lays multiple aggregate states contiguously inside managed rows and dispatches batch updates over state ptrs.
pub trait AggregateFunction: Send + Sync {
    fn descriptor(&self) -> &FunctionDescriptor;

    /// Byte size and alignment of a single group's aggregate state for contiguous Hash Table row layout.
    fn state_size(&self) -> usize;
    fn state_align(&self) -> usize;

    /// True only if the state owns external managed allocations needing explicit cleanup (false for POD states).
    fn needs_destroy(&self) -> bool { false }

    /// Initializes a batch of newly allocated group state slots.
    /// # Safety: each ptr must point to writable memory aligned to state_align of size >= state_size.
    unsafe fn initialize_batch(&self, state_ptrs: &[*mut u8]);

    /// Vectorized batch update: group_ptrs[i] points to the aggregate state slot for active row i.
    unsafe fn update_batch(
        &self,
        group_ptrs: &[*mut u8],
        args: &[&Vector],
        sel: Option<&Selection>,
        row_count: usize,
    ) -> Result<(), BrewError>;

    /// Vectorized batch merge (parallel thread-local Combine, partitioned merge, and Spill merge).
    unsafe fn combine_batch(&self, src_ptrs: &[*mut u8], dst_ptrs: &[*mut u8]) -> Result<(), BrewError>;

    /// Vectorized batch finalization producing the output Vector.
    unsafe fn finalize_batch(
        &self,
        state_ptrs: &[*const u8],
        output_type: &LogicalType,
    ) -> Result<Vector, BrewError>;

    /// Invoked by operators on table drop/cancellation only when needs_destroy() == true.
    unsafe fn destroy_batch(&self, _state_ptrs: &[*mut u8]) {}

    /// Optional: O(1) sliding-window frame retraction (for invertible aggregates like SUM/COUNT).
    fn supports_retract(&self) -> bool { false }
    unsafe fn retract_batch(
        &self,
        _group_ptrs: &[*mut u8],
        _args: &[&Vector],
        _sel: Option<&Selection>,
        _row_count: usize,
    ) -> Result<(), BrewError> {
        Err(BrewError::unsupported("aggregate does not support retract"))
    }
}
```

Key engineering benefits:

- **Zero per-group heap boxing & zero per-row virtual dispatch:** A query such as `SELECT k, SUM(a), COUNT(b), AVG(c) FROM t GROUP BY k` lays out `[Key | SumState(16B) | CountState(8B) | AvgState(24B)]` contiguously inside each Hash Table row—executing a single `update_batch` virtual call per 8192-row batch with tight SIMD/scalar loops inside.
- **Native alignment with partitioned Spill:** POD aggregate rows (`needs_destroy() == false`) spill sequentially as contiguous memory blocks and merge directly via `combine_batch` on reload with zero per-group serialization overhead; variable-length states (e.g., string `MIN`/`MAX`, `APPROX_COUNT_DISTINCT`) use companion compact state serialization hooks to flush per partition and immediately release heap buffers.
- **Shared definition across grouped and window aggregation:** `SUM(x)` and `SUM(x) OVER (PARTITION BY k ORDER BY t ...)` reuse the **exact same `AggregateFunction` definition**, overload resolution, type inference, and NULL semantics without registering a second function in the Catalog.

#### 3. Dedicated Window Functions (`WindowFunction`)

Non-aggregate window functions (`row_number`, `rank`, `dense_rank`, `ntile`, `lag`, `lead`, `first_value`, `last_value`, `nth_value`) implement the dedicated `WindowFunction` contract:

- Share the same `system` Catalog function namespace as scalar and aggregate functions under `FunctionCategory::DedicatedWindow` (rejected outside `OVER (...)` contexts);
- Accept partitioned, ordered read-only `WindowPartitionView` slices and batch frame bounds `frame_bounds: &[(u32, u32)]` to compute output `Vector`s in batches, leaving sorting, partitioning, and memory budgeting to `brew-exec`'s Window operator.

#### 4. Table Functions (`TableFunction`)

To preserve [workspace.md](workspace.md)'s rule that `brew-functions` **does not depend on `brew-pipeline`**, `TableFunction` uses a bind-plus-producer contract:

```rust
pub enum TableBatchResult {
    HaveMore(Chunk),
    Finished,
}

pub trait TableFunction: Send + Sync {
    fn descriptor(&self) -> &FunctionDescriptor;

    /// Validates arguments and derives the exact output Schema during binding, returning immutable bind data.
    fn bind(&self, args: &TableBindArgs) -> Result<BoundTableFunction, BrewError>;

    /// Constructs a brew-pipeline-agnostic batch producer for in-memory/generator functions (e.g., range,
    /// generate_series); wrapped by brew-exec's PhysicalTableScan into a brew-pipeline::Source for Morsel scheduling.
    fn create_producer(
        &self,
        bind_data: &dyn Any,
        projection: &[usize],
    ) -> Result<Box<dyn TableBatchProducer>, BrewError>;
}
```

Note: In-memory generator table functions (`range`, `generate_series`) supply `TableBatchProducer` directly from `brew-functions`, which `brew-exec`'s `PhysicalTableScan` wraps as a `brew-pipeline::Source`. External file table functions (`read_parquet`, `read_csv`, `read_json`, `read_ndjson`, `read_arrow`, `read_vortex`) are registered by `brew-formats` (which depends on both `brew-pipeline` and `brew-functions`) and directly construct `brew-pipeline::Source` instances supporting async I/O suspension and Morsel splitting.

## 7. Core Configurable Parameters and Default Thresholds

The table below summarizes the 7 core configurable parameters and default thresholds across `brew-vector`, `brew-expr`, and `brew-functions` (`vector_chunk_size` shares a single configuration source with [runtime.md](runtime.md)):

| # | Parameter Name | Default Value | Scope | Purpose and Tuning Bounds |
| --- | --- | --- | --- | --- |
| 1 | `vector_chunk_size` | `8192` rows | Startup-frozen | Global default execution batch size (aligned with `brew-vector::VECTOR_SIZE = 8192`; must be a multiple of FastLanes `1024`, valid range `1024..=65536`); amortizes batch dispatch while keeping `StringView` and multi-column working sets inside L2 cache |
| 2 | `fused_arithmetic_enabled` | `true` | Runtime-tunable | Enables `brew-expr` Tier-1 fixed-point/integer arithmetic fusion; disabling forces non-fused `EvalStep` execution for differential verification and profiling |
| 3 | `fused_block_rows` | `256` rows | Startup-frozen | L1-resident block row count for Tier-1 `Fused` arithmetic loops (`256 × 8B = 2 KiB` per intermediate column); too small hurts loop unrolling, too large evicts L1 Data Cache |
| 4 | `mask_selectivity_floor` | `64` | Runtime-tunable | Denominator threshold (`MASK_FLOOR = 64`) for multi-predicate mask fusion: switches expensive subsequent predicates from 64-row word masks to sparse row indices once selectivity drops below `1 / mask_selectivity_floor` |
| 5 | `fallback_telemetry_enabled` | `true` | Runtime-tunable | Enables process-wide atomic matrix and thread-local slow-path `Fallback` telemetry; fast paths always incur zero overhead, recommended on in production to surface hot canonicalization regressions |
| 6 | `dictionary_eval_max_ratio` | `0.50` (50%) | Runtime-tunable | Maximum dictionary-cardinality-to-batch-rows ratio for dictionary-value folding (skipped if dictionary exceeds batch rows); above this threshold, evaluates active rows directly to avoid wasted work on unreferenced entries |
| 7 | `string_view_compact_dead_ratio` | `0.50` (50%) | Runtime-tunable | Dead-byte ratio threshold triggering `StringView` arena compaction before long-lived materialization; prevents heavily filtered slices from retaining oversized shared arenas |

## 8. Module-Level Acceptance and Equivalence Test Checklist

The 7 executable unit, differential equivalence, and microbenchmark acceptance tests below live directly in the test suites of `brew-vector`, `brew-expr`, and `brew-functions` (runnable with zero storage-engine or networking dependencies):

| # | Acceptance Item | Test Setup & Verification Method | Pass Criteria |
| --- | --- | --- | --- |
| 1 | **Full 11-`Form` × `Selection` × `Validity` matrix differential equivalence against forced `Flat`** | Generate random and edge-case batches covering all 11 `Form`s (`Flat`/`Constant`/`Sequence`/`Dictionary`/`Gathered`/`BitPacked`/`Rle`/`StringView`/`Fsst`/`List`/`Struct`) × 4 `Selection` states (`None`, full, sparse `< 1/64`, empty `kept = 0`) × 3 `Validity` states (`AllValid`, `AllInvalid`, `Mask` with boundary bit positions `0/63/64/len-1`); compare outputs of comparison, arithmetic, logic, string, aggregate, and slice kernels row-by-row against a forced `canonicalize_to_flat()` reference path | Output values, NULL positions, row counts, and error `ErrorKind`s match the forced-`Flat` reference path **100% row-for-row** across every cell; additionally verify `Gathered` (`fold_over_source = false`) evaluates only referenced rows on large sources without folding the entire source table |
| 2 | **`Buffer::Pinned` zero-copy borrow, `to_mut()` detachment, and single-charge accounting** | Construct `Buffer::Pinned` and `StringView` over a mock `BufferPin` tracking atomic `pin_count` with controlled offsets/alignments; test unaligned offset rejection, repeated zero-copy `slice()` without inflating charges, `to_mut()` and `detach_pin()` copying into `Owned` and releasing `pin_count`; also verify `Owned::into_page()` zero-copy freeze to `Shared` and unique-`Arc` in-place reclaim in `to_mut()` | Unaligned `from_pin` deterministically returns an error with zero UB; `to_mut()`/`detach_pin()` immediately drops original `BufferPin` count to zero; multi-reference `Shared` pages bill exactly once and return to zero drift on release |
| 3 | **Lazy `Selection` zero-allocation expansion & `Validity` collapsing** | Run multi-predicate `WHERE p1 AND p2` chains over `VECTOR_SIZE = 8192`-row Chunks feeding `COUNT(*)` and column-less aggregates, inspecting `Selection.indices: OnceLock<Vec<u32>>`; run `Validity::normalize(len)` on all-1 and all-0 bitmaps; compare empty selection (`kept = 0`) against `None` | `COUNT(*)` and mask-only pipelines strictly satisfy **`indices.get().is_none()` (zero index-vector allocation)**; `normalize(len)` deterministically collapses to `AllValid`/`AllInvalid`; zero confusion between `None` and empty `Selection`, and `Live<'l>` matches across all three states |
| 4 | **`StringView` `inline_key` / `prefix` boundaries including embedded `\0` and non-UTF-8 `BLOB`** | Exhaustively test lengths `0, 1, 3, 4, 5, 11, 12, 13, 16, 4096`, specifically injecting embedded-`\0` strings (`""`, `"\0"`, `"a"`, `"a\0"`, `"a\0\0"`, `"a\0b"`, `"a\0\x01"`) and arbitrary high-byte non-UTF-8 `BLOB`s (`0x80..=0xFF`); cross-check `inline_key()` and `known_order()` against standard `&[u8]` `Ord`/`Eq`; verify single-arena `u64` offset representation handles logical offsets `> 4 GiB` | `inline_key()` and `known_order()` agree **100%** with standard byte-slice comparison across all lengths, embedded `\0` inputs, and binary `BLOB`s; mismatched-prefix comparisons on `> 12B` strings verify zero arena dereferences |
| 5 | **`Fused` interval-arithmetic overflow fallback & 100% error/NULL equivalence** | Run TPC-H-style chains `l_extendedprice * (1 - l_discount) * (1 + l_tax)` and signed integer / `DECIMAL` boundary datasets: (1) safe-range chunks execute the `BLOCK = 256` fused path (asserting zero intermediate `Vector` slot allocations); (2) inject overflow boundaries, `NULL` rows, and unsupported `Form`s to trigger fallback; (3) diff row-by-row against `fused_arithmetic_enabled = false` | Safe chunks consistently hit `Fused` with zero intermediate `Vector` allocations; boundary overflow chunks seamlessly fall back, matching non-fused execution **100%** in `ErrorKind::Type`, overflow detection, and NULL propagation |
| 6 | **Two-layer `Fallback` zero fast-path triggers & exact slow-path counting** | Reset the process-wide atomic matrix and thread-local `FallbackDelta`: (1) run all specialized compressed fast paths (`BitPacked` compare, `Dictionary` scalar eval, `Fsst` compressed equality, `Rle` run aggregate, `Constant` broadcast) and assert strictly zero increments in both layers; (2) trigger an unspecialized mixed-form pair (e.g., `Fsst` + `Rle` cross-column concat) | Both `Fallback` layers remain strictly **0** across all specialized fast paths (verifying zero false triggers and zero fast-path overhead); slow paths increment the exact `(KernelKind, left_form, right_form)` matrix cell and attribute exact `FallbackDelta` counts to the query operator Profile |
| 7 | **In-Place `AggregateFunction` batch update, parallel combine, Spill serialization, and window reuse consistency** | Lay out multiple aggregates (`SUM`, `COUNT`, `AVG`, `MIN`, `MAX` covering POD numeric states and `needs_destroy = true` varlen string states) contiguously in aligned managed byte rows: (1) verify zero per-group heap allocations across 100,000 POD groups; (2) verify multi-threaded `update_batch` → `combine_batch` and partitioned Spill serialize/deserialize round-trips with zero leaks on drop/cancel; (3) compare grouped `SUM(x)` against windowed `SUM(x) OVER (PARTITION BY k ORDER BY t)` | Zero per-group heap boxing for POD aggregates with exact `state_align` compliance; parallel merge and Spill round-trips match single-threaded baselines per group with zero leaks for `needs_destroy = true` states under normal and cancel teardown; grouped `SUM` and window `SUM` match **100%** in type inference, all-NULL group behavior, and values |
