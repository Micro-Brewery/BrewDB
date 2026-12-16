# Data plane

## 3.1 Vector and chunk

`Vector` carries a logical type, length, physical representation and validity. `Chunk` carries columns of equal length and an explicit row count. A chunk can have rows with zero columns, which is necessary for scans that only supply a count. Constructors check column lengths and the maximum vector width. [Vector](../../../crates/brew-vector/src/vector.rs), [Chunk](../../../crates/brew-vector/src/chunk.rs)

| Physical form | Representation and use |
| --- | --- |
| `Flat` | A typed `Data` buffer |
| `Constant` | One value repeated |
| `Sequence` | A start and increment |
| `Dictionary` | Codes into a smaller value vector |
| `BitPacked` | Packed integer codes with range metadata |
| `StringView` | Fixed-width views over shared string bytes |
| `Fsst` | Individually accessible compressed strings and a symbol table |
| `Rle` | Values and run boundaries |
| `List` | Child values and a start and length per row |
| `Struct` | One child vector per field |
| `Gathered` | Row positions into a potentially large source vector |

`ARRAY` and `MAP` use the nested layouts with their logical types providing the extra rules. Kernels distinguish `Gathered` from `Dictionary`. Applying an operation to every dictionary value can save work, while applying it to every row of a gathered parent table can multiply the work. `fold_over_source` exposes that distinction. [Physical forms and access](../../../crates/brew-vector/src/vector.rs)

## 3.2 Typed access

`Data` has a buffer for each fixed-width physical type and a string column for variable-width values. The layout macro enumerates those cases so kernels can dispatch outside the row loop and operate on primitive slices. Dates and decimals retain logical meaning while sharing physical storage with integers. [Layouts](../../../crates/brew-vector/src/layout.rs), [typed comparisons](../../../crates/brew-expr/src/predicate/compare.rs)

## 3.3 Encoded access

Block decoding, gathers, code comparisons and run iteration are vector APIs. A consumer uses a specialized path when the input representation supports it and falls back to general value access otherwise. Dictionary predicates can evaluate distinct values once and map the result through the codes. [Vector accessors](../../../crates/brew-vector/src/vector.rs), [dictionary predicates](../../../crates/brew-expr/src/predicate/peel.rs)

## 3.4 Validity

`Validity` has `AllValid`, `AllInvalid` and `Mask` cases. The all-valid case removes per-value null handling from an eligible kernel. `Live` is a small borrowed view that allows a hot loop to hold the validity decision without repeatedly loading the enum through a shared reference. Validity semantics remain part of every encoded and nested representation. [Validity](../../../crates/brew-vector/src/validity.rs)

## 3.5 Strings

`StringView` occupies 16 bytes. Short strings are inline. Long strings carry a prefix and a block and offset into an arena held by the column. Sharing the arena lets slices and gathers retain the string bytes while copying or sharing the views. UTF-8 character operations and byte operations such as `strlen` use different kernels. [String storage](../../../crates/brew-vector/src/string.rs), [string kernels](../../../crates/brew-functions/src/scalar/string.rs)

## 3.6 Selection and compaction

`Selection` can hold a bitmap and lazily build its `u32` position list. Readers that only need the count can use the bitmap population directly. `Chunk::marked` retains a selection over the original columns. Other paths produce gathered columns for selected positions. Both shapes preserve the same rows. [Selections](../../../crates/brew-vector/src/selection.rs), [marked chunks](../../../crates/brew-vector/src/chunk.rs)

The registered compaction strategies are `never`, `fixed-threshold` and `learned-gain`. The default is `never`. The decision is taken at a batch boundary using downstream cost information. Batch coalescing in the driver combines sparse output before another operator consumes it. [Compaction](../../../crates/brew-pipeline/src/compact.rs), [batch holding](../../../crates/brew-pipeline/src/hold.rs)

## 3.7 Vector width

`VECTOR_SIZE` is 8,192. Native parts, row groups, compression units and execution morsels have their own boundaries. A scan can split a stored part into several chunks, and a morsel can cover more than one chunk. [Width and rationale](../../../crates/brew-vector/src/vector.rs), [morsels](../../../crates/brew-pipeline/src/morsel.rs)

## 3.8 Buffer ownership

`Buffer` stores owned values or a window into an `Arc<Vec<T>>`. The shared variant carries its offset and length. Mutation through `to_mut` obtains owned storage when sharing requires a copy. The exported `Pin` alias is an opaque `Arc<dyn Any + Send + Sync>`, while the implemented `Buffer` variants are `Owned` and `Shared`. [Buffers](../../../crates/brew-vector/src/buffer.rs)

## 3.9 Flattening and fallback

Flattening converts a representation to plain values when a consumer requires them. Encoded consumers use the block, run or code accessors when they implement the same semantics. Slow-path counters distinguish row dispatch, flattening and other fallback causes. Operator instrumentation attributes their deltas to the operator. [Fallback causes](../../../crates/brew-common/src/slow.rs), [instrumentation](../../../crates/brew-pipeline/src/watch.rs)

## 3.10 Thread ownership

A chunk is `Send`, checked at compile time. Shared backing data retains thread-safe owners. Mutable expression scratch and operator-local state belong to one pipeline instance. [Chunk thread assertion](../../../crates/brew-vector/src/chunk.rs), [pipeline locals](../../../crates/brew-pipeline/src/dynamic.rs)

Vector tests cover forms, validity, slices, nested values and shared-buffer mutation. Kernel tests compare specialized paths with general evaluation over the same values. [Vector tests](../../../crates/brew-vector/src/vector.rs), [kernel comparisons](../../../crates/brew-expr/src/predicate/compare.rs)
