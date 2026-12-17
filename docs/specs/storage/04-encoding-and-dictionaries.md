# Types, encodings and dictionary domains

## 04.1 Supported types

`brew_storage_cask::stores` and the type-tag encoder are the persistence admission boundary. Supported types include fixed-width numeric and temporal values, decimal, strings and binary values, JSON/JSONB, VARIANT and nested LIST, ARRAY, STRUCT, MAP and UNION types. Admission for a particular declared type still follows its encoder, including child types. [Type tags](../../../crates/brew-storage-cask/src/lib.rs)

Do not infer storage behavior from a SQL type name alone. Logical types can share a physical byte layout while casts, comparisons, validity and output semantics remain different.

## 04.2 Scalar pages

Fixed-width plain values use typed little-endian arrays. Integer choices include specialized packing and sequences; strings and other variable-length values use offset/payload or dictionary-based representations as admitted by the native writer.

`brew_vector::encoding` supplies a bounded chooser and integer, string, bit-packing and sequence codecs. The native writer decides which concrete page forms it writes. The existence of a codec candidate does not mean every type or every page uses it. [Chooser](../../../crates/brew-vector/src/encoding/chooser.rs), [integer](../../../crates/brew-vector/src/encoding/integer.rs), [string](../../../crates/brew-vector/src/encoding/string.rs), [sequence](../../../crates/brew-vector/src/encoding/sequence.rs)

Encoding decisions balance bytes, encoding work and downstream access. A string cascade useful for a large dictionary is not automatically the right choice for every plain page.

## 04.3 Stable global codes

An admitted string or binary column can use a table-column dictionary whose codes have the same meaning across its coded parts. The reader's dictionary identity and vector form carry that promise. Page-local dictionary codes are not stable global codes.

Slicing, gathering, grouping and exchanging codes must retain the dictionary domain. Different domains need value comparison or reconciliation. Lexicographic order is not implied by code assignment; a sorted dictionary lookup and its rank mapping are separate information.

A transformed string expression can return a new domain or plain strings. Reusing input codes for its output needs proof, not the observation that both happen to be strings.

## 04.4 Dictionary construction and demotion

The writer separates unique payload storage, offsets, hash lookup and collision handling. Hash equality is only a lookup candidate; exact byte equality decides whether a value already exists.

Local stripe dictionaries merge into a global domain before globally mapped code pages are finalized. Admission can reject low-reuse columns, and a memory cap can demote a growing dictionary. The table records the transition so later uncoded parts remain visible. [Preparation](../../../crates/brew-storage-cask/src/prepare.rs), [writing](02-writing-and-checkpoint.md)

A global dictionary can therefore describe only a coded prefix. Its size is not automatically the whole column's DISTINCT answer, and postings over it need a conservative treatment of uncoded rows.

## 04.5 Payload blocks and ownership

The dictionary index, payload-block locations, order information and payload integrity have separate representations. Payload can be written during the load instead of retained as a second full finalization copy.

Readers can keep an external dictionary handle and materialize bytes only for needed values. Shared immutable arenas and paged text avoid repeated copies across consumers, but live handles extend the lifetime of their backing storage. [Reader and dictionary pages](../../../crates/brew-storage-cask/src/lib.rs), [vector strings](../../../crates/brew-vector/src/string.rs)

## 04.6 Nested columns

The current nested codec serializes each row's nested value into a variable-length byte string. Child counts, null flags and member tags describe lists, arrays, structs, maps and unions against the declared type. Scanning reconstructs values from those bytes. [Nested codec](../../../crates/brew-storage-cask/src/nested.rs)

Persistence of nested values is implemented. Independent child pages, field projection into those pages and columnar nested shredding are not established by that codec.

## 04.7 VARIANT

VARIANT values use a self-describing binary encoding containing a kind and payload, recursively for arrays and objects. Native scalar-page persistence uses the variable-length layout with an offset per row and the complete encoded values. It does not split fields such as `v.a` into typed subcolumns. [Value encoding](../../../crates/brew-common/src/variant.rs), [native page encoding](../../../crates/brew-storage-cask/src/lib.rs)

The compatibility setting `variant_minimum_shredding_size` is a stored knob, not a current shredding implementation. A future shredding design must state field/type selection, residual storage, reconstruction, null/missing semantics and projection behavior. [Setting catalog](../../../crates/brew-functions/src/table/settings.rs)

## 04.8 Cross-column proposals

General shared FSST tables, arbitrary functional recomputation and a universal cross-column dependency codec from the old design must not be described as the native page grammar without a writer/reader pair. A relationship observed on one data sample is insufficient to drop an original column.

Any derived representation must reconstruct exact values, preserve independently projected access and include its extra decode/build cost in measurements. The old size estimates and rejected dependency assumptions are preserved as [historical accounting](../perf/storage/legacy-size-accounting.md).
