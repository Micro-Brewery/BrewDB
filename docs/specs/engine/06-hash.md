# Hashing and lookup

## 6.1 Equality

`Key`, `same` and canonical value hashing define grouping equality. Equal values must hash equally across flat, dictionary, packed and other physical forms. Nulls form one grouping key, and floating-point canonicalization keeps equality and hashing consistent. Joins add their own null-matching rule above this layer. [Key semantics](../../../crates/brew-physical-planner/src/operators/common/key.rs), [column hashing](../../../crates/brew-physical-planner/src/operators/common/hash.rs)

## 6.2 General grouping table

`Table` stores keys by column and maps an input key to a group slot. Hashes are computed a column at a time over a batch, and comparisons read the input vectors in place. An existing group reuses its slot. A new group appends its key to the retained columns. Buckets combine a salt and slot in one word. [Table](../../../crates/brew-physical-planner/src/operators/common/hash.rs)

This path avoids constructing a vector of boxed values for every input row. General `RowMap` and `RowSet` collections remain useful where the input is already expressed as values or the specialized shape does not apply. Both use the shared value equality and digest implementation. [Value collections and digest](../../../crates/brew-physical-planner/src/operators/common/key.rs)

## 6.3 Join lookup

`Lookup` adds row chains to the key-to-slot table. `head[slot]` and `next[row]` enumerate matching build rows. Chains retain build-side row order. Parallel construction partitions the build side by hash so each partition can fill its table and chains independently. [Join lookup](../../../crates/brew-physical-planner/src/operators/join/lookup.rs)

## 6.4 Keys and representation

A packed integer or dictionary code can be read in blocks without flattening its source. Shared dictionary identity allows code comparison when both sides refer to the same value domain. Otherwise equality and hashing must compare values across the domains. A code from one dictionary has no independent meaning in another dictionary. [Table code handling](../../../crates/brew-physical-planner/src/operators/common/hash.rs), [vector dictionaries](../../../crates/brew-vector/src/vector.rs)

Specialized aggregate paths use compact numeric records, stable string codes or mixed records when their keys and aggregate calls permit it. Their admission tests live beside the implementations, because a wrong admission can change equality or overflow behavior. [Aggregate selection](../../../crates/brew-physical-planner/src/operators/aggregate/sink.rs), [mixed records](../../../crates/brew-physical-planner/src/operators/aggregate/group_mixed.rs)

## 6.5 Hash function

The executor uses the `mix` and `spread` primitives in `key.rs` for the digest and column table. General fallback collections use `BuildHasherDefault<Digest>`. The executable hash implementation is the reference for these paths. The `hash.function` name in the seam catalog currently has no registered implementations. [Hash primitives](../../../crates/brew-physical-planner/src/operators/common/key.rs), [registry assembly](../../../crates/brew-physical-planner/src/register.rs)

## 6.6 Direct and ordered lookup

A dense bounded integer domain can address row heads by subtracting its lower bound. Distinct ordered build keys can use their rank to identify the row. Sparse integer domains can use a key bitmap and rank metadata. These representations feed the same join matching rules as the general hash lookup. [Lookup representations](../../../crates/brew-physical-planner/src/operators/join/lookup.rs)

## 6.7 Partition ownership

Large aggregates and join builds use partitioned work where the particular operator supports it. Grouping distributes compact records or local states to partition owners and merges each partition independently. A join partitions its retained side before building lookup structures. The implementation chooses the partition representation for the concrete key and state shape. [Aggregate partitions](../../../crates/brew-physical-planner/src/operators/aggregate/sink.rs), [lookup build](../../../crates/brew-physical-planner/src/operators/join/lookup.rs)

## 6.8 Memory and validation

Stateful operators reserve memory for retained key columns, bucket capacity, chains and aggregate state. A representation's capacity matters even before all slots are occupied. External behavior is determined by the consuming operator, with aggregate replay and external sorting described in their own chapters. [Memory accounting](../../../crates/brew-common/src/memory.rs), [aggregation](07-aggregate.md#78-combining-and-spilling), [external sort](09-sort-and-window.md#94-external-sort)

Hash tests cover collisions, nulls, floating values and equivalent keys in different vector forms. Lookup tests also cover duplicates, direct addressing, partitions and row-chain order. [Table tests](../../../crates/brew-physical-planner/src/operators/common/hash.rs), [lookup tests](../../../crates/brew-physical-planner/src/operators/join/lookup.rs), [key tests](../../../crates/brew-physical-planner/src/operators/common/key.rs)
