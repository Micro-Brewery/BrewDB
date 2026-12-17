# Pipeline representations and state

## 16.1 Implemented representations

The vectorized engine constructs a graph of [source, stream and sink states](../../../crates/brew-pipeline/src/state.rs). Pipelines run in dependency order, with eligible parallel work inside a pipeline. Configuration is shared; mutable state belongs to instances and explicit shared operator state. [Traits](../../../crates/brew-pipeline/src/operator.rs), [query](../../../crates/brew-exec-vectorized/src/query.rs)

The compiled backend translates the common physical plan into a `Rel` tree, a stage graph and QIR. Supported filters and projections are substituted into compiled pipeline expressions. Join builds establish dependencies before probe work. [Physical tree](../../../crates/brew-exec-compiled/src/plan/mod.rs), [stages](../../../crates/brew-exec-compiled/src/pipe/mod.rs), [generator](../../../crates/brew-exec-compiled/src/codegen/mod.rs), [QIR](../../../crates/brew-exec-compiled/src/ir/mod.rs)

The engine's compiled entry can use vectorized scan infrastructure to feed compiled bodies. This integration does not mean the default vectorized operators interpret the same QIR or a common thirty-block program.

## 16.2 Dependencies

A consumer of a hash table, key set or materialized result must wait until the producing state is ready. Completing a build is distinct from receiving its first chunk. The graph must not permit membership tests on incomplete producer sets.

Vectorized progress distinguishes more work, repeated output from the same input, completion and blocking. These operator contracts are not SQL-level relational nodes. [Traits and progress](../../../crates/brew-pipeline/src/operator.rs), [scheduler](../engine/10-scheduler.md)

Order requested by SQL, restored source order and incidental worker completion order are different contracts. A lowering must preserve the required one and must not rely on an unrequested order to justify a result rewrite.

## 16.3 State ownership

Local state is accumulated per instance and combined into the operator. Taking local state by value during combine helps prevent duplicate merges. Shared state, retained input, output buffers and scratch each need an owner and lifetime.

A future declarative state description should identify key and payload types, validity, scope, reservation, partitioning, merge and drain behavior, and spill ownership. This is the retained design goal from the former pipeline-program proposal, not a universal state declaration already shared by all operators.

Memory charged to the query differs from process RSS. Generated bodies also call runtime helpers that can retain memory; declaring only the loop's visible buffers does not establish complete accounting. [Memory](../../../crates/brew-common/src/memory.rs), [compiler runtime](../../../crates/brew-exec-compiled/src/rt/mod.rs)

## 16.4 A possible shared program

A broader shared executable representation could express data movement, comparison/selection, hashing and keys, lookup/insert, state update/merge and drain. It would need explicit side effects, ownership and cancellation/error behavior.

The old target of about thirty blocks is a design hypothesis, not a closed implemented set. Window frames, recursive execution, lateral functions and nullable joins must be represented before declaring that set complete. Opaque wrappers over current operators are an incremental migration option.

Do not reduce SQL semantics to four integer widths alone. Decimal scaling and overflow, 128-bit values, timestamps, strings, nulls and nested types must remain represented wherever they affect instructions or runtime calls. A shared backend must preserve errors as well as successful values.

## 16.5 Migration criteria

Start with a real repeated decision or primitive whose owners currently disagree. Describe its inputs, effects and fallback; lower one supported family; compare against the current implementation. Only then broaden the vocabulary.

An explicit physical choice can first lower to an existing operator wrapper. This retains a working engine while new primitives are extracted. It does not prove that an interpreter over small blocks is automatically as fast as today's specialized operator.

Each new representation needs the diagnostic, validation and differential surfaces it actually supports. A printer alone is not a round-trip guarantee. A common IR is useful only if real consumers share it and their semantics are verified.

## 16.6 Relation to compiler work

The current compiled pipeline graph, state ABI and QIR remain the implementation baseline. Backend selection, executable code lifetime and promotion belong to compiler contracts. A new vectorized representation must not silently change those ABI or state guarantees.

Detailed execution is in [engine scheduling](../engine/10-scheduler.md), [compiler pipelines and state](../compiler/05-pipelines-and-state.md) and [QIR](../compiler/06-qir.md). Unresolved sharing questions remain in [remaining work](13-the-plan.md#134-open-questions).
