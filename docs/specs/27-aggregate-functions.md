# Aggregate function ownership

brew-functions-aggregate owns ordinary aggregate definitions, aliases, overload rules, native state and batch computation. Engine installs the family in its `brew_functions::registry::FunctionRegistry`. The brew-functions catalog delegates aggregate rows, casts and diagnostic candidates to that owner; it does not keep a second aggregate signature table.

## Dependencies and computation

The aggregate implementation is rank 4. It depends on brew-common, brew-vector, brew-expr, brew-functions-common, brew-encoding and brew-pgtypes, with no dependency on scalar/nested implementations, kernels, planner, catalog or engine. Its implementation modules own statistics, quantiles, ordered sets, arg extrema, sketches, PostgreSQL variance/regression, temporal means and string aggregation.

State export/import implementation lives in src/export.rs, beside aggregate.rs. An explicit module path preserves its private access to accumulator state and the existing aggregate::export module identity.

Interval field arithmetic, overflow diagnostics and floating digit rendering are shared algorithms in functions-common. SQL printf/format parsing, registration and wrappers remain in scalar. Temporal avg overloads, including DATE and timestamp-precision casts, belong to aggregate. The remaining kernel entry points forward aggregate and scalar state-companion computation to the new owner while compatibility removal proceeds.

## Binding and local contracts

AggregateFunctionFactory consumes the final Signature and typed AggregateOptions after SQL casts and literal-dependent typing. Options describe the number of value arguments, StateKey ordering and state export. It returns one descriptor and AggregateFunction. FunctionDescriptor.aggregate declares the aggregate kind and execution-only state errors; scalar constant folding does not evaluate its callbacks. The factory cache key includes both the signature and typed options, so plain, ordered and exported calls retain distinct leases.

The builtin implementation creates a real AggregateState. Batch updates check argument types and lengths; merge checks call/signature identity; finalize uses the existing accumulator. This contract can be called independently of a planner. Native builtin lowering is an explicit implementation capability. Arbitrary external aggregate executor admission is separate; registration alone does not supply a native builtin implementation.

Group calls, scalar-subquery list construction and ordinary aggregates inside OVER retain the selected lease in the existing Plan function arena. Display spelling remains separate from the identity token. Plan.string exposes the trusted complete lowering spelling to native consumers, including ordering/export information. A standalone caller supplying a partial function view retains access to builtin aggregates through the aggregate owner's immutable default view.

Public contracts live under brew_expr::function. The crate root declares bound and function; definitions and traits do not live in lib.rs. Aggregate execution contracts, descriptors and the ListAggregate capability live under src/function/. Factories and registration live in brew-functions/src/registry/.

## Native execution and state ABI

Vectorized group/window operators use inline Accumulator values and the existing native run, scattered, encoded and shared-slot loops. Builtin execution adds no per-group trait box or per-row registry lookup. Group hash tables, slots, DISTINCT/FILTER, ordering, spilling and scheduling stay with the physical backend. Factory selection and leases do not replace those operators.

Compiled state layout helpers move with the implementations. StateKey/StateType, compiled runtime call signatures and EXPORT_STATE serialization retain their existing layouts, constants and ordering information. The x86-64 inline Accumulator remains 32 bytes with 16-byte alignment. Native hot-text linker patterns follow the moved symbols. This change adds no distributed partial/final protocol or scheduler.

The nested list_aggr definition receives a ListAggregate capability during engine assembly. The capability is owned by expr and implemented by aggregate; one call processes a batch using the original native grouped loops. Nested and aggregate implementations remain independent at the same layer. Dedicated window-function ownership remains separate from ordinary aggregates evaluated over a window.

## Signature semantics and verification

Type rules document their domain, argument conversions and return typing. RepeatedState describes combine_aggr(state[, repetitions]) and its BIGINT repetition count. Catalog type spelling is independent of coercion. Parameter-order mnemonics and comments belonging to removed definitions are not part of the maintained abstraction.

[Aggregate contract tests](../../crates/brew-functions-aggregate/tests/contracts.rs) cover actual state updates/merge, type checks, ordered-state isolation, aliases/snapshots, count-star and inline layout. [Engine boundary tests](../../crates/brew/tests/aggregate_functions.rs) cover group/OVER leases, partial standalone views, prepared DISTINCT/FILTER/ordering and state export in both backends. Existing aggregate, native dictionary, parallel merge, PostgreSQL and compatibility tests remain in the full gate.

[Performance evidence](perf/194-aggregate-functions.md) records final-candidate regression, source/binary identities, complete Querybrew comparisons, slower queries and confirmation limits.

The aggregate adapter alone translates the legacy ordering/export spelling to typed options and back for native lowering. DISTINCT/FILTER remain operator selections before state update. [Shared function contracts](30-function-contracts.md) specify common declaration and registry mechanics.
