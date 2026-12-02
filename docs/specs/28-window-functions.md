# Dedicated window functions

brew-functions-window owns the twelve dedicated window definitions and rank_dense alias: row_number, rank, dense_rank, percent_rank, cume_dist, ntile, first_value, last_value, nth_value, lag, lead and fill. The package is rank 4 and depends only on common, vector and expr. It owns signatures, catalog spelling, null-treatment capabilities, ranking and bucket arithmetic, value selection, offset checking and interpolation. Definitions, registration and computation live in separate modules; lib.rs only declares modules and exports assembly entry points.

## Binding and retained implementations

Engine assembles the family into its instance FunctionRegistry. WindowFunctionFactory validates final SQL argument/result types and returns a descriptor and a real WindowFunction implementation. bind_window caches that typed lease during binding. Aliases share the same implementation identity; immutable views retain their registry version. Standalone and partial-registry binders retain builtin window access through the same family definitions.

The binder applies SQL literal/dialect typing, inserts casts, and attaches the selected lease to the existing Plan function arena. The prepared window call retains that registration. Plan string/display access preserves the trusted builtin lowering name. No registry lookup or trait box is introduced per output row.

Ordinary aggregates under OVER continue to bind AggregateFunction and use the aggregate family's native accumulator. They do not become dedicated window implementations. The legacy brew-functions signature facade delegates window metadata and resolution to the owning package, pending the common facade removal.

## Computation and operator responsibilities

WindowContext contains the current row, ranking positions and a caller-selected frame. A range needs no row-index allocation; an explicitly selected frame can describe another order and exclusions. WindowFunction evaluates ranking/value calls through borrowed WindowFunctionArgs and evaluates fill once through WindowPartitionArgs. Both carry explicit rows and a bound return field. Ranking counts and peer positions are supplied by the operator. Offset functions read partition order; their frame is independent of the written frame. Errors belong to execution, including PostgreSQL's nonpositive nth_value and ntile errors.

The native executor lowers a retained builtin once to the family's typed Kind and invokes the same family computation through static helpers over its existing gathered values. Value selection accepts a lazy, double-ended frame iterator: last_value still scans backward, and nth_value checks its count before ordering the frame. Lag/lead keep checked offsets, negative/zero counts, per-row defaults and IGNORE NULLS. Fill borrows native values and keeps its original anchor scan, floating operation order, rounding and overflow behavior.

Native value selection keeps direct row traversal, with separate borrowed-value and exclusion callbacks. Ranking reads its gathered argument only for ntile. Small arithmetic helpers expose their inline bodies across the package boundary. These choices retain the original access order and avoid extra value adapters in the row loop.

Calls with an internal ORDER BY use ordered.rs. The backend supplies frame bounds, ordering-prefix facts, lazy peer positions and key-comparison counts; the function package computes ranking and shift targets. Prefix shortcuts, rows outside their frames, empty frames and checked offset errors retain the existing dialect behavior. The backend alone orders rows and maps an ordered-frame target back to partition storage.

Sorting, stable tie handling, partition/peer discovery, ROWS/RANGE/GROUPS bounds, exclusions, buffering, memory accounting and scheduling remain in brew-exec. The new package imports no Plan, Session owner, scheduler or sort implementation. SQL modifier placement stays with the binder; fill's type/order constraints and their error order belong to the function package. PostgreSQL's per-row refusal of unsupported null treatment also belongs there; the legacy kernel forwards to that owner so empty-input and row-description timing stay unchanged.

## Backend admission

The compiled planner retains its existing window refusal and vectorized fallback. No new compiled window operator or distributed execution is added. Both engine modes therefore consume the same retained function definitions and native computation. Arbitrary registered window executor admission remains separate work; a descriptor alone does not grant builtin lowering.

## Validation

The existing window integration suite covers ranking, peer ties, frame bounds/exclusions, NULL policies, internal ordering and fill arithmetic. Contract tests cover typed leases, aliases, immutable views, signature rejection, selected frame rows, offset extremes, interpolation and lazy error order. Prepared-query integration exercises dedicated and aggregate OVER calls in vectorized and compiled-request modes. The complete local gate passes 7,769 tests with 3 original ignored measurements, including actual Rust1.88 and corpus7/7. Exact source, compiler and linkage evidence is under target/r10-window-functions/inline/.

[Window migration measurements](perf/195-window-functions.md) record complete default/compiled-request ClickBench43 and TPC-H SF10 22 comparisons, five dedicated workloads, original-prefix confirmations, PMU diagnostics and remaining positive residuals. Raw results are under target/querybrew/r10-window-functions-verified/. Performance acceptance remains part of review before merge.

Window declarations use expr's FunctionDefinition and Arity with their own Kind rule; catalog aliases and properties share those declarations. [Shared function contracts](30-function-contracts.md) specify current common interfaces.
