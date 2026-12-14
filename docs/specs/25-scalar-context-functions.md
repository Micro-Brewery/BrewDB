# Text, temporal, JSON and scoped scalar functions

The scalar implementation package owns text/regex, temporal/time-zone, JSON and their PostgreSQL computations. It depends on brew-expr function contracts and `brew_functions::common` algorithms. Engine assembles these definitions with the numeric family. Neither the contracts nor common computation depends on engine, catalog or a concrete function package.

## Ownership

family_signature.rs supplies the 188 migrated declarations and their family rules through expr's shared FunctionDefinition/Arity mechanism, along with aliases, declared catalog shapes and mismatch candidates. The legacy brew-functions facade reads that metadata for the existing binder and duckdb_functions consumers. PostgreSQL SQL overloads still resolve through pg_proc; implementation components own prosrc computations, strictness and error behavior. Definitions derive source volatility from the pinned PostgreSQL declarations, preserving the execution-stage errors of stable builders and formatters.

TextDefinition, TemporalDefinition and JsonDefinition select the final cast argument/result types and their ScalarFunction implementation. PostgreSQL definitions select the component callback and its NULL rules at binding. Numeric/temporal operator assembly chooses the appropriate owner before execution. A function callback runs once per batch; it performs no registry or catalog lookup inside the row loop.

| Owner | Responsibility |
|---|---|
| brew-expr/function | Signatures, descriptors, batch contracts and retained implementation identity |
| `brew_functions::common` | Factories, overload selection and immutable registry views |
| `brew_functions::scalar` | Family signatures, computations, literal preparation and explicit service captures |
| `brew_functions::common` | Physical validity/form helpers, value hashing and generic sequence stepping; no SQL names or runtime lookup |
| brew-bind | SQL syntax, casts, unknown literals, literal-dependent result fields and catalog dependency capture |
| brew-engine / brew-server | Existing connection/server resource ownership and lifecycle; assembly and backend admission |
| `brew_functions::scalar::dispatch` | Scalar and nested calls over vectors and individual values |

Value hashing is shared common computation; aggregate Sketch state remains with the aggregate implementation. Generic stepping takes an explicit calendar-shift callback, so common has no dependency on temporal implementations. Stable session functions continue using the binder's existing Session reads and constant binding, preserving statement/transaction time semantics.

## Preparation and physical execution

Recipe belongs to scalar implementations. ScalarFunction.prepare receives ScalarPrepareArgs with literals, final types and the return field once when the vector evaluator is built. Registration::prepared retains identity, version and descriptor, and verifies that preparation preserves compiled admission capabilities. Functions without preparation state retain their original bound implementation.

LIKE and regex patterns retain executor-local prepared state. Invalid patterns stay unprepared so an unreachable CASE arm does not raise an earlier error. Native string readers, flat and dictionary mappings, validity masks, constant-batch shortcuts, typed date loops and counted value fallbacks retain their existing behavior. Zero-argument JSON builders expand to the explicit batch row count.

Registered builtin LIKE calls retain the vector evaluator's survivor-only filtering and the compiler's dictionary predicate recognition and source-column read elimination through a trusted builtin lowering tag. Same-named extensions without that capability remain opaque. Generated body/kernel equivalence tests cover the migrated LIKE path. There is no new backend-routing owner in this change.

## Explicit services

ScalarBindContext is a narrow binding view over the existing Session and an optional selected sequence counter. It retains no catalog, AST or engine. Factories with mutable service captures bind through FunctionView::bind_scoped_scalar. Those captures never enter the signature-only factory cache. Pure UTC specializations retain that cache; session-zone values use the existing Session dependency validation.

| Function | Captured capability and lifecycle |
|---|---|
| Advisory locks | Arc<Locks> for one server/embedding scope, owner and database key, and bound timeout; scope methods handle lock and transaction/session cleanup |
| pg_sleep | The same explicit scope and owner; evaluation reads its current cancellation token, refreshed for every statement |
| nextval/currval/setval | The selected Arc<Counter>; qualified catalog dependencies remain with the bound plan |
| random/UUID/setseed | A Generator owned by Conn and supplied through the Session view |
| clock_timestamp | A zero-argument batch implementation that reads the clock per row and needs no RNG |

Advisory/cancellation state no longer uses a process-global backend-number map. Separate scopes can reuse a backend number without releasing or cancelling each other's work. Dropping or switching a PostgreSQL session releases its prior scope. Sequence execution and the direct INSERT-default path retain their counter directly; the global weak counter registry is removed.

PCG32/UUID algorithms and the existing per-batch seed acquisition remain unchanged. Reseeding one connection does not move another connection's generator. COPY UUID file names borrow that same connection source and retain their seed-consumption order. Legacy constant-batch behavior for setseed/sleep_ms and per-row counter/lock effects is retained. PostgreSQL array sampling now uses the connection Generator through a separate stream unaffected by setseed; [nested functions](26-nested-functions.md) own that binding.

Volatility, effect and retry properties travel with the selected service implementation. Service callbacks do not opt into compiled vcall or builtin lowering; admission chooses the vector path before effects, and execution is not replayed after a failed compilation attempt. Existing prepared Session/catalog validation handles settings changes, sequence dependencies and retained implementation lifetimes.

## Remaining boundaries

Shared string/list overloads compose with the [nested implementation](26-nested-functions.md) during instance assembly. Aggregate, window and table-expansion implementations retain their scheduled owners. Common folding/catalog-property unification belongs to the public-evaluation stage; removal of legacy packages and name dispatch belongs to the final compatibility cleanup. This change adds no distributed execution, session crate or RuntimeEnv container.

## Verification

The runtime candidate f333b472a01a97b14ea9f88f0803d1458e69e996 passed cargo xtask ci --full with warnings denied: 7,746 tests, zero failures and the original three ignored cases. The gate includes Rust 1.88 MSRV, documentation and the external corpus (7/7). Recorded compiler/process evidence verifies the candidate library and shell, opt-level=2, debug assertions, and the parser debug=1 package override in the corpus. Targeted coverage includes scope isolation, refreshed cancellation, per-row sequence effects and prepared rebind, independent random sources, timezone rebind, lazy regex errors, COPY seed consumption and generated LIKE code equivalence.

The [measurement record](perf/192-scalar-context.md) contains the complete default and compiled/direct ClickBench 43-query and TPC-H SF10 22-query comparisons, repaired survivor-filter regression, original-prefix controls, paired profiles, binary/source identities and remaining positive per-query differences. Documentation-only delivery changes retain measured release byte identity. Remote CI is user-waived and unverified; performance acceptance remains separate from the passing functional gate.

Interval field arithmetic, floating digit rendering and overflow diagnostics are shared functions-common algorithms. SQL formatting wrappers remain scalar; temporal aggregate signatures and states belong to [aggregate implementations](27-aggregate-functions.md).

[Shared function contracts](30-function-contracts.md) specify common declaration properties, literal-aware JSON path return typing and borrowed ScalarFunctionArgs.
