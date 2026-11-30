# Function contracts and registration

The engine owns an instance function registry. Binding selects a versioned implementation once, and expression evaluation, preparation, optimization and compiled lowering retain that selection. This document specifies the implemented R04 boundary.

## Ownership and dependencies

`brew-expr` owns function identity, signatures, semantic descriptors, scalar/aggregate/window contracts, reusable registration and immutable views. Its dependencies are `brew-common` and `brew-vector`. It does not import a concrete function family, binder, plan, physical backend or engine.

`brew-functions-common` contains shared computation without SQL name registration. `brew-functions-scalar` supplies the first registered overloads and `register_all`. Engine creates and owns an instance registry, installs this default set, and accepts user scalar implementations through `Database::register_scalar`. The embedding crate reexports the public contracts and Vector under `brew::functions`.

The migrated default overloads are `abs(INTEGER) -> INTEGER` and `abs(BIGINT) -> BIGINT`. Remaining builtin overloads continue through the existing static signatures and kernels. Their removal belongs to the family migrations R06-R11 and final removal R19/R49; R04 does not claim the legacy catalogs have been replaced.

## Registration and resolution

A FunctionDescriptor contains its canonical display name, aliases, fixed argument and return types, execution family, implementation version, volatility, NULL and error behavior, side effects, and parallel/retry properties. This first contract resolves fixed overloads; it does not advertise polymorphic return rules or query-specific Recipe preparation for unmigrated families.

Registration validates every canonical/alias conflict before publishing one new version. Matching is ASCII case insensitive. Duplicate spellings, empty names and the reserved execution-token prefix are rejected. Engine also asks the binder's resolver whether a spelling belongs to an intrinsic, builtin, PostgreSQL procedure or existing catalog macro. A rejected alias cannot partially install its canonical name.

FunctionRegistry provides typed scalar, aggregate and window registration. Registry<T> is the reusable higher-layer facility. A FunctionView is read only and retains the exact state at its captured version. Exact argument types win; otherwise the resolver chooses the lowest existing implicit cast cost. Equal costs are an ambiguity error. Binder inserts the selected argument casts once.

Each successful registration receives a process-unique FunctionId. Registration exposes read-only identity, version, descriptor and implementation accessors. The identifier is not derived from SQL spelling and is not a persistent wire identifier. Different registries cannot reuse it for different implementations. Registration and version counters reject exhaustion.

## Plans, preparation and caches

The existing Expr/Plan arena, expression references and parallel type arrays remain authoritative. Registered calls reuse Expr::Function with an arena-local opaque execution token. Plan owns the token-to-selected-registration lease association; it does not consult a process-global implementation map. Canonical names remain available through the descriptor for plans and diagnostics. Textual plan display does not serialize implementation leases.

Plan clone and optimizer expression reconstruction retain the selected identity and Arc implementation. The binding environment's registry version is recorded before expression construction, including expressions subsequently folded to constants. Scalar binding checks both the declared and actual implementation family.

BindingContext borrows the original Parameters and carries one immutable function view. Ordinary statements, nested binders, named EXECUTE and Prepared use this environment without copying parameter values merely to attach registration. Parameters::new remains a const, allocation-free constructor.

New registrations advance the existing description/settings stamp. Simple and Kept caches also compare the plan's actual captured registry version, so an old overload bound during concurrent registration cannot be cached as a new selection. Already bound plans retain their original implementation; new binding uses a new view. No replacement/removal lifecycle API is introduced by R04.

## Evaluation and errors

ScalarFunction is a batch contract over borrowed vectors. The shared boundary verifies argument types/lengths and result type/length. Strict NULL calls normally gather only live inputs; NO_ROW selection restores their results without materializing an output Vec<Value>. All-NULL inputs bypass the callback. A native implementation may explicitly promise to enforce strict NULL handling itself.

The migrated abs implementation uses native signed integer buffers and existing validity/selection/dictionary access, plus a constant fast path. Its generic operations specialize with the concrete implementation; successful native rows do not build Value objects or make per-row trait calls. The value fallback remains for representations without the native run. Overflow text, error class, PostgreSQL SQLSTATE/message and masked-input behavior match the existing overloads.

Only immutable, effect-free Foldable calls are eligible for common constant evaluation. ExecutionOnly calls remain at execution; existing binder-versus-optimizer rules still decide whether a failed fold is raised or abandoned. Stable/volatile registrations are not treated as immutable by folding and optimizer analysis. Execution diagnostics render descriptor display names, never the opaque execution token.

R04 rejects side_effects=true, parallel_safe=false and retry_safe=false. These capability combinations require later scheduling/transaction integration; they are not silently accepted as unused metadata.

## Backend support

The ordinary expression evaluator uses the Plan's selected implementation. Vector Prepared captures its direct implementation lease at construction and calls it once per batch; execution performs no SQL name resolution or registry lookup.

Compiled lowering carries a dedicated Registered physical expression containing the same lease. The migrated abs overloads can use the existing intrinsic lowering. User scalars explicitly opt in to the existing single-row vcall ABI; its runtime factory captures the implementation lease and invokes that exact callback. Batch-only functions are refused during admission and run through vector execution, without restarting an already executed query.

Unparameterized Prepared statements can use this compiled path. Parameterized Prepared statements retain the engine's existing vectorized routing; R04 does not replace the parameter services or broaden the R28/R29 routing work. Configuration alone is not evidence of actual compiled execution.

AggregateState defines local update, merge, finalize and state inspection; AggregateFunction supplies its state factory/type and merge capability. WindowFunction defines local frame evaluation. These are registered contracts only in R04: scalar binding rejects these families before execution. Aggregate/window consumers belong to R09/R10. No distributed execution is added.

## Validation evidence

Runtime `068f21d20a0f3c913ad8135c776b2ed92133c40e` passed the full strict G1 gate: 7,722 passed, zero failed and three pre-existing manual-measurement ignores, including actual Rust 1.88.0 and all seven external corpus tests. The exported source is audited against all 1,867 files of that commit. Corpus compiler/process evidence records the candidate brew/engine libraries, candidate shell, optimization level 2, enabled debug assertions and parser debug information level 1. Raw evidence is under `target/r04-function-registry/`, including `isolated-source.json`, `g1-summary.json` and `g1-provenance.json`.

The required default ClickBench 43 and TPC-H SF10 22 queries completed successfully for both release binaries, followed by supplemental compiled/direct measurements. Successful queries do not establish performance acceptance: the original default TPC-H run has 20 of 22 slower candidate medians, and directed controls retain residual losses on TPC-H Q21 and compiled ClickBench Q20/Q21/Q22. Original and controlled medians, inclusive IQRs, diagnostic conditions and remaining gaps are recorded in [the performance investigation](perf/189-function-registry.md).

The native abs supplement measures a BIGINT input over 59,986,052 rows. Its two SQL output expressions are combined into one aggregate by the optimizer, so this is not independent INTEGER performance coverage. INTEGER behavior is covered by correctness tests. Remote PR CI is explicitly waived by the user and is not run or verified.
