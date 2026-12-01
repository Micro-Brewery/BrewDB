# Function contracts and registration

The engine owns an instance function registry. Binding selects a versioned implementation once, and expression evaluation, preparation, optimization and compiled lowering retain that selection.

## Ownership and dependencies

`brew-expr` owns function identity, signatures, semantic descriptors, scalar/aggregate/window contracts, reusable registration and immutable views. Its dependencies are `brew-common` and `brew-vector`. It does not import a concrete function family, binder, plan, physical backend or engine.

`brew-functions-common` contains shared computation without SQL name registration. `brew-functions-scalar` registers numeric, bitwise, encoding and digest families through `register_all`. Engine creates and owns an instance registry, installs this default set, and accepts user scalar implementations through `Database::register_scalar`. The embedding crate reexports the public contracts and Vector under `brew::functions`.

The registered builtin families own their polymorphic signatures, aliases, error candidates and actual computation. [Scalar numeric functions](24-scalar-numeric-functions.md) specifies their boundary. Unmigrated families retain existing signatures and kernels.

## Registration and resolution

A FunctionDescriptor contains its canonical display name, aliases, fixed argument and return types, execution family, implementation version, volatility, NULL and error behavior, side effects, and parallel/retry properties. Exact extension registration resolves fixed signatures. ScalarFunctionFactory supports family-owned overload resolution and specialization of a final Signature into a ScalarFunctionBinding. This binding contains the descriptor and its ScalarFunction implementation. The implementation package owns the shape rules; the registry does not import SQL family code or planner types. Query-specific Recipe preparation remains with unmigrated families.

Registration validates every canonical/alias conflict before publishing one new version. Matching is ASCII case insensitive. Duplicate spellings, empty names and the reserved execution-token prefix are rejected. Engine also asks the binder's resolver whether a spelling belongs to an intrinsic, builtin, PostgreSQL procedure or existing catalog macro. A rejected alias cannot partially install its canonical name.

FunctionRegistry provides typed scalar, aggregate and window registration. Registry<T> is the reusable higher-layer facility. A FunctionView is read only and retains the exact state at its captured version. Exact argument types win; otherwise the resolver chooses the lowest existing implicit cast cost. Equal costs are an ambiguity error. Binder inserts the selected argument casts once. For migrated builtins it uses resolve_exact to keep extension overload selection separate, completes existing dialect, unknown-type and literal-dependent return rules, then asks bind_scalar for the final signature. Factories cache typed leases during binding; neither evaluator consults this cache while processing rows.

Each successful registration receives a process-unique FunctionId. Registration exposes read-only identity, version, descriptor and implementation accessors. The identifier is not derived from SQL spelling and is not a persistent wire identifier. Different registries cannot reuse it for different implementations. Registration and version counters reject exhaustion.

## Plans, preparation and caches

The existing Expr/Plan arena, expression references and parallel type arrays remain authoritative. Registered calls reuse Expr::Function with an arena-local opaque execution token. Trusted builtin lowering tags retain their existing semantic spelling through Plan::string, so arithmetic optimization and rendering continue to recognize them; the opaque token and selected implementation remain separate. Plan owns the token-to-selected-registration lease association; it does not consult a process-global implementation map. Canonical names remain available through the descriptor for plans and diagnostics. Textual plan display does not serialize implementation leases.

Plan clone and optimizer expression reconstruction retain the selected identity and Arc implementation. The binding environment's registry version is recorded before expression construction, including expressions subsequently folded to constants. Scalar binding checks both the declared and actual implementation family.

BindingContext borrows the original Parameters and carries one immutable function view. Ordinary statements, nested binders, named EXECUTE and Prepared use this environment without copying parameter values merely to attach registration. Parameters::new remains a const, allocation-free constructor.

New registrations advance the existing description/settings stamp. Simple and Kept caches also compare the plan's actual captured registry version, so an old overload bound during concurrent registration cannot be cached as a new selection. Already bound plans retain their original implementation; new binding uses a new view. The registry exposes no replacement or removal operation.

## Evaluation and errors

ScalarFunction is a batch contract over borrowed vectors. The shared boundary verifies argument types/lengths and result type/length. Strict NULL calls normally gather only live inputs; NO_ROW selection restores their results without materializing an output Vec<Value>. All-NULL inputs bypass the callback. A native implementation may explicitly promise to enforce strict NULL handling itself.

The default abs implementation uses native signed integer buffers and existing validity/selection/dictionary access, plus a constant fast path. Its generic operations specialize with the concrete implementation; successful native rows do not build Value objects or make per-row trait calls. The value fallback remains for representations without the native run. Overflow text, error class, PostgreSQL SQLSTATE/message and masked-input behavior match the existing overloads.

Only immutable, effect-free Foldable calls are eligible for common constant evaluation. ExecutionOnly calls remain at execution; existing binder-versus-optimizer rules still decide whether a failed fold is raised or abandoned. Stable/volatile registrations are not treated as immutable by folding and optimizer analysis. Execution diagnostics render descriptor display names, never the opaque execution token.

Registration rejects side_effects=true, parallel_safe=false and retry_safe=false. These capability combinations are unsupported and return an error.

## Backend support

ScalarFunction::evaluate_written accepts optional lazy error text through Written. Its default calls evaluate, so existing extension implementations keep their callback. Builtin arithmetic requests the text only on an error. The ordinary expression evaluator uses the Plan's selected implementation. Vector Prepared captures its direct implementation lease at construction and calls it once per batch; execution performs no SQL name resolution or registry lookup.

Compiled lowering carries a dedicated Registered physical expression containing the same lease. Migrated builtin overloads keep the existing intrinsic lowering or vcall helper for their implementation tag. User scalars explicitly opt in to the existing single-row vcall ABI; its runtime factory captures the implementation lease and invokes that exact callback. Batch-only functions are refused during admission and run through vector execution, without restarting an already executed query.

Unparameterized Prepared statements can use this compiled path. Parameterized Prepared statements use vectorized routing. Configuration alone is not evidence of actual compiled execution.

AggregateState defines local update, merge, finalize and state inspection; AggregateFunction supplies its state factory/type and merge capability. WindowFunction defines local frame evaluation. The registry exposes contracts for these families, but scalar binding rejects them before execution. Aggregate and window queries use the existing builtin implementations. The registered contracts describe local evaluation and do not provide distributed execution.

## Module organization

The crate root only declares modules and reexports the public API. Function contracts and registration are grouped under function/. FunctionDescriptor and semantic enums live in function/descriptor.rs; ScalarFunction, AggregateFunction/AggregateState and WindowFunction live in function/scalar.rs, function/aggregate.rs and function/window.rs. Identity, registration leases and immutable views live in function/registry.rs. Function-specific scalar and window module names are scoped to function/. Existing brew_expr root paths remain available. In brew-functions-scalar, scalar.rs owns the batch trait adapter and factory, signature.rs owns numeric signature rules, execution.rs owns arithmetic specializations, and math/pgmath/bits/bitstring/codec/pgcodec/hashing own their computations. registration.rs assembles the set; abs.rs retains boundary tests. No function definitions are placed in lib.rs.

## Verification

[Registry unit tests](../../crates/brew-expr/src/function/registry.rs) exercise identity, immutable views, alias conflicts and overload selection. [Public API integration tests](../../crates/brew/tests/function_registry.rs) cover user scalar registration, selected implementation leases, cache versioning and concurrent registration, NULL/error behavior, ordinary and Prepared execution, compiled admission and batch-only fallback.

[Performance evidence](perf/189-function-registry.md) records the measured overloads, actual plans, benchmark conditions, per-query comparisons and diagnostic limitations.
