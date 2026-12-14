# Function contracts and registration

The engine owns an instance function registry. Binding selects a versioned implementation once, and expression evaluation, preparation, optimization and compiled lowering retain that selection.

## Ownership and dependencies

`brew-expr` owns function identity, signatures, semantic descriptors, scalar/aggregate/window execution contracts and selected implementations. Its dependencies are `brew-common` and `brew-vector`. Public function contracts are under `brew_expr::function`; bound expressions and their arena live in `brew_expr::bound`. The crate root declares both modules and reexports bound expression access. It does not import a concrete function family, binder, plan, physical backend or engine.

`brew-functions-common` contains shared computation without SQL name registration. `brew-functions-scalar` registers numeric, text, temporal, JSON and scoped service families. `brew-functions-nested` registers native collection/VARIANT and PostgreSQL array definitions. `brew-functions-aggregate` registers aggregate definitions and owns native inline states, batch loops and export/combine/finalize computation. `brew-functions-window` registers dedicated window definitions and owns ranking, row selection, shifts and interpolation; sorting and frame scheduling stay in the backend. Engine composes shared textual overloads and supplies the aggregate capability before publishing the registry. Engine creates and owns an instance registry, installs this default set, and accepts user scalar implementations through `Database::register_scalar`. The embedding crate reexports the public contracts and Vector under `brew::functions`.

The registered builtin families supply their rule enums, polymorphic signatures, aliases, error candidates and computation through expr's shared FunctionDefinition and rule interfaces. [Shared function contracts](30-function-contracts.md) specify declarations, inference facts and phase-specific arguments. [Scalar numeric functions](24-scalar-numeric-functions.md) and [text, temporal, JSON and scoped scalars](25-scalar-context-functions.md) specify their boundaries. [Nested-type functions](26-nested-functions.md) specify collection ownership, higher-order batches and explicit array resources. Unmigrated families retain existing signatures and kernels.

## Registration and resolution

A FunctionDescriptor contains its canonical display name, aliases, fixed argument and return types, execution family, implementation version, volatility, NULL and error behavior, side effects, and parallel/retry properties, plus inferred expression result nullability. Exact extension registration resolves fixed signatures. ScalarFunctionFactory supports family-owned overload resolution and specialization of a final Signature into a ScalarFunctionBinding. This binding contains the descriptor and its ScalarFunction implementation. The implementation package owns the shape rules; the registry does not import SQL family code or planner types. Query-specific Recipe state belongs to scalar implementations and is selected through ScalarFunction.prepare.

Registration validates every canonical/alias conflict before publishing one new version. Matching is ASCII case insensitive. Duplicate spellings, empty names and the reserved execution-token prefix are rejected. Engine also asks the binder's resolver whether a spelling belongs to an intrinsic, builtin, PostgreSQL procedure or existing catalog macro. A rejected alias cannot partially install its canonical name.

FunctionRegistry provides typed scalar, aggregate, window and table registration. Registry<T> is the reusable higher-layer facility. A FunctionView is read only and retains the exact state at its captured version. Exact argument types win; otherwise the resolver chooses the lowest existing implicit cast cost. Equal costs are an ambiguity error. Binder inserts the selected argument casts once. For migrated builtins it uses resolve_exact to keep extension overload selection separate, completes existing dialect, unknown-type and literal-dependent return rules, then asks bind_scoped_scalar for the final signature and explicit binding services; pure specializations use bind_scalar and its signature cache. Factories cache typed leases during binding; result-nullability refinements receive distinct cached leases, while equivalent aliases share them. Rich extension inference receives FunctionBindArgs with types, known literals and expression nullability. Exact overloads retain their priority and avoid unnecessary literal reads. Neither evaluator consults these caches while processing rows.

Each successful registration receives a process-unique FunctionId. Registration exposes read-only identity, version, descriptor and implementation accessors. The identifier is not derived from SQL spelling and is not a persistent wire identifier. Different registries cannot reuse it for different implementations. Registration and version counters reject exhaustion.

## Plans, preparation and caches

The existing Expr/Plan arena, expression references and parallel type arrays remain authoritative. Registered calls reuse Expr::Function with an arena-local opaque execution token. Trusted builtin lowering tags retain their existing semantic spelling through Plan::string, so arithmetic optimization and rendering continue to recognize them; the opaque token and selected implementation remain separate. ExprArena owns the token-to-selected-registration lease association and Plan composes that arena; it does not consult a process-global implementation map. Canonical names remain available through the descriptor for plans and diagnostics. Textual plan display does not serialize implementation leases.

Plan clone and optimizer expression reconstruction retain the selected identity and Arc implementation. The binding environment's registry version is recorded before expression construction, including expressions subsequently folded to constants. Scalar binding checks both the declared and actual implementation family.

BindingContext borrows the original Parameters and carries one immutable function view. Ordinary statements, nested binders, named EXECUTE and Prepared use this environment without copying parameter values merely to attach registration. Parameters::new remains a const, allocation-free constructor.

New registrations advance the existing description/settings stamp. Simple and Kept caches also compare the plan's actual captured registry version, so an old overload bound during concurrent registration cannot be cached as a new selection. Already bound plans retain their original implementation; new binding uses a new view. The registry exposes no replacement or removal operation.

## Scoped binding and preparation

ScalarBindContext borrows the existing Session and an optional selected sequence Counter. It retains no engine, catalog or AST. FunctionView.bind_scoped_scalar returns a fresh implementation lease for captured mutable services and does not put them in the signature-only factory cache. Existing Session/catalog validation keeps prepared bindings current. Pure UTC specializations retain type-cache reuse.

ScalarFunction.prepare consumes ScalarPrepareArgs with the final signature, literal values and return field once per vector evaluator and may return query-local state. Registration::prepared keeps its identity, descriptor and version while checking that preparation preserves compiled admission capabilities. An invalid regex remains deferred until evaluation reaches its rows. A call with no prepared state retains its original implementation. Compiled builtin tags continue to select the existing lowering/helper paths for pure calls.

## Evaluation and errors

ScalarFunction.evaluate consumes ScalarFunctionArgs with borrowed vectors, explicit logical rows, a borrowed bound return field and optional lazy diagnostics. The shared boundary verifies argument types/lengths and result type/length. Strict NULL calls normally gather only live inputs; NO_ROW selection restores their results without materializing an output Vec<Value>. All-NULL inputs bypass the callback. A native implementation may explicitly promise to enforce strict NULL handling itself.

The default abs implementation uses native signed integer buffers and existing validity/selection/dictionary access, plus a constant fast path. Its generic operations specialize with the concrete implementation; successful native rows do not build Value objects or make per-row trait calls. The value fallback remains for representations without the native run. Overflow text, error class, PostgreSQL SQLSTATE/message and masked-input behavior match the existing overloads.

The shared evaluator in expr uses ExprAccess and the builtin computation provider in brew-functions; binder retains PostgreSQL relational planning-error checks. Optimizer depends on binder only for test SQL construction. Only immutable, effect-free Foldable calls are eligible for common constant evaluation. ExecutionOnly calls remain at execution; existing binder-versus-optimizer rules still decide whether a failed fold is raised or abandoned. Stable/volatile registrations are not treated as immutable by folding and optimizer analysis. Execution diagnostics render descriptor display names, never the opaque execution token.

Exact extension registration and the signature-only factory cache continue to reject side_effects=true, parallel_safe=false and retry_safe=false. Service factories use explicit scoped binding, retain the selected resource and publish their actual effect/volatility/retry properties. Effectful scoped implementations cannot advertise compiled vcall or builtin lowering. Generic scheduling and retry-policy unification remain with their later stages; these descriptors do not add distributed execution.

## Backend support

ScalarFunctionArgs carries optional lazy error text through Written. Registration::evaluate_written retains the convenient diagnostic entry point; scalar implementations use the typed evaluate callback. Builtin arithmetic requests the text only on an error. The ordinary expression evaluator uses the Plan's selected implementation. Vector Prepared captures its direct implementation lease at construction and calls it once per batch; execution performs no SQL name resolution or registry lookup.

Compiled lowering carries a dedicated Registered physical expression containing the same lease. Migrated builtin overloads keep the existing intrinsic lowering or vcall helper for their implementation tag. User scalars explicitly opt in to the existing single-row vcall ABI; its runtime factory captures the implementation lease and invokes that exact callback. Batch-only functions are refused during admission and run through vector execution, without restarting an already executed query.

Unparameterized Prepared statements can use this compiled path. Parameterized Prepared statements use vectorized routing. Configuration alone is not evidence of actual compiled execution.

AggregateFunctionFactory binds final SQL types and typed AggregateOptions, including ordering and state export, to one descriptor and AggregateFunction. Its real AggregateState supports batch update, checked merge, finalize and inspection. Grouped SQL calls and ordinary aggregates inside OVER retain the selected lease; native backends use the trusted aggregate lowering and preserve their inline Accumulator and batch loops. Arbitrary external aggregate executor admission remains separate; registration alone does not grant builtin lowering. WindowFunctionFactory binds dedicated window signatures and retains WindowFunction implementations. WindowContext supplies caller-selected row/frame/peer positions; WindowFunctionArgs and WindowPartitionArgs associate those calls with logical rows and a bound return field. Partition-wide fill is evaluated once. Native calls lower the retained builtin to typed computation without per-row registry access, while sorting and frame scheduling stay in the backend. Arbitrary window extension execution remains separate. These are local contracts, with no distributed executor.

## Module organization

The expression arena retains `BoundFunction` handles from `brew-expr/src/function/bound.rs`. The expression crate owns the execution arguments, semantic descriptors and constant evaluation under `src/function/`.

`brew-functions/src/registry/` owns declarations, factories, overload resolution, registration and immutable views. Each family supplies its definitions and registration code. A prepared executor can keep using the selected implementation after the registry changes.

## Verification

[Registry unit tests](../../crates/brew-functions/src/registry/overload.rs) exercise identity, immutable views, alias conflicts and overload selection. [Public API integration tests](../../crates/brew/tests/function_registry.rs) cover user scalar registration, selected implementation leases, cache versioning and concurrent registration, NULL/error behavior, ordinary and Prepared execution, compiled admission and batch-only fallback.

[Registry performance evidence](perf/189-function-registry.md) records the original measured overloads and actual plans. [Scalar context migration measurements](perf/192-scalar-context.md) record the full default/compiled comparison, survivor-filter regression and repair, source/binary identities and diagnostic limitations.

[Aggregate ownership](27-aggregate-functions.md) specifies native state and signature boundaries. [Aggregate migration evidence](perf/194-aggregate-functions.md) records the full local gate and benchmark comparison.

[Dedicated window ownership](28-window-functions.md) specifies function computation, retained leases and existing backend fallback. [Window migration evidence](perf/195-window-functions.md) records the complete local gate, standard and dedicated benchmarks, native loop repairs and remaining performance residuals.

[Shared definition and call contracts](30-function-contracts.md) describe the current interfaces. [R11 verification and performance](perf/197-function-contracts.md) record the final measured implementation and local gate.
