# Nested-type functions

brew-functions-nested owns the definitions, overload templates, semantic descriptors and batch computation for native List, Array, Map, Struct, Union, VARIANT and PostgreSQL arrays. Its dependencies are brew-expr, brew-common, brew-vector, brew-pgtypes and brew-functions-common. It has no dependency on engine, catalog, planner, kernels or another implementation family.

## Contracts and assembly

brew-expr/src/lib.rs declares bound expressions and the function module. Consumers import contracts through brew_expr::function; the crate root does not reexport function types or traits. Scalar, aggregate, window and higher-order batch contracts live in separate files under src/function/.

A ScalarFunctionFactory selects the final Signature, FunctionDescriptor and ScalarFunction together. The implementation is retained by the existing function lease and prepared executors. Definitions backed by type-only templates validate the final Signature; the binder supplies literal-dependent field names, constant field positions, aggregate names and lambda body types. signature.rs owns the migrated list/array/VARIANT rules and diagnostic metadata; map_signature.rs owns pure map templates and result types. The legacy signature facade reads these definitions instead of maintaining another copy.

Engine assembles scalar and nested definitions in functions.rs. It supplies text factories for the shared length, contains, repeat and || overloads. Their concrete implementation is selected before execution, and aliases retain the selected identity. Function evaluation does not consult the registry in a row loop. The embedding function API remains under brew::functions.

## Native batches

The existing list entries/child loops, typed folds, struct children, validity handling, gathers, constant batches and counted value fallbacks retain their behavior. Compatibility calls forward to the same nested computation. Existing native specializations run before a fallback, and fallback instrumentation remains in brew-functions-common. Compiled implementations retain the original trusted lowering tags and existing vcall capabilities; backend admission stays with the current planner/engine paths.

Map lookups still insert casts in the binder, including the existing asymmetric string-key refusal and error stage. Struct/union constructors and extraction retain literal-dependent naming and position selection there, then attach the selected implementation. ROW recognition reads the lease's canonical function name rather than its arena identity token. Quantified collection folds also capture their implementation.

## Collection aggregates and lambdas

list_aggr owns the collection definition in nested and receives a narrow ListAggregate capability during instance assembly. The provider owns aggregate state, update_runs/update_scattered and finalization. One capability call processes a batch; it does not introduce virtual dispatch per child element. The capability contract lives in brew-expr/function/list_aggregate.rs. Engine supplies the brew-functions-aggregate provider; nested depends on the shared contract and has no implementation dependency on aggregate.

LambdaFunction receives typed argument vectors, an input Chunk and a prepared body callback. Nested owns transform/filter batching, child gathering, element positions, reduction order and invocation semantics. brew-exec retains body/schema preparation and capture bindings; binder retains SQL syntax, parameter types and error placement. Canonical higher-order names and aliases live with nested computation. This contract does not add a user-defined higher-order function registry; common bound-expression and semantic catalog consolidation remains separate work.

## PostgreSQL array resources

Pure PostgreSQL array procedures retain their signature cache, pinned source properties and original NULL/value behavior. Shuffle/sample use bind_scoped_scalar to capture the connection-owned Generator. Its independent unseeded stream retains the PCG and modulo-draw algorithms and is unaffected by setseed; separate owners do not advance each other's streams. Captures never enter a signature-only cache.

Random array callbacks retain the existing single evaluation for a constant batch. They declare volatile/effect/retry properties and refuse compiled vcall and trusted builtin lowering, so admission chooses the vector path before effects. Error ordering, strictness and the existing multidimensional-array refusal are preserved.

## Related owners

JSON document functions remain in the scalar JSON modules. VARCHAR or JSON inputs are parsed as JSON documents; to_json/from_json are serialization and conversion even when a native collection participates. Native VARIANT operations belong to nested. JSON table expansion remains a table-function responsibility.

Scalar/table range and generate_series share a separate temporary series module with the existing calendar-step capability. Their generator ownership moves with table functions, independently of collection operators. Dedicated window migration, common expression semantics and final removal of compatibility packages retain their scheduled stages. This change adds no distributed executor, runtime container or session crate.

## Verification

Runtime a8d2f84c054a6c8ff87291f22578c02945772f92 passed the complete cargo xtask ci --full gate: 7,754 tests, zero failures and the original 3 ignored cases. Rust 1.88 MSRV, documentation and external corpus 7/7 ran. Recorded compiler/process evidence verifies all 1,932 tracked exported source files, candidate library and shell, opt-level=2, debug assertions and parser debug=1 in the corpus. Tests cover retained leases and aliases, incorrect final signatures, random stream isolation and capture lifetime, compiled admission, shared overloads, prepared ROW typing and collection/lambda operations across a batch boundary.

The [measurement record](perf/193-nested-functions.md) retains complete default and compiled/direct ClickBench 43-query and TPC-H SF10 22-query comparisons, per-query median/IQR, positive differences, source/binary identities and validation limits. Remote CI is user-waived and unverified.

Nested declarations use expr's shared FunctionDefinition and Arity with their own Shape rule. [Shared function contracts](30-function-contracts.md) specify current inference, registration and borrowed batch arguments.
