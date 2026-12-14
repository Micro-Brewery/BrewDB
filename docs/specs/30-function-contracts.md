# Shared function definitions, calls and expression semantics

## Definitions and typing

`brew-functions/src/registry/declaration.rs` owns `FunctionDefinition<R>`, `Arity`, and declaration/signature rule interfaces. Numeric, text/temporal/JSON, nested, aggregate and window declarations all use that representation. The implementation family owns its rule enum and type algorithms. The same declaration supplies accepted argument counts, catalog type vocabulary, function properties and descriptor construction. `FunctionKind` also has one definition in expr; the old SQL facade reexports it.

`Signature` is the final argument and return types after overload selection. It is distinct from an overload declaration. `FunctionBindArgs` supplies types, optional known values, and inferred nullability. An empty fact slice means unknown; `None` means no known literal, while `Some(Value::Null)` is a known SQL NULL. `ResolvedSignature` carries the final types and result nullability. `ReturnField` borrows the selected result type and its expression fact. `Nullability::Never`, `Nullable`, and `Unknown` describe expressions, independently of `Field.not_null`, which describes DDL.

Factories can refine their return field from those facts. The real SQL binder supplies literal and nullability facts to extension factories before inserting final casts. Exact overloads keep their priority and do not read unrelated literals, preserving prepared parameter read tracking. JSON path-dependent typing lives with the scalar JSON family and is shared by SQL binding and rich registry resolution; a constant wildcard path returns a list in both paths. Catalog-dependent type-name resolution and SQL grammar decisions still belong to the binder.

## Registration and identity

The expr registry owns canonical/alias assembly, conflict validation, versions, immutable views and specialization caches. All three execution families use the same factory storage with a family-specific cache key. Family `registration.rs` modules supply the concrete objects and family composition. Standalone aggregate/window views share fallible cached assembly.

The scalar cache distinguishes result-nullability refinements so two expressions with the same argument/return types cannot overwrite each other's result facts in the arena. Equivalent refinements reached through aliases retain the same specialization identity. Preparing an implementation keeps the selected identity/version and verifies compiled admission capabilities.

Descriptors and catalog rows read properties from the same declarations. A selected descriptor retains signature/session-sensitive refinements such as time-zone dependence. The legacy spelling fallback reads the scalar family's one compatibility property source; binder and optimizer no longer maintain their own lists. Catalog `error` and `currval` rows now report `has_side_effects=false`, matching their actual descriptors; they remain volatile. Window aliases are generated from the window family's alias definitions as well.

## Execution phases

`ScalarPrepareArgs` borrows final types, literals and the result field. Literal preprocessing runs once per executor; invalid literals remain deferred when required by the existing error-stage contract. `ScalarFunctionArgs` borrows existing vectors, states the logical row count explicitly (including zero arguments and empty batches), carries the bound result field, and offers lazy diagnostic rendering. The trait's actual callback uses this object. Registration keeps convenient `evaluate` and `evaluate_written` entry points and checks the existing vector shape/type boundary. No operand metadata vector, decoding or lookup is added per batch.

`AggregateOptions` carries the number of value arguments, typed `StateKey` ordering and state-export selection. It is validated at the registry boundary and is part of the specialization cache key. The native aggregate adapter alone decodes/encodes the old lowering spelling. The existing native accumulator consumes that spelling during state construction and retains its original inline layout and update loops. DISTINCT and FILTER belong to the operator: its update input already reflects those selections. They are not reinterpreted inside the accumulator. State update still accepts borrowed vector slices because its final signature and options were consumed at construction.

Window functions keep their existing frame/peer/rank/null-policy context. `WindowFunctionArgs` adds explicit rows and a borrowed result field for frame evaluation. `WindowPartitionArgs` describes whole-partition calls such as fill without fabricating a row frame. IGNORE NULLS remains in the existing frame context. Native execution and compiled lowering keep their established typed computations.

The compiled single-row vcall ABI and builtin lowering tags are unchanged. The richer scalar object is constructed on the stack at the retained registration boundary. Existing constant, dictionary and selection Vector forms continue through the same kernels. No second scalar/array representation or physical expression tree is introduced.

## Common expression semantics

`brew-expr/src/function/evaluation.rs` evaluates bound expressions through `ExprAccess`; it imports no Plan or concrete builtin library. Its statically dispatched `ConstantSemantics` provider supplies casts, comparisons, conjunctions and unmigrated builtin calls. `brew_functions::kernels::evaluation` provides those builtin computations below Plan. Retained registered calls use their own descriptors and implementation leases.

The binder retains relational traversal and PostgreSQL eager planning-error policy. The optimizer calls the shared value evaluator and may abandon a failed optional fold; binder consumers that require a value still report the error. CASE selection, TRY's caught errors, lambda scope, enum/type-aware calls, time-zone refusal and generated-column deferral keep their existing behavior. The plan adapter's value reads continue to honor prepared parameter tracking.

Volatility traversal also uses `ExprAccess` and the selected descriptor. Binder and optimizer call this shared traversal. Transaction read validation already reuses the ordinary expression evaluator and retained function lease, and therefore uses the same batch contract; it does not acquire a second function interpreter. `brew-optimizer` has no production dependency on `brew-bind`; binder is only a test dependency for SQL test plans.

Concrete QIR lowering and compiler runtime ABI remain compiler responsibilities. Expr still depends only on brew-common and brew-vector. Table/provider lifecycle, distributed execution, and removal of the remaining SQL compatibility facade are outside R11.

## Validation evidence

The full local gate passed 7,777 tests with 3 existing ignored measurements, including Rust 1.88.0 and corpus 7/7. Fresh Cargo artifact evidence identifies the tested library, shell and optimized harness dependencies with debug assertions. Source, exact commands and logs are under `target/r11-function-contracts/`.

[Function contract measurements](perf/197-function-contracts.md) record sequential merge-base/candidate ClickBench 43 and TPC-H SF10 22 comparisons in vectorized and requested compiled/direct modes, including original-prefix controls and per-query residuals. Raw samples and medians/IQRs are under `target/querybrew/r11-function-contracts/`. These are local results; remote CI remains unverified under the user's existing waiver.
