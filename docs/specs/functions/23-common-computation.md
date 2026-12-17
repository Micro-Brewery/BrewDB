# Shared function computation

[brew-expr](../../../crates/brew-expr/src/lib.rs) owns evaluation, predicates and typed function contracts. [brew-functions](../../../crates/brew-functions/src/lib.rs) supplies the builtins and their common algorithms. A prepared expression retains its selected function and its bound input layout.

The [layer rules](../../../xtask/layers.toml) place `brew-expr` at rank 2 and `brew-functions` at rank 3. The latter depends on expression contracts and composes its families through [registration](22-function-registry.md).

| Module | Shared responsibility |
| --- | --- |
| cast | Batch and value conversions, including explicit session time zone and PostgreSQL input/output settings |
| [predicate](../../../crates/brew-expr/src/predicate/mod.rs) in `brew-expr` | Value ordering, three-valued predicates, dictionary/rank and mask selection paths |
| [membership](../../../crates/brew-expr/src/predicate/membership.rs) in `brew-expr` | Prepared literal sets and their batch and selection operations |
| [prepare](../../../crates/brew-expr/src/predicate/prepare.rs) and [peel](../../../crates/brew-expr/src/predicate/peel.rs) in `brew-expr` | Held comparison literals and dictionary lookup/memo state |
| sort_key | Typed sort/index bytes and the scalar payload shared with top-k |
| arithmetic, interval | Shared overflow diagnostics and interval field arithmetic/scaling |
| formatting | Floating digit generation and rendering shared by scalar formatting and aggregate diagnostics |
| json, variant | Parsing, serialization and typed conversion shared by casts and function families |
| map, temporal, nested_text | Map key validation, calendar bounds and nested text reading |

Unqualified modules in the table live under [brew_functions::common](../../../crates/brew-functions/src/common/mod.rs). Numeric conversion and vector shape operations live in [number](../../../crates/brew-expr/src/number.rs) and [shape](../../../crates/brew-expr/src/shape.rs) in `brew-expr`.

`Held` belongs to a comparison node and retains its literal column and dictionary memo across chunks. It does not own a registry. `Recipe` and its LIKE/regular-expression preparation remain with the scalar implementations that use them. Top-k's aggregate state and typed column readers remain with the aggregate implementation; they call shared byte encoding.

JSON functions implement their paths, edits and schema operations over the shared document representation through a private, statically dispatched extension trait. JSON and VARIANT function names remain in their family. SQL sort-key adapters parse modifier text and binder-supplied argument lists in their function implementation. Common exposes typed encoding with explicit ordering; it does not interpret those SQL calling conventions. None of these paths adds a trait object or a per-row registry lookup.

The [execution input](../../../crates/brew-expr/src/executor/calls.rs) obtains concrete operations through a function provider. Binding and CSV conversion can call shared conversions directly. Existing encoded, dictionary, constant, validity, selection and borrowed-column paths are retained. Values are not flattened merely to cross a crate boundary. Time zone, NULL, NaN, decimal and integer range rules and conversion error timing remain those of the existing algorithms.

[brew_expr::fallback](../../../crates/brew-expr/src/fallback.rs) owns the single production counter table, using the existing process-wide atomics. Local unit tests use thread-local tables. Dependent function unit tests enable `test-counters` only through their dev dependency to preserve that isolation across the crate boundary. Default release builds do not enable the feature. The public embedding diagnostics continue to expose the same report and reset operations.

Callers use the owning module directly. For example, `scalar::dispatch` evaluates scalar calls, `scalar::prepare` prepares literals, `common::hash` hashes values and `window::pg_range` handles PostgreSQL range frames.

The batch module owns validity-aware output construction and null-slot clearing shared by function implementations. The form module exports the existing static binary form-pairing macro. Numeric SQL adapters and their typed arithmetic loops live in `brew_functions::scalar`; these shared helpers carry no SQL registration or function identity.

Aggregate implementations use the common interval and floating rendering algorithms directly. SQL printf/format parsing, definitions and registration remain in the scalar family; common contains no SQL name dispatch. [Aggregate ownership](27-aggregate-functions.md) specifies the migrated native state boundary.
