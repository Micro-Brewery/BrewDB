# Shared function computation

The computation modules in `brew_functions::common` own type conversion, comparison, Boolean logic, filter selections, membership and sort-byte encoding. Their inputs are values, vectors, resolved types and explicit conversion settings. The separate [registration and overload modules](22-function-registry.md) in the same directory assemble the function families.

The crate depends on `brew-common`, `brew-vector`, `brew-encoding` and `brew-pgtypes`. Its rank is 3; `brew-expr` remains rank 2 and builtin function implementations sit at rank 4. Registration contracts remain in [function contracts and registration](22-function-registry.md).

| Module | Shared responsibility |
| --- | --- |
| cast | Batch and value conversions, including explicit session time zone and PostgreSQL input/output settings |
| compare, logic, select | Value ordering, three-valued predicates, dictionary/rank and mask selection paths |
| membership | Prepared literal sets and their batch and selection operations |
| prepare, peel | Held comparison literals and dictionary lookup/memo state |
| sort_key | Typed sort/index bytes and the scalar payload shared with top-k |
| arithmetic, interval | Shared overflow diagnostics and interval field arithmetic/scaling |
| formatting | Floating digit generation and rendering shared by scalar formatting and aggregate diagnostics |
| json, variant | Parsing, serialization and typed conversion shared by casts and function families |
| map, temporal, nested_text, number, shape | Map key validation, calendar bounds, nested text reading and common numeric/vector operations |

The crate root only declares modules and reexports public entry points. Checked unary batch helpers live in unary.rs; their existing root paths remain available.

`Held` belongs to a comparison node and retains its literal column and dictionary memo across chunks. It does not own a registry. `Recipe` and its LIKE/regular-expression preparation remain with the scalar implementations that use them. Top-k's aggregate state and typed column readers remain with the aggregate implementation; they call shared byte encoding.

JSON functions implement their paths, edits and schema operations over the shared document representation through a private, statically dispatched extension trait. JSON and VARIANT function names remain in their family. SQL sort-key adapters parse modifier text and binder-supplied argument lists in their function implementation. Common exposes typed encoding with explicit ordering; it does not interpret those SQL calling conventions. None of these paths adds a trait object or a per-row registry lookup.

Vectorized evaluation, filtering, sorting and prepared expressions call common directly, as do binder conversion/folding, CSV conversion and engine access/export conversion. Existing encoded, dictionary, constant, validity, selection and borrowed-column paths are retained. Values are not flattened merely to cross a crate boundary. Time zone, NULL, NaN, decimal and integer range rules and conversion error timing remain those of the existing algorithms.

`fallback` owns the single production counter table, using the existing process-wide atomics. Local unit tests use thread-local tables. Dependent function unit tests enable `test-counters` only through their dev dependency to preserve that isolation across the crate boundary. Default release builds do not enable the feature. The public embedding diagnostics continue to expose the same report and reset operations.

Callers use the owning module directly. For example, `scalar::dispatch` evaluates scalar calls, `scalar::prepare` prepares literals, `common::hash` hashes values and `window::pg_range` handles PostgreSQL range frames.

The batch module owns validity-aware output construction and null-slot clearing shared by function implementations. The form module exports the existing static binary form-pairing macro. Numeric SQL adapters and their typed arithmetic loops live in `brew_functions::scalar`; these shared helpers carry no SQL registration or function identity.

Aggregate implementations use the common interval and floating rendering algorithms directly. SQL printf/format parsing, definitions and registration remain in the scalar family; common contains no SQL name dispatch. [Aggregate ownership](27-aggregate-functions.md) specifies the migrated native state boundary.
