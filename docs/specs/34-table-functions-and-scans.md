# Table functions and scans

## Registration and binding

A table function resolves a call to a relation. A table storage implementation describes access to a relation. A scanner owns one execution of a read. These lifetimes allow a prepared statement to keep a binding while each execution opens fresh cursors.

The expression library owns `brew_expr::function::FunctionId` and allocates identities across all function families. Embedding extensions can continue to use `brew::functions::FunctionId`. Only the expression arena needs a string execution key.

The database publishes one immutable `FunctionView` for every statement. Its table namespace and expression namespace can contain the same name. Both share the plan-cache version. Names and aliases are checked before publication. A failed registration leaves the version and the old snapshot intact. Use the identity returned by `Database::register_table_function` within the registry that produced it. The canonical name and its aliases share that identity. A new version invalidates reused bindings. The SQL catalog and binder read the same declarations.

`TableFunctionView` uses the same typed registrations and implicit cast costs as expression functions. The selected registration carries its implementation through binding. SQL declarations can also require session services or special binding rules. Replacement scans resolve their target in the same snapshot. A physical operator never looks up a function by the name printed in EXPLAIN.

Each implementation owns its SQL declaration. Series and lateral expansion operators live in `brew-functions/src/table/`. File declarations, aliases, option validation and metadata schemas live in `brew-storage-file/src/functions/`. System tables pair a schema with a row producer in `brew-system-tables`. A bound plan retains the selected system implementation and passes it to the provider at execution. A direct provider call can still ask for a table by name.

The planner installs `query`, `query_table`, `test_all_types` and `test_vector_types` as relation macros in the same namespace. They expand in the caller's scope during binding. The registration prevents an extension from publishing an unreachable alias. These macros have no scan state.

The plan records execution requirements such as an inclusive endpoint, recursive JSON traversal or row fetch support. Optimizers can use these properties for any reader that implements them. `Plan::parse_with_table_functions` restores a printed plan using the caller's snapshot. Plain `Plan::parse` can inspect plan structure without installing external storage.

For a value-dependent schema, the binder requires arguments it can evaluate and calls the function's binding API. An extension with a fixed output schema may implement `signature` to select argument types and fields. The binder inserts casts for positional and named arguments. Deferred calls evaluate the arguments once per execution and check the instantiated schema against the declared fields before scanning. Named values follow positional values in deterministic key order.

## File functions and COPY

The embedding facade registers the readers from `brew-storage-file` in the instance's `FunctionRegistry`. A function may publish format keys alongside its SQL name and aliases. Both indexes point to one `FunctionId`. A conflict in either index rejects the entire registration. JSON variants retain distinct SQL names while the default reader owns the format keys. The engine receives the assembled registry. A private database building a Parquet mirror inherits the caller's table function snapshot.

| SQL source or destination | Binding |
| --- | --- |
| Explicit reader or alias | Resolve the SQL declaration and call `bind_read`. |
| File path | Try the replacement hooks, then resolve the extension in the statement's format index. |
| `COPY FROM` | Resolve the explicit or inferred format and pass the target fields to `bind_read`. Insert still owns conversion, constraints and transaction handling. |
| `COPY TO` | Pass the path, query fields, ordered options and session context to `bind_write`. The default implementation rejects writes. |

Bindings are immutable. Planning and EXPLAIN never create or truncate output. Once the input query succeeds, the engine opens an independent writer and appends chunks. The engine still materializes the query input. On failure or cancellation it aborts the writer. A consuming finish owns its cleanup. `finish_with_result` returns the row count and optional file details for `RETURN_FILES` and `RETURN_STATS`. Existing writers can implement `finish` alone.

The file writer owns partitioning, rotation and publication. By default a single file is staged and renamed after the encoder closes. An explicit `USE_TMP_FILE false` requests direct writes. Multi-file output publishes one file at a time. A later error can leave earlier published files in place.

## Logical planning

`logical::TableScan` represents a catalog scan or an independent table function. A table index identifies a scan occurrence. Two occurrences can share immutable storage and have different requests. Plan cloning must isolate subsequent request edits. Correlated expansion remains a streaming operation over input rows. The plan reader accepts the old `Get` spelling for catalog scans. Printed plans do not serialize extension objects. Use `Plan::parse_with_table_functions` with the database's table snapshot and session time zone to execute a printed file plan. The reader restores the settled options, projected fields and expanded paths. Plain `Plan::parse` remains available for inspecting the text alone.

The logical optimizer owns static negotiation. It moves filters to their legal inputs, then negotiates simple comparisons before join ordering. Shared producers and volatile conditions require conservative handling. A bound storage implementation classifies each eligible comparison.

| Response | Request | SQL filter |
| --- | --- | --- |
| Exact | Include the test | Remove only the proven conjunct |
| Inexact | Include the test for pruning | Retain the conjunct |
| Unsupported | Omit the test | Retain the conjunct |

An exact comparison must implement SQL semantics including NULL handling. Previous exact cardinality proofs no longer apply after filtering. Catalog access is resolved against the execution snapshot, so a catalog request retains its SQL predicate for fusion or residual evaluation. A prepared plan refreshes catalog information when reused.

Column pruning records original column positions in output order. Retained filters and row identity can require additional input columns. In `ScanRequest`, an empty column list means all columns unless `count_only` requests row counts without payload. A scanner without projection support may return the full schema for projection by the adapter. A safe direct LIMIT can supply a checked sum of count and offset to a source with limit support. The SQL limit still determines the result. A residual predicate must be evaluated before truncating its input.

## Execution and formats

The physical planner chooses output layout, predicate fusion, pruning and execution capabilities. `TableScanSource` carries a catalog reference, a bound relation, a sequence, session metadata or a scanner supplied by a standalone pipeline caller. The runtime opens bound storage after execution admission. Ordinary planning and EXPLAIN do not consume scan cursors. Schema inference can read file metadata and samples.

`TableStorage::create_scanner` and `create_writer` are the read and write entry points. `TableFunctionStorage` adapts an extension to a read-only relation. `TableScanner::prepare` receives execution hints. Workers use local cursors and propagate cancellation and scan errors. Cask retains its specialized reads, runtime pruning and late materialization. Integer series can generate a range of rows directly. Lateral series retain their position across vector boundaries. Each batch gathers the parent columns by row position and appends the series values and optional ordinals as signed 64-bit columns. Ordinality restarts for each parent.

File readers share format declarations, argument handling and file binding. `FileBinding::prepare` discovers files and virtual columns. `finish` resolves fields and statistics and constructs the file relation. SQL binding also handles path replacement, catalog names, aliases and applicable Cask mirrors. The optional `FileAccess` interface supplies partition scheduling, row numbers and late reads. The optimizer and executor do not downcast to a concrete file relation. `brew-formats` shares decoder and partition work between SQL storage and standalone readers. CSV, JSON and Parquet decoding stays in the format implementations. File contents and Parquet metadata functions can avoid fetching unrequested payloads. Session metadata is evaluated with the executing statement's services.

## Storage snapshots and row visibility

A relation supplies a `TableStorage`. Its `create_scanner` method captures the visible rows at execution time. The optional `row_access` method exposes a projected read by chunk or ordinal for consumers that can use it. The optimizer must retain a fallback when a summary or a lookup is unavailable. The backend name is diagnostic information.

The Cask backend owns `CaskTable` and the transitions between in-memory chunks, a persisted reader, an appended tail and a masked snapshot. A masked snapshot may also have a tail. A scan reads the retained rows in each base chunk, applies replacements and reads appended chunks last. A scan that has already opened retains its original view.

A committed reader can supply stable ordinals, dictionary counts and exact aggregates only when it covers the entire visible relation. An append invalidates a base distinct count. Additive statistics such as null counts may still combine both portions. After deletes or updates, the backend can decline a summary and let execution read the rows. Reusing bytes at checkpoint time has a separate condition. A snapshot whose file already records the current deletions can be reused even when base ordinals would give a wrong answer.

`ColumnarSnapshot` describes the committed base. Its read, pruning, aggregate, statistics, index, relationship and projection contracts are independent of the mutable row state. `TableStorage` implementations that only support scanning do not implement those contracts.

## Migration and tests

Embedding extensions import `TableFunction`, `ReplacementScan`, `TableFunctionView` and related contracts from `brew::functions`. Internal callers use `brew_functions::table` for contracts, bindings and scans. Register extensions with `Database::register_table_function`. System table providers receive a read-only `TableFunctionMetadata` view of the statement snapshot. The unused `SystemTableProvider::table_function` hook has been removed.

Implement `create_scanner` on both `TableStorage` and `TableFunction`. Storage engines receive the transaction snapshot. Table functions receive their bind data. Both take a `ScanRequest` and return a `TableScanner` whose local cursors report `ScanStatus`. Import these types from `brew_storage::table_scanner` or, for embedding extensions, `brew::functions`.

Use `brew::cask` for section inspection. The old public module path forwards to it. Registration returns a result and callers must handle conflicts. Logical visitors implement `visit_table_scan`.

The integration suites in `crates/brew/tests` cover registration, replacement, prepared parameters, request negotiation, cancellation and file access in `table_declarations.rs`, `table_function_registration.rs`, `custom_table_function.rs`, `custom_storage.rs`, `prepared.rs`, `lateral.rs` and `parquet.rs`. The logical planner also checks plan parsing and rewrites.
