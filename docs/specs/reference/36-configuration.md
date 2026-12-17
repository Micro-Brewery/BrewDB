# Configuration scopes and registration

A `Runtime` owns an immutable registry and a set of global values. Several databases in a server or an embedding can share that runtime. Each database owns its open-time values and subsequent database changes. A connection owns session overrides, and one invocation of `query_with` owns query overrides.

## Resolution

For every registered key, the first explicit value in this table wins. The rule is the same for numbers, booleans, enums and text.

| Priority | Input | Lifetime |
| --- | --- | --- |
| 1 | `QueryConfig` | One statement, including error paths |
| 2 | `SessionConfig` and connection-local SQL changes | One connection |
| 3 | Database SQL changes | Until reset or database close |
| 4 | `DatabaseConfig` | From database open to close |
| 5 | `GlobalConfig` | One runtime |
| 6 | Registered default | One registry |

Database changes and open-time values both have `Scope::Database`. A reset removes the mutable override. The next statement sees the latest inherited value, including any change made while the override was active. A failed write preserves the previous value. Keys accept only the scopes declared by their owners. Aliases address the same slot as the canonical name.

`Database::config_snapshot` and `Connection::config_snapshot` return stable snapshots. `get` accepts a typed `ConfigKey<T>`, `text` returns the display value, and `explain` reports the registered default, explicit inputs in resolution order from lowest to highest, and the winning source and value. The source is absent when the registered default wins.

## Embedding and SQL

```rust
use brew::{DatabaseConfig, GlobalConfig, QueryConfig, Runtime, SessionConfig};

let runtime = Runtime::new(GlobalConfig::new().with_setting("threads", 4))?;
let db = runtime.open(":memory:", DatabaseConfig::new().with_setting("threads", 2))?;
let connection = db.connect_with(SessionConfig::new().with_setting("threads", 3))?;
let result = connection.query_with(
    "select current_setting('threads')",
    QueryConfig::new().with_setting("worker_threads", 1),
)?;
assert_eq!(result.value_at(0, 0).to_string(), "1");
assert_eq!(connection.config_snapshot().text("threads")?, "3");
```

The existing `Config` builder and standalone database constructors remain available. The server initializes one runtime from `brew_server::Config::global` and uses it for every database opened by OID. In DuckDB SQL, `SET GLOBAL` and `RESET GLOBAL` target the current database. Each registered key declares its SQL write scope. A bare `SET` follows that declaration. DuckDB compatibility can restrict the SQL spellings further than the Rust API. For example, `SessionConfig` accepts `threads` while `SET SESSION threads` is rejected. `PRAGMA` changes use the same writer as `SET`. SQL variables created through `SET VARIABLE` retain their dynamic types in the connection snapshot. Their names do not create registry entries. PostgreSQL GUC handling stays in the protocol session. Clustering declarations describe catalog objects and remain in the catalog.

### Search paths and name resolution

`schema` and `search_path` are paired session or query settings. `SET`, `USE`, `SessionConfig` and `QueryConfig` validate names against the visible catalog and the previous path. A failed change preserves both values. Resetting either removes both overrides. The configuration layer owns the parsed `SearchPath`. Statements that inherit this value share its entries and revision.

The session owns the effective search path. Each `Catalog` name resolution method takes the path explicitly. Queries, DDL, prepared statements, direct point operations, system tables and bulk loads all use this namespace. A table lookup checks temporary tables first. A regular `CREATE TABLE` skips them. A drop of the active schema sends the connection back to `main` in that database. Detaching a database removes its entries. Affected connections check for these changes against their own transaction view at statement entry.

A path change leaves the catalog address, generation and shape unchanged. Name resolution takes no private copy of the catalog and never installs a path on shared metadata. Cached point reads and writes use the catalog shape and path revision. Direct inserts check the catalog generation and path revision. Prepared plans also check the settings revision.

`with_catalog` and `with_catalog_mut` expose metadata. Use `SET schema`, `SET search_path` or `USE` to change a connection's namespace. Standalone callers pass `&SearchPath::EMPTY` for the default namespace. SQL callers pass `SearchPath::of(session)` to methods such as `catalog.resolve(path, parts)`. A lookup by `QualifiedName` needs no search path.

### Statement snapshots

Each statement captures its settings at entry. A script refreshes them between statements. Prepared executions use the current connection state. Query-specific overrides bypass cached plans and never replace the plans kept by the connection.

## Registration

`brew_common::config` supplies registry construction, typed keys, literal conversions, sparse layers and snapshots. A module defines its settings and registers each key with its allowed scopes, aliases, typed default, parser and display function. The builder rejects case-insensitive name and alias conflicts. `Runtime::with_registry` accepts additional registrations before the registry is frozen. Layers belong to the registry that created them.

Extensions use the same validation, aliases and scope resolution as the built-in settings. `current_setting` returns the registered scalar value for supported primitive types and the rendered text for other types. `SHOW` accepts aliases. `duckdb_settings()` lists the canonical extension name with its effective value, type and scope.

| Owner | Examples |
| --- | --- |
| `brew-catalog` | Parsed search path, validation and name resolution |
| `brew-pipeline` | Worker count and thread cap |
| `brew-storage` | Commit sync, visibility, lock timeout and graph links |
| `brew-logical-planner` | Optimizer rules, disabled passes, collation and graph sizes |
| `brew-exec-compiled` | Compiler tier, switching and morsel size |
| `brew-parser` | Installed dialect selection |
| `brew-functions` | DuckDB settings, SQL validation and session projection |
| `brew-engine` | Database open options, memory, engine selection, seams and runtime assembly |

## Resource boundaries

`threads` and `memory_limit` can be overridden in either direction. The aliases are `worker_threads` and `max_memory`. Optional runtime-only keys impose separate constraints after resolution.

- `thread_cap` bounds the requested degree of parallelism of each statement. Databases have independent worker pools. There is no server-wide worker quota.
- `memory_cap` bounds the sum of accounted reservations across databases sharing the runtime. A statement with its own memory limit still charges the database counters and the shared runtime budget. This accounting covers reservations made through `Memory` and excludes untracked allocations.

Budget owners use `MemoryControl`. The `Memory` handle exposed by `Database::memory` allows inspection and reservation. Use `SET memory_limit` to change the database limit. An explicit session or query limit applies to reservations made through that statement’s handle. Reservations using the database default follow live changes to the database limit.

COPY, bulk loads, transaction work and checkpoint maintenance take their resource settings from the bound statement. An Appender binds the connection snapshot when it opens, so target resolution, default expressions and flushes use the same settings. Recovery uses database settings. Internal databases used for replay and mirrors share the runtime registry and memory account.

Snapshots report requested values. The database resource configuration and query metrics reflect the applied caps. Database opening options `read_only`, `parquet_mirror`, `mirror_rows`, `yielding` and `query_timeout` are fixed when the database opens. `query_timeout` accepts milliseconds or `none`.
