# Package boundaries

The workspace separates the meaning of a query from the way it runs and the way its data is stored. The engine brings these parts together for a connection. The [query lifecycle](04-architecture.md) follows their interactions at runtime.

## 18.1 Responsibilities

| Area | Owns | Depends on |
| --- | --- | --- |
| Client interfaces | Embedding, command line and network protocols | The public database interface and shared types |
| Engine | Connections, statement lifetime, backend selection and result delivery | Planning, execution, transactions and storage |
| Planning | SQL semantics, optimization and a shared physical plan | Catalog, expressions, data representations and storage interfaces |
| Execution | Backend preparation, scheduling and running a plan | The physical plan and shared runtime services |
| Storage and transactions | Data access, visibility, publication and recovery | Shared data representations and I/O |
| Foundations | Types, errors, columnar data and resource accounting | Lower-level primitives |

## 18.2 Dependency rules

The two execution backends consume one physical plan. Neither depends on the other. The engine chooses a backend, so applications can use the same database interface with either execution mode.

Storage providers and format readers remain independent of both backends. The shared data representation lets a storage provider supply batches to either backend. Changes to that representation require coordination across storage and execution.

The [workspace manifest](../../Cargo.toml) defines membership. The [layer rules](../../xtask/layers.toml) constrain dependencies between packages. The [package inventory](reference/package-inventory.md) maps responsibilities to individual crates.

## 18.3 Public boundaries

Applications enter through the database API, SQL or a client protocol. The planner and execution interfaces serve the implementation. Their evolution must preserve the behavior exposed to clients and the compatibility of persisted data.

## 18.4 Extending the system

A new SQL dialect targets the shared front end. A new execution backend consumes the shared physical plan. A new storage provider implements the common storage interfaces. Each boundary lets a subsystem evolve while the engine keeps responsibility for the request as a whole.

## 18.5 External dependencies and allocator selection

The workspace declares shared dependency versions. The final application owns the process allocator, so embedding applications retain that choice. The [package reference](reference/package-inventory.md#185-external-dependencies-and-allocator-selection) records the build options.
