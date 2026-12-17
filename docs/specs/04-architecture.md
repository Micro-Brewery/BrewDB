# Query lifecycle

BrewDB accepts SQL through the Rust and C interfaces, the command line and a PostgreSQL protocol server. A connection owns the session and transaction context. The engine coordinates each statement from admission to completion.

## 4.1 Request flow

```text
Client
  |
Connection and statement scope
  |
Parsing and binding
  |
Logical plan and optimization
  |
Shared physical plan
  |
  +-- Vectorized execution --+
  |                          |
  +-- Compiled execution ----+
                             |
                     Result or staged writes
```

This path describes planned queries. The engine can handle session commands directly. Some eligible requests also have a shorter execution path. The connection supplies the same transaction context in each case.

## 4.2 Layers

| Layer | Responsibility | Output |
| --- | --- | --- |
| Client interface | Translate the caller's request and deliver results | A request in a session |
| Engine | Establish visibility, resource limits and cancellation | A statement scope |
| Planning | Resolve SQL semantics and choose a way to execute the query | A physical plan |
| Execution | Run the plan against the visible data | Result batches or staged changes |
| Storage and transactions | Manage versions, durability and recovery | A consistent database view |

The [package boundaries](18-package-layout.md) describe how these responsibilities map to the workspace.

## 4.3 Data flow

Storage and execution exchange columnar batches. A batch can retain its encoded representation while consumers understand that representation. The result destination determines when to materialize values for a caller.

## 4.4 Parallelism

A query can divide independent work among workers. Dependencies determine when a later stage may consume an earlier stage's results. Mutable state belongs to a particular execution, so a prepared plan can serve repeated requests.

## 4.5 SQL front end

The DuckDB and PostgreSQL dialects produce a common syntax tree. Binding resolves names and types against the session's catalog view. The resulting logical plan gives both backends the same interpretation of the statement.

## 4.6 Planning

Logical optimization rewrites the query while preserving its meaning. Physical planning chooses how to carry out that work. Both execution backends consume the same physical plan, so each backend can specialize execution without repeating SQL planning.

## 4.7 Execution backends

Vectorized execution is the default. When compiled execution is requested, the engine first checks whether the plan is supported. A refusal at this point can fall back to vectorized execution. Once execution has produced side effects, retrying the statement could duplicate writes.

## 4.8 Resource ownership

The engine coordinates worker capacity and a shared memory budget. Some operations can spill to disk when memory is scarce. Others return a resource error. Storage caches and results retained by callers also contribute to process memory.

## 4.9 Completion and failure

The statement scope carries cancellation and deadlines. The engine propagates errors to the caller through the client interface. The C interface contains failures at the language boundary.

Finishing execution makes staged changes available to the transaction. The transaction determines when other connections can observe them. [Storage and transactions](05-storage.md) describes commit, checkpoint and recovery.
