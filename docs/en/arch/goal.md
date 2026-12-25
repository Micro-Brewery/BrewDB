# BrewDB Product Positioning and Design Goals (L0)

[中文](../../zh/arch/goal.md) · English

BrewDB is a high-performance columnar database service built for **real-time analytics and continuous write corrections**. Traditional batch OLAP engines excel at append-only bulk scans but struggle with high-frequency row-level corrections and immediate post-commit visibility; traditional row-oriented OLTP engines excel at point writes but hit orders-of-magnitude bottlenecks in wide-table aggregations and storage cost. BrewDB bridges this gap: delivered as a standalone database service, it provides strongly consistent continuous writes and primary-key corrections while pushing single-node analytical query performance toward hardware bandwidth and compute limits through tight storage-execution co-design.

Phase 1 focuses on a **single-node standalone service** (not an embedded library), while preserving clean evolution boundaries in the table format and execution abstractions for future **distributed parallel execution and compute-storage separation**. The rewrite on this branch is currently in the architecture design stage with no runnable implementation yet; all performance and compatibility targets below are design goals that require independent acceptance verification.

## 1. System positioning and core workloads

BrewDB is architected and optimized around two core workloads rather than high-concurrency multi-table transactional workloads (OLTP):

| Core workload | Typical access pattern | System-level design requirements |
| --- | --- | --- |
| **General-purpose OLAP** | Large-scale columnar scans, multi-table star/snowflake joins, high-cardinality grouped aggregations, global sorting/TopN, window functions, and complex correlated subqueries | Deliver high scan and aggregation throughput under multi-core parallelism and bounded memory budgets; keep large queries progressing steadily via controlled Spill while maintaining low tail latency for concurrent interactive queries |
| **AI agent observability** (high-frequency real-time mixed workload) | Continuous high-frequency streaming/micro-batch appends of trace, span, model, and tool-call events; late arrivals and primary-key state corrections (Upsert/Update/Delete); concurrent call-chain reconstruction by selective keys such as `trace_id`, alongside time-window calculations of latency percentiles, error rates, token usage, and costs | Maintain high ingestion throughput with strict visibility immediately upon commit (Read-After-Commit); deliver low-latency point and range lookups without full-table scans; automate hot/cold lifecycle management via declarative time partitioning and explicit time-column TTL |

## 2. Core technical pillars

Rather than stopping at a generic vectorized engine layered over a closed black-box store, BrewDB builds end-to-end performance and engineering determinism around four core technical pillars:

1. **Storage-execution co-designed compressed execution.** Built on the in-house `brew-vector` controlled multi-form compressed in-memory representation (such as `BitPacked`, `Rle`, `Dictionary`, `StringView`, `Fsst`, `Constant`, and `Gathered`) and Vortex physical encoding mapping, BrewDB keeps filtering, aggregation, dictionary/string evaluation, and packed-integer operations in compressed form wherever profitable. Paired with two-layer late materialization across scan and execution, Runtime Filter pushdown, and dynamic TopN pruning, it directly cuts memory-bandwidth pressure and unnecessary I/O while driving hot-kernel specialization from slow-path fallback telemetry.
2. **Unified Pipeline execution and shared Runtime resource governance.** All queries, primary-key point lookups, and batch writes run uniformly through Morsel-driven vectorized Pipeline execution with no bypass execution model. A single Engine per standalone process manages multiple sessions and attached databases, sharing one Worker Pool, a managed Memory Manager, a shared Buffer Manager, and an I/O Manager. Partitioned parallelism aligned with Spill for heavy stateful operators (Hash Join, Hash Aggregation, Sort, and Materialized CTE) and cross-query memory reclamation prevent unbounded memory growth and isolate foreground requests from background maintenance tasks.
3. **Open native columnar storage (Cellar).** The native table format Cellar builds on immutable Vortex data files, positional Delete Vector tracking, a primary-key LSM index, and versioned Manifests. Per-transaction immutable writes eliminate in-place write contention, Delete Vector masking hides obsolete rows, and the primary-key index accelerates point lookups and corrections. Cellar supports metadata-only schema evolution, declarative partitioning, Sort Order, explicit time-column TTL, decoupled Data / Index / Metadata Compaction, and safe GC.
4. **Strongly consistent transaction semantics and white-box observability.** Authoritative commit records in MetaStore serve as the sole per-database commit authority, enabling Fail-Closed crash recovery. Built-in read-only `system` tables and read-only operational metrics uniformly expose catalog metadata, live execution state, memory/I/O statistics, query history, and Profiles to support performance attribution and production diagnostics.

## 3. Transaction, consistency, and durability goals

- **Isolation and concurrency control.** Uses Snapshot Isolation (SI), Optimistic Concurrency Control (OCC), and logical row-level and unique-key write conflict detection (Fail-Fast), supporting Read-Your-Writes. Snapshot Isolation permits write skew and does not promise Serializable isolation.
- **Commit atomicity and strong visibility.** All catalog changes and data writes within a transaction take effect atomically. Once a commit is acknowledged, any new snapshot acquired on any connection to the same Engine must immediately observe that commit or a later update (Read-After-Commit). The first release strictly prohibits reporting success on receipt or asynchronous enqueue alone.
- **Read view stability.** Long-running queries and explicit transactions pin a snapshot per attached database and execute against that snapshot’s table definitions and data until completion, unaffected by concurrent writes, schema changes, or background compaction.
- **Cross-database boundaries and crash recovery.** The first release supports cross-database read-only queries while limiting persistent DDL and DML within a single transaction to one attached database. In durable mode over local storage, all acknowledged commits must be recovered after a process crash; recovery relies strictly on authoritative commit records and validation results (Fail-Closed) and must never infer committed state from directory listings or file timestamps.

## 4. Performance targets and evaluation boundaries

All performance targets must be verified under fixed hardware, software versions, datasets, resource budgets, and complete query suites; **all metrics below are design targets and have not yet been benchmarked or verified**.

| Evaluation dimension | Target and acceptance constraints |
| --- | --- |
| **Single-node analytical performance (vs. DuckDB)** | Achieve **at least 10× (≥10×, unverified)** single-node query performance relative to a pinned version of DuckDB under identical hardware, data, and test conditions. TPC-H, ClickBench, and the agent query suite are **evaluated independently**: take the ratio of median elapsed times for each query, and the geometric mean across all queries in each suite must be ≥10×. Cherry-picking is strictly prohibited; any failed query or mismatched result fails the entire suite. |
| **Zero regression against original `main`** | Using BrewDB’s original `main` branch as baseline, compare single-threaded and multithreaded runs separately under default production settings. **No individual TPC-H or ClickBench query may exhibit a reproducible performance regression**, and aggregate scores or geometric means may not offset per-query regressions. This constraint applies independently of the DuckDB target. |
| **Sustained writes and mixed workloads** | Run interactive short queries and long reports concurrently under append-only, primary-key-update-only, and mixed write pressure. Separately measure sustained write throughput, Commit-to-Visible Latency, P95/P99 tail latencies for commits and each query class, read/write amplification, and Spill stability under bounded memory, ensuring steady and fair progress across writes, short queries, and long queries. |

## 5. Interfaces, compatibility, and ecosystem interoperability

- **Clean-slate rewrite policy.** This rewrite prioritizes architectural consistency and performance headroom rather than assuming binary compatibility with legacy native storage files or unconditional reuse of legacy internal APIs. Every compatibility claim made for the first release must be backed by independent automated test evidence.
- **Analytical SQL compatibility baseline.** Focuses on filters, multi-table joins, grouped aggregations, sorting, window functions, CTEs, and correlated subqueries. Uses a pinned version of DuckDB as the analytical SQL differential testing reference to verify result values, column names, logical types, explicit row order, and error categories item by item, while explicitly documenting known differences and uncovered scope.
- **Dual-protocol access and unified write semantics.** Provides the native columnar protocol **BrewTap** (for columnar result streams and structured batch writes) and the **PostgreSQL Wire Protocol** (covering mainstream SQL clients and drivers). SQL DML and structured batch writes share the same type conversion, constraint checking, conflict detection, and transaction semantics; equivalent writes must behave strictly identically in results, errors, and commit/rollback outcomes.
- **Open data interoperability.** Natively supports direct scanning, import, and export of Parquet and CSV files. Exchanges columnar data at external boundaries via Apache Arrow, with round-trip verification of column definitions, values, and NULLs across supported types (conversions at the boundary may copy data; zero-copy is not guaranteed and must not constrain internal compressed layouts).

## 6. Phase 1 boundaries (Non-Goals) and evolution roadmap

### Phase 1 Non-Goals

- **No embedded in-process library mode.** Focus exclusively on a standalone single-node database service and unified Runtime resource governance.
- **Not targeting high-concurrency cross-row/cross-table OLTP transactions.** Does not provide Serializable isolation or atomic commits across multiple persistent databases in a single transaction (2PC).
- **No built-in distributed coordination, multi-node query execution, or object-storage compute-storage separation in the first release.** Single-node reads, writes, and recovery depend on neither external metadata services nor distributed components.
- **No built-in specialized ingestion protocols (such as OTLP/HTTP) or PG `COPY` protocol streams in the server for the first release.** Observability data is adapted and ingested through BrewTap clients or external collectors to keep the protocol surface minimal and orthogonal.
- **No commitment to implicit in-place opening or automatic migration of legacy native storage files.**

### Future evolution (Phase 2+)

- **Distributed parallel execution:** Evolve toward multi-node distributed MPP execution based on decoupling physical plans from per-execution runtime state, cross-node object identifiers, and layout-independent Exchange transport boundaries.
- **Compute-storage separation and lakehouse ecosystem:** Build on Cellar’s immutable files and open metadata layers to evolve toward object-storage compute-storage separation and multi-engine interoperability, and support mounting external lake tables (such as Iceberg) as independent attached databases within the same Engine.

See [System Architecture (L1)](architecture.md) for detailed component responsibilities, execution paths, storage format, and acceptance scenarios.
