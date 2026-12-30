# BrewDB Query Engine, Optimizer, Heavy-Operator Execution, and External Formats Detailed Design

[中文](../../zh/design/query-engine.md) · English

> **Architectural Baseline**　The BrewDB query engine runs natively over the unified Object-Native Cellar foundation (aligned with the Cayenne design): zero external metadata database and no standalone hot-write log tier. All read paths integrate directly with per-table confirmed Head Log views (`S`/`G`/`T`), immutable `.vortex` files, object/inline Deletion Vectors, writer Mem-tier and Head Log inline small writes, and the 4 KiB-aligned full-table primary-key LSM-SST (`primary_key_lsm_v1`). Single-table transactions collapse into a single atomic Head record guaranteeing read-dependent-write serializability (Invariant I12); cross-table transactions guarantee **write-side atomic all-or-nothing commits via 2PC (Invariant I6)** and explicitly provide **no cross-table atomic snapshot isolation**.

This is the sixth subsystem detailed design document for the BrewDB standalone rewrite. It extends [Product Positioning and Design Goals (L0)](../arch/goal.md) and Sections 2, 3, 4, 5, 6, and 9 of [System Architecture (L1)](../arch/architecture.md), staying 100% aligned with [Cargo Workspace, Crate Topology, and Foundational Contracts](workspace.md), [Runtime & Pipeline](runtime.md), [Vector Engine & Functions](vector-engine.md), [MetaStore & Transactions](metastore-txn.md), and [Cellar Storage Engine](cellar.md). It specifies the implementation-ready engineering design for the four Layer 3 crates: `brew-parser`, `brew-planner`, `brew-exec`, and `brew-formats`.

## 1. Module Boundaries, Crate Collaboration, and End-to-End Execution Overview

### 1.1 Crate Responsibilities and Dependency Guardrails

Strictly following the 5-layer unidirectional DAG (Layer 0 → Layer 4) defined in [workspace.md](workspace.md), query processing and external format interop split cleanly into four orthogonal Layer 3 library crates:

| Crate | Layer | Direct Internal Dependencies | Core Responsibility Boundary | Strictly Forbidden |
| --- | --- | --- | --- | --- |
| `brew-parser` | Layer 3 | `brew-common` | Standalone SQL lexer, parser, and immutable AST (covering DDL, DML, queries, CTEs, windows, subqueries, `COPY`, `REWRITE`, and `EXPLAIN`), isolating parser compile times | Must never depend on Catalog, expression evaluation, optimizer, Runtime, or storage crates |
| `brew-planner` | Layer 3 | `brew-common`, `brew-parser`, `brew-expr`, `brew-catalog`, `brew-cellar`, `brew-txn` | Binder (3-level name & `search_path` resolution, `ColumnId` binding, type inference & implicit casts, `system` Catalog built-in function binding), strongly typed logical plan IR, phased logical optimizer (rule rewrites + general correlated subquery decorrelation + budgeted deterministic DPccp join ordering), statistics consumption & cost model, and Physical Planner (access paths, join algorithm & build side, physical slot remapping, Runtime Filter & dynamic Top-N planning) | Must never directly schedule threads, execute physical operators, or pull in heavy external format crates (`parquet`/`csv`/`arrow`) |
| `brew-exec` | Layer 3 | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-cellar`, `brew-txn`, `brew-catalog`, `brew-expr`, `brew-functions`, `brew-planner` | Full SQL vectorized physical operators and unified `SpillManager` built on `brew-pipeline`: `PhysicalTableScan` (deeply integrated with Cellar snapshots/DV/Mem-tier/PK LSM-SST/3-gram), Filter/Projection, Runtime Filter, Partitioned Grace Hash Join, two-phase Hash Aggregation/`DISTINCT`, External Sort/Top-N, Window, Materialized CTE, unified SQL DML and structured batch-stream write operators, Read/Write Footprint collection, and `EXPLAIN ANALYZE` profile aggregation | Must never allocate unboundedly outside `brew-runtime`'s `MemoryReservation`/`IoManager` or perform blocking raw disk I/O; must never leak Cellar physical coordinates `(FileSeq, RowIdx)` |
| `brew-formats` | Layer 3 | `brew-common`, `brew-vector`, `brew-runtime`, `brew-pipeline`, `brew-vortex`, `brew-catalog`, `brew-functions` | External format read/write and import/export layer isolated from `brew-cellar`: registers Parquet, CSV, JSON/NDJSON, Arrow IPC, and bare external `.vortex` scan table functions and `COPY TO` sinks under the unified `FileFormat`/`FileSource` contract, plus the bidirectional Arrow conversion module explicitly scoped as an in-memory columnar interchange boundary (not a File Source) | Must never contaminate `brew-cellar`, `brew-vortex`, or any Layer 0 crate; bare external file scans always bypass the shared `BufferManager` block cache |

Key decoupling guardrails:

1. **Zero separate `FunctionRegistry`:** All built-in scalar, aggregate, specialized window, and table functions are registered once into the reserved `system` database's Catalog by `brew-functions` at Engine startup ([vector-engine.md](vector-engine.md) Section 6.1). `brew-planner`'s Binder resolves signatures directly through `brew-catalog` against the `system` Catalog with no second registry.
2. **Zero heavy-format contamination in `brew-cellar`:** `parquet`, `csv`, JSON, and general `arrow` ecosystem crates live strictly inside `brew-formats`; `brew-cellar` depends only on Layer 0 and Layer 1 (`brew-metastore`, `brew-txn`, `brew-vortex`) with zero heavy external format dependencies.
3. **No bypass ShortCircuit execution model:** Every query, primary-key point lookup, DML statement, and external batch write runs uniformly on `brew-pipeline` (Layer 0), sharing `WorkerPool`, cancellation, memory accounting, `WaitCause` suspension, and Query Profiler instrumentation.

### 1.2 End-to-End Query and Write Dataflow Architecture

```text
Clients (BrewTap V1 / PG Wire: SQL + optional external batch stream)
  |
  v
brew-parser (SQL Lexer / Parser -> AST)
  |
  v
brew-planner · Binder (resolves Catalog/search_path/ColumnId/system built-ins in txn read view)
  |  -> Strongly typed LogicalPlan IR (RelationId + ColumnId, CTE/Derived/View/Correlated)
  v
brew-planner · Logical Optimizer (deterministic phased rewrite pipeline)
  |  1. Normalize & Constant Fold -> 2. DelimJoin/DelimGet/MarkJoin Decorrelation
  |  3. Column/Predicate Pruning & Outer Join Simplification & Equiv Classes & CSE & Limit/TopN
  |  4. Cellar Stats & Cardinality Est. -> 5. Budgeted Deterministic DPccp (<=14 leaves, greedy floor)
  v
brew-planner · Physical Planner
  |  - Access Paths (Scan / PK LSM-SST Point Lookup / Metadata Exact Short-Circuit)
  |  - Join Algorithm & Build Side + Runtime Bloom/Min-Max Filter + Dynamic Top-N
  |  - ColumnRef::Bound -> ColumnRef::Input(usize) Remapping & validate_physical()
  v
brew-exec + brew-pipeline (MetaPipeline / PipelineSchedule / Event / PipelineTask)
  |  Batch Format: brew-vector::Chunk (VECTOR_SIZE=8192) + Selection + 11 controlled Forms
  |  Heavy Ops: HashJoin / HashAgg / ExternalSort / TopN / Window / MaterializedCTE
  |  Write Ops: INSERT / UPDATE / DELETE / ON CONFLICT / COPY / REWRITE
  |             + Read/Write Footprint Collection + SpillManager (IoManager + SpillHandle)
  +------------------------------+---------------------------------+
  |                              |                                 |
  v                              v                                 v
brew-cellar                    brew-formats                      brew-runtime
- Confirmed Head View (S/G/T)  - Parquet / CSV / JSON /          - WorkerPool (3 priorities)
- .vortex + DV(seq) + Mem-tier   Arrow IPC / bare .vortex        - MemoryManager (QueryBudget)
- 4 KiB PK LSM-SST & 3-gram    - Bypasses shared BufferManager   - BufferManager (S3-FIFO Pin)
- Head CAS / 2PC / Compaction  - QueryBudget & backpressure      - IoManager (io_uring/O_DIRECT)
```

## 2. SQL Frontend: Parser, Binder, Function Resolution, and Logical Plan IR

### 2.1 SQL Parser and AST Isolation (`brew-parser`)

`brew-parser` depends solely on `brew-common` and emits an immutable AST preserving source `Span`s, identifier quoting/case metadata, aliases, and syntactic constructs:

- **Grammar coverage:** Standard analytical SQL (`SELECT`, `WITH [RECURSIVE]` CTEs, `FROM`/derived tables/all `JOIN` kinds, `WHERE`, `GROUP BY [GROUPING SETS | ROLLUP | CUBE]`, `HAVING`, `QUALIFY`, `WINDOW`, `ORDER BY ... NULLS FIRST/LAST`, `LIMIT/OFFSET`, set operations `UNION/INTERSECT/EXCEPT [ALL]`), correlated/uncorrelated scalar and set subqueries (`EXISTS`/`IN`/`ANY`/`ALL`), DML (`INSERT`, `UPDATE`, `DELETE`, `INSERT ... ON CONFLICT DO NOTHING/UPDATE`), DDL (`CREATE/ALTER/DROP TABLE/VIEW/SCHEMA/DATABASE`), data operations (`COPY ... FROM/TO`, `REWRITE TABLE`), transaction control (`BEGIN`/`COMMIT`/`ROLLBACK`), and diagnostics (`EXPLAIN [ANALYZE] [FORMAT TEXT|JSON]`).
- **Compile-time isolation and reuse:** Parsing touches no Catalog or transaction state, allowing Session prepared statements to retain ASTs at Level-1 plan cache indefinitely ([architecture.md](../arch/architecture.md) Section 2).

### 2.2 Binder: Name Resolution, `ColumnId` Binding, Type Inference, and Unified Function Lookup

The Binder consumes the AST inside the current transaction's confirmed read view, resolving all symbols once to produce a strongly typed logical plan IR:

1. **Three-level name resolution and `search_path`:** Delegates to `brew-catalog::NameResolver`, strictly following [metastore-txn.md](metastore-txn.md) Section 9 and L1 rules—unqualified names search `temp` → `search_path` → current DB default schema → `system` views; two-part names `x.t` raise `ErrorKind::Binding` ambiguity immediately whenever `x` matches both a database and a schema, requiring a three-part name; records a `ResolutionFingerprint` for prepared-statement shadowing and temp-table invalidation.
2. **Strong binding via `RelationId` and `ColumnId`:**
   - Every occurrence of a table scan, derived table, CTE reference, or subquery receives a statement-unique `RelationId(u32)`;
   - Physical table columns bind directly to stable **`ColumnId(u32)`** values in Cellar's immutable versioned `TableDefinition` (`brew-expr::ColumnRef::Bound { relation, column }`), making renames/reorders transparent and eliminating self-join ambiguity (e.g., `employees e JOIN employees m`) by construction;
   - Physical slot indices `ColumnRef::Input(usize)` are strictly forbidden during logical planning; binding concludes with `ExprArena::validate_logical()`.
3. **Unified `system` Catalog function lookup and deterministic overload resolution:**
   - The Binder queries the `system` Catalog's function `CatalogSet` (scalar/aggregate/dedicated window share one namespace; table functions occupy a separate namespace) to retrieve candidate `FunctionDescriptor`s;
   - Selects the unique lowest-cost overload strictly via `brew-common`'s unified type-promotion cost model (exact match < lossless widening < controlled implicit cast) and inserts explicit `ExprNode::Cast` nodes; registration order never affects outcomes, and missing or tied candidates fail deterministically with `ErrorKind::Binding` / `ErrorKind::Type`;
   - Aggregate functions invoked with `OVER (...)` reuse the exact same `AggregateFunction` definition; dedicated window functions (`rank`, `dense_rank`, `row_number`, `lag`, `lead`, etc.) are rejected outside `OVER`; table functions invoke `bind()` at bind time to lock down exact output `Schema` and immutable `BoundTableFunction` metadata.
4. **Three-level prepared-statement invalidation:**
   - Before execution, verifies bound `(TableId, schema_version)` pairs and `ResolutionFingerprint`;
   - Correctness invalidation triggers rebinding: execution continues transparently if parameter and output contracts are unchanged, otherwise errors requiring client re-prepare;
   - Cost/selectivity drift with valid bindings permits parameter-sensitive re-optimization directly from the cached bound logical plan without reparsing.

### 2.3 Strongly Typed Logical Plan IR, CTEs, and View Expansion

`brew-planner`'s logical plan IR combines strongly typed relational algebra nodes with `brew-expr::ExprArena`:

```rust
#[derive(Debug, Clone)]
pub enum LogicalPlan {
    TableScan(LogicalTableScan),       // TableId, schema_version, projected ColumnIds, pushed_filters
    TableFuncScan(LogicalTableFunc),   // built-in generators / system virtual tables / brew-formats sources
    Values(LogicalValues),
    Filter { input: Box<LogicalPlan>, predicate: ExprId },
    Projection { input: Box<LogicalPlan>, exprs: Vec<(ColumnId, ExprId)>, relation_id: RelationId },
    Join(LogicalJoin),                 // Inner | Left | Right | Full | Semi | Anti | Mark | Single | Cross
    DelimJoin(LogicalDelimJoin),       // General decorrelation operator (distinct outer keys drive RHS)
    DelimGet(LogicalDelimGet),         // Placeholder scan receiving deduplicated correlated keys in RHS
    Aggregate(LogicalAggregate),       // group_exprs, grouping_sets, aggr_exprs (incl. DISTINCT/FILTER)
    Window(LogicalWindow),             // partition_by, order_by, window_exprs (ROWS/RANGE/GROUPS frames)
    Sort { input: Box<LogicalPlan>, order_by: Vec<OrderSpec> },
    Limit { input: Box<LogicalPlan>, limit: Option<u64>, offset: u64 },
    TopN { input: Box<LogicalPlan>, order_by: Vec<OrderSpec>, limit: u64, offset: u64 },
    SetOp { op: SetOpKind, all: bool, inputs: Vec<LogicalPlan> },
    CteDefine { cte_id: CteId, hint: MaterializeHint, producer: Box<LogicalPlan>, consumer: Box<LogicalPlan> },
    CteRef { cte_id: CteId, relation_id: RelationId, output_columns: Vec<ColumnId> },
    Dml(LogicalDml),                   // Insert | Update | Delete | UpsertOnConflict | CopyFrom | Rewrite
    CopyTo(LogicalCopyTo),
    Explain { analyze: bool, format: ExplainFormat, inner: Box<LogicalPlan> },
}
```

Key binding and expansion semantics:

- **View and derived-table expansion:** Views expand at bind time inside the active transaction read view while preserving inner column-name scoping; cyclic view references fail immediately with `ErrorKind::Binding`.
- **CTE semantics and controlled shared materialization:**
  - Non-recursive `WITH` CTEs remain structured as `CteDefine` + `CteRef` so the optimizer decides holistically: single-reference CTEs (without an explicit `MATERIALIZED` hint) inline directly for predicate and projection pushdown; multi-reference CTEs or CTEs containing `Volatility::Volatile` functions follow cost analysis and `MATERIALIZED`/`NOT MATERIALIZED` hints (preventing repeated evaluation of volatile functions);
  - Recursive CTEs (`WITH RECURSIVE`) bind to an anchor + iterative fixed-point node guarded by maximum recursion depth and `QueryBudget`.
- **Correlated subquery capture:** The Binder tracks references to outer `RelationId`s in `correlated_cols` and emits typed `SubqueryExpr`/`Apply` boundaries that Section 3.2 eliminates completely.

## 3. Logical Optimizer, Correlated Subquery Decorrelation, and Budgeted DPccp Join Ordering

The logical optimizer (`brew-planner`) and physical planner maintain a crisp separation of concerns: **the logical optimizer performs semantics-preserving rule rewrites and selects a single logical join tree; the physical planner chooses join algorithms, Build/Probe sides, physical slot mappings, and runtime acceleration channels**.

### 3.1 Deterministic Phased Rule Rewrite Pipeline

The logical optimizer executes 7 deterministic stages in fixed order (identical input plans and statistics always yield 100% identical logical plans, with zero dependence on hash randomization or wall-clock time):

| Stage | Core Rewrite Rules | Semantic Safety Guardrails |
| --- | --- | --- |
| **1. Normalization & Constant Folding** | Boolean normalization (CNF/DNF cleanup, De Morgan, `NOT`/`IS NULL` simplification), constant folding, NULL short-circuiting, redundant `CAST` elimination, small `IN`-list canonicalization | Only fold functions declared `Volatility::Immutable` and `ErrorBehavior::Foldable`; never speculatively fold `ExecutionOnly` expressions (e.g., division by zero) inside conditional branches |
| **2. General Correlated Subquery Decorrelation** | Eliminates all correlated scalar, set, `EXISTS`/`NOT IN`, and correlated aggregate subqueries via `DelimJoin` / `DelimGet` / `MarkJoin` (Section 3.2) | Preserves 3-valued NULL logic, empty-input aggregate values, and single-row cardinality assertions (`SingleJoin`) |
| **3. Outer Join Simplification & Equivalence Classes** | Null-rejecting predicates simplify `LEFT`/`RIGHT`/`FULL OUTER JOIN` to `INNER` or one-sided outer joins; builds union-find equivalence classes across inner-join equalities to derive implied predicates (`a=b AND b=c => a=c`) and propagate constants | Never propagate non-equivalent constraints across outer-join preserved sides or Semi/Anti boundaries |
| **4. Predicate Pushdown & Storage Pruning Prep** | Pushes predicates through projections, grouping keys, safe outer-join sides, inner joins, and `UNION ALL`; extracts static Cellar pruning predicates (partition columns, sort keys, Vortex File/Part Min/Max, `3-gram` text substrings, PK point-lookup equalities) | Stops pushdown at `Volatile` functions, side-effecting expressions, or window/Limit boundaries that alter filtering semantics |
| **5. Column Pruning & CSE** | Top-down pruning of every unreferenced `ColumnId` (shrinking scan width and intermediate materialization); merges identical pure sub-expressions inside an operator onto shared `ExprArena` slots | Preserves row counts for zero-column scans such as `COUNT(*)`; never merges `Volatile` function calls |
| **6. Cardinality Estimation & Budgeted DPccp Join Ordering** | Estimates subtree cardinalities from Cellar stats, runs budgeted deterministic DPccp on safe inner-join regions (falling back to greedy and comparing against the original tree), and drops equalities already implied by equivalence classes (Sections 3.3–3.4) | Strictly respects Outer/Semi/Anti/Mark/Single/Delim boundaries; never increases cross-product count |
| **7. Limit/Top-N Pushdown & Metadata Exact Short-Circuit** | Fuses `Sort + Limit` into `TopN`; pushes Limit through outer-join preserved sides / `UNION ALL`; detects exact metadata-only `COUNT(*)`/`MIN`/`MAX`; eliminates redundant sorts and identity projections; finalizes CTE inline vs. materialize decisions | Metadata-only short-circuit is permitted ONLY when `exact == true` with zero unapplied deletion masks, Mem-tier deltas, or residual filters |

### 3.2 General Correlated Subquery Decorrelation (`DelimJoin` / `DelimGet` / `MarkJoin`)

BrewDB implements Neumann & Kemper's general unnesting algorithm (HyPer / DuckDB) to decorrelate arbitrarily nested subqueries without ever degrading to row-by-row nested loops:

```text
Correlated form:  Outer(L) --[Apply / Correlated Subquery(R, corr_keys)]--> Result
                                   |
                                   v  (general unnesting rewrite)
                Join (Inner / Left / Semi / Anti / Mark / Single)
               /                                                 \
       Outer(L)                                              Right'(R')
                                                                  |
                            Replace all correlated refs in R with DelimGet(corr_keys)
                            driven by shared materialized DISTINCT(corr_keys(L))
```

Exact rewrite rules for the five critical edge-case categories:

| Subquery Pattern | Target Decorrelated Operator | NULL, Empty-Set, and Boundary Guarantees |
| --- | --- | --- |
| `EXISTS (SELECT ... WHERE r.k = l.k)` / `NOT EXISTS` | `LeftSemiJoin` / `LeftAntiJoin` (aligned on correlated keys via `IS NOT DISTINCT FROM`) | When `l.k IS NULL`: SQL `l.k = r.k` evaluates to `UNKNOWN` (no match); `DelimGet` carries `NULL` keys into RHS via **`IS NOT DISTINCT FROM`** so the original predicate evaluates accurately with zero dropped or spurious matches |
| `l.x IN (SELECT r.y ...)` / `l.x NOT IN (SELECT r.y ...)` | **`MarkJoin`** (emits 3-valued boolean column `mark ∈ {TRUE, FALSE, NULL}`) | **`NOT IN` 3-valued NULL rule:** empty RHS yields `TRUE`; any matching value yields `FALSE`; no match with any `NULL` in RHS (or `l.x IS NULL` on non-empty RHS) yields `mark = NULL`, filtered out in `WHERE` and preserved as `NULL` in `SELECT`/`OR` |
| Correlated scalar aggregate `SELECT (SELECT COUNT(*) FROM r WHERE r.k = l.k) FROM l` | `DelimJoin(LeftOuter)` + RHS `Aggregate(GROUP BY corr_keys)` + outer **`COALESCE` default patch** | **Empty-set aggregate guard (Count Bug protection):** unmatched outer rows produce `NULL` from `LeftOuter`; for aggregates whose empty-set result is non-NULL (`COUNT(*)`/`COUNT(col)`), the optimizer inserts `COALESCE(agg_col, 0)` above `LeftOuter` (`SUM`/`AVG`/`MIN`/`MAX` remain `NULL` naturally); any `HAVING` clause applies after `COALESCE` |
| Correlated non-aggregate scalar `SELECT (SELECT r.v FROM r WHERE r.k = l.k) FROM l` | `DelimJoin(Single)` (**`SingleJoin`**) | Unmatched outer rows produce `NULL`; if RHS yields `> 1` row for the same outer row, execution deterministically fails with `ErrorKind::ConstraintViolation` ("scalar subquery produced more than one row") |
| Multi-level nested correlation / `LIMIT` inside correlated subquery | Pushes `DelimJoin` top-down across `Filter`/`Projection`/`Join`/`Aggregate`/`SetOp`/`Window`; rewrites correlated `LIMIT`/`OFFSET` into `ROW_NUMBER() OVER (PARTITION BY corr_keys ...)` filtering | Eliminates arbitrary nesting depth; deduplicated outer keys (`DelimScan`) share a spillable materialized buffer between outer and RHS without re-scanning large outer inputs |

### 3.3 Cost Model and Integration with Cellar Tiered Statistics

The optimizer enforces L1's strict separation between **pruning evidence** (must match the current read view, never stale) and **cost-estimation statistics** (may lag slightly and fall back safely), consuming the tiered statistics defined in [cellar.md](cellar.md) Sections 2.1 and 6.1:

1. **Statistics hierarchy and precedence:**
   - **Per-Table Inline Stats (`<= 8 KiB` inline in Head Log / Checkpoint):** Table-level live row estimate, column global Min/Max, Null count, and the **`exact: bool`** flag.
   - **Per-Table NDV HLL Sketch Blobs (4 KiB 12-bit HLL per column):** Published on 10% drift or 10 min cadence, yielding ~1.6% accuracy NDV estimates.
   - **Per-File Vortex Footer Stats (`FileEntry.stats`):** Exact file-level and Part-level `row_count`, `null_count`, `min`/`max`, NaN, `sum`, uncompressed bytes, and mergeable 12-bit HLL. When partition or range predicates prune files, the planner aggregates statistics and merges HLLs over the surviving file subset rather than using unpruned whole-table stats.
   - **`sketch_pending` and missing-stats fallback:** Pending `sketch_pending` files or stat-less bare external files never block planning; estimates fall back to byte/width-derived row counts and conservative selectivities (equality `1/max(NDV, 10)`, range `0.25`, inequality `0.50`, generic `0.20`), and **`exact` is forced to `false`**.
2. **Strict `exact` flag contract (metadata-only answering iron rule):**
   - Ungrouped `SELECT COUNT(*) / COUNT(non_null_col) / MIN(c) / MAX(c) FROM t` may rewrite to O(1) `MetadataScan` ONLY when **all 5 conditions hold simultaneously**:
     1. Table-level stats (or the exact partition/file-aligned surviving subset) carry **`exact == true`**;
     2. Zero unapplied Key or Position Deletion Vectors exist for the target files in the confirmed read view;
     3. Zero un-checkpointed writer Mem-tier rows or Head Log inline rows exist in the confirmed read view (or tiny inline rows are explicitly folded with exact accounting);
     4. Zero residual row-level `WHERE` predicates remain beyond exact partition/whole-file boundaries;
     5. For `MIN`/`MAX`, the column carries no NaN/corrupt-order ambiguity and every contributing file reports exact `min`/`max`.
   - **Otherwise, execution MUST perform a normal table scan**, adjusting scan cardinality estimates via `(live_file_rows - estimated_dv_rows + mem_tier_rows).max(1)`—never answering from stale or deletion-skewed metadata.
3. **Join cardinality estimation (aligned with BrewDB `main` filter/keyspace separation):**
   - Each subtree tracks both `filtered_rows` and `base_rows` (unfiltered keyspace size) alongside filtered column NDVs.
   - For inner-join equality `L.a = R.b`, cardinality combines keyspace containment with independent filter scaling: `|L ⋈ R| ≈ (|L_base| * |R_base| / max(NDV(L.a), NDV(R.b), 1)) * (|L_filt| / |L_base|) * (|R_filt| / |R_base|)`, avoiding 100× misestimates on filtered star/snowflake joins (e.g., TPC-H Q5/Q9).
   - Multi-column composite join keys apply damped independence (`sqrt(NDV)` on secondary keys) to prevent correlated-column underflow to 1 row.

### 3.4 Budgeted Deterministic DPccp Join Ordering and Extensibility Interface

Join ordering applies exclusively to **maximal safe inner-join subgraphs (Inner-Join Regions)** under strict boundary and deterministic budget rules:

1. **Semantic boundaries strictly preserved:**
   - `LEFT`/`RIGHT`/`FULL OUTER JOIN`, `Semi`/`Anti`/`Mark`/`Single`, `DelimJoin`, aggregations, windows, Limits, and correlated boundaries strictly partition regions and are never crossed.
   - A region is reordered only if every leaf has a valid row estimate and every join condition spans at least two leaves within the region.
2. **Equivalence-class implied edges and redundant equality elimination:**
   - Builds column equivalence classes from inner-join equalities (e.g., deriving `c.nationkey = n.nationkey` from `c.nationkey = s.nationkey AND s.nationkey = n.nationkey`) so search can join selective dimensions early.
   - After selecting the join tree, walks bottom-up tracking satisfied equivalence classes and strips redundant join equalities already implied by child subtrees (eliminating wasted multi-key hash-table builds).
3. **Phase-1 deterministic budget baseline (100% aligned with BrewDB `main` `order.rs`):**
   - **Maximum leaves:** `MAX_DPCCP_LEAVES = 14` (covers all TPC-H queries and nearly all JOB queries).
   - **Maximum search conditions (including implied equivalence edges):** `MAX_DPCCP_CONDITIONS = 64`.
   - **Maximum candidate pairs evaluated:** `MAX_DPCCP_PAIRS = 100_000` (strictly discrete work counter; **wall-clock timers are strictly forbidden**, guaranteeing 100% deterministic plans across machines and load levels).
4. **Greedy baseline + deterministic DPccp (including bushy trees) + original-tree guard:**
   - **Step 1 (Original-tree & greedy baseline):** Evaluates the original plan tree `(orig_cross_products, orig_cost)` under the unified cost function and always computes a complete fallback greedy tree (repeatedly joining the connected pair with lowest resulting cost, resorting to cross products only when disconnected).
   - **Step 2 (Budgeted DPccp over connected subgraphs and complements):** When leaves `<= 14` and conditions `<= 64`, runs Moerkotte & Neumann's **DPccp** enumerating all cross-product-free connected subgraph pairs `(S1, S2)`—naturally exploring left-deep, right-deep, and **bushy** trees—incrementing deterministic counter `pairs_evaluated += 1`. If `pairs_evaluated > MAX_DPCCP_PAIRS` or no cross-product-free tree exists, DPccp aborts cleanly and falls back to the greedy baseline.
   - **Step 3 (Composite row/byte cost & original-tree protection):** Cost minimizes cumulative intermediate rows and bytes: `cost(S1 ⋈ S2) = cost(S1) + cost(S2) + rows(S1 ⋈ S2) * (1.0 + alpha * avg_row_bytes(S1 ⋈ S2) / 64.0)`, shared identically across DPccp, greedy, and original-tree scoring. A new plan **never** replaces the original if it introduces more cross products; it replaces the original only when it reduces cross products or matches cross products with strictly lower total cost.
5. **Extensible interface for larger subgraphs (Phase 2+):**
   - Abstracted behind a clean `JoinOrderSolver` trait in `brew-planner`:

```rust
pub trait JoinOrderSolver: Send + Sync {
    fn name(&self) -> &'static str;
    /// Solves an inner-join region under a deterministic budget; returning None keeps greedy/original.
    fn solve(
        &self,
        region: &JoinGraph,
        cost_model: &dyn JoinCostModel,
        budget: &JoinOrderBudget,
    ) -> Option<JoinOrderTree>;
}

pub struct JoinOrderBudget {
    pub max_dpccp_leaves: usize,     // Default: 14
    pub max_dpccp_conditions: usize, // Default: 64
    pub max_dpccp_pairs: usize,      // Default: 100_000 (deterministic counter; never wall-clock)
    pub byte_weight_alpha: f64,      // Default: 0.25 (row-width byte weighting factor)
}
```

   - Phase 1 ships `DpccpWithGreedyFallbackSolver`; future `>14`-leaf subgraphs can plug in `DPhyp`, interval DP (`LinearizedDP`), or fixed-seed deterministic heuristic search without modifying the optimizer pipeline or cost model.

## 4. Physical Planning, Morsel-Driven Pipeline, and Deep Cellar Scan Integration

### 4.1 Physical Planning, Slot Remapping, and Runtime Filter / Dynamic Top-N Planning

The Physical Planner lowers the optimized logical plan into an immutable `PhysicalPlan`, resolving four decisions:

1. **Access path selection:**
   - **Metadata short-circuit (`PhysicalMetadataScan`):** Selected only when all 5 `exact` rules in Section 3.3 hold.
   - **Full-table PK point/batch lookup (`PhysicalPkLookupScan`):** Selected when `WHERE` binds the full primary key (`pk = c`, bounded `pk IN (...)`, or small keyed probes), routing directly to Cellar `batch_lookup` + `batch_fetch` over 4 KiB-aligned `primary_key_lsm_v1`.
   - **Unified columnar scan (`PhysicalTableScan`):** General filters, ranges, analytical full scans, and text searches (carrying partition filters, sort-key bounds, Vortex footer static predicates, and optional `3-gram` skip predicates).
2. **Join algorithm and Build/Probe side selection:**
   - Equi-joins default to **Partitioned Grace Hash Join**, selecting the smaller estimated byte-volume side (`rows * payload_bytes`) as **Build** while honoring outer/semi/anti/mark direction rules (`LeftOuter` builds RHS by default, or flips to `RightOuter` when LHS is much smaller and tracks unmatched Build rows).
   - Non-equi joins and cross products use **Blockwise Nested Loop Join** (budgeted RHS block materialization with outer-join match flags).
   - When `TableStorage::prune` proves all surviving files satisfy compatible sort orders with mutually disjoint `[min, max]` key ranges, **Merge Join** (or sort elimination) may be selected.
3. **Dynamic acceleration channels (purely advisory, toggleable, zero false negatives):**
   - **Runtime Filter (Bloom + Min/Max):** For selective Hash Joins whose estimated Build cardinality stays within `runtime_filter_max_build_rows` (default `2_000_000`), binds a `RuntimeFilterId` produced at Build `Finalize` and consumed by Probe-side `PhysicalTableScan` (safely pushed through inner joins and outer-join probe sides, **never through outer-join preserved sides or `Anti` sides**).
   - **Dynamic Top-N bound pushdown:** `PhysicalTopN` publishes a monotonically tightening atomic heap-top bound (`DynamicTopNBound`) to source scans so files/Parts incapable of entering the top `N` are skipped early.
   - **Sort elimination proof:** `PhysicalSort` is omitted only when Cellar strictly proves all surviving files (and zero order-breaking unmerged Mem-tier/inline rows) share a compatible `SortOrder` with pairwise disjoint key intervals.
4. **Physical slot remapping and validation:**
   - Walks bottom-up locking exact input/output `Schema` positions, rewrites every `ColumnRef::Bound { relation, column }` in `brew-expr::ExprArena` to `ColumnRef::Input(usize)`, and enforces `validate_physical(input_schema)` (checking index bounds and exact `LogicalType` match) before execution begins.

### 4.2 Unified Pipeline Decomposition and Parallel Scheduling

Every physical operator lowers through `brew-pipeline::PipelineBuilder` into linear `Source -> [Operator...] -> Sink` pipelines organized into `MetaPipeline` stages (`PipelineSchedule`), fully reusing [runtime.md](runtime.md) Sections 2–3:

- **Morsel parallelism and batch contract:** Scan `Source`s hand out `scan_morsel_rows = 65536`-row Morsels; each `PipelineTask` streams schema-free hot-path `brew-vector::Chunk`s (`columns`/`row_count`/`selection`, `VECTOR_SIZE = 8192` rows, a multiple of FastLanes 1024; logical output metadata is carried once per operator/result by `brew-common::Schema`—permitting duplicate self-join/projection names and derived expressions—and verified at boundaries via `validate_against(&brew_common::Schema)`).
- **Zero unnecessary materialization copies:** `Filter`, `Projection`, and expression evaluation propagate `Chunk`s, their 11 controlled compressed `Form`s, and lazy `Selection`s (64-row word bitmap first; `indices: OnceLock<Vec<u32>>` materialized on demand) without eagerly compacting on hot paths.
- **Priority mapping:** PK point lookups, metadata short-circuits, and low-cost interactive queries schedule at `TaskPriority::Interactive`; general analytical queries run at `TaskPriority::Analytical`; `REWRITE` and maintenance run at `TaskPriority::Background` (25% worker cap + Chunk-boundary yield).
- **Event dependency and early Global State reclamation:** `PipelineSchedule` guarantees Build `FinalizeEvent` (publishing Runtime Filters) completes before Probe tasks launch; `GlobalState` (`Arc`) frees hash tables and `MemoryReservation`s immediately when its last consumer (including in-flight I/O) drops its reference.

### 4.3 Deep Cellar Unified Snapshot Scan and Primary/Secondary Index Access

`PhysicalTableScan` and `PhysicalPkLookupScan` integrate directly with `brew-cellar::TableStorage`, upholding every consistency and storage contract in [metastore-txn.md](metastore-txn.md) and [cellar.md](cellar.md):

1. **Confirmed Head view capture, `commit` pin, and read deadline `T`:**
   - Read paths capture a confirmed `(TableId, CommitNumber)` per table according to session consistency: writers serve local committed/buffered state; replicas confirm via conditional GET (`If-None-Match`, 304 zero-body when unchanged) within view lag `S` (default `1 s`); **strict linearizable reads and all write statements' read paths enforce `S = 0`**. Head confirmation obeys `G = 10 s` (`HEAD_CONFIRM_DEADLINE`), measured strictly from GET dispatch time, failing with `ErrorKind::Timeout` if exceeded.
   - Pinning the view registers an RAII **`CommitPinGuard`** in Cellar (with `ReadView` enforcing per-table **`pin_once`** so self-joins and repeated in-transaction scans never silently overwrite a snapshot), enabling early local `BufferManager` cache eviction of retired blocks without waiting for physical GC `T`, enforcing `T > max(S, G)`, precomputing the absolute read deadline `deadline = confirm_start + T - max(S, G)` (`T = 1 h`) via `checked_add`, and caching `earliest_deadline` across pinned tables for O(1) per-Morsel checks.
   - **Strict expiry and missing-object errors (Invariants I4, I7):** Before claiming each Morsel or issuing object reads, scans verify the deadline and immediately abort with typed **`ErrorKind::QueryExpired`** once `now >= deadline`. Any missing or corrupt `.vortex`, Deletion Vector, PK SST, or Blob referenced by committed `TableState` (including ETag `If-Match` mismatch or BLAKE3/CRC32C failure) immediately returns **`ErrorKind::DataFileMissing` / `ErrorKind::DataFileUnreadable` / `ErrorKind::Corruption`**—never silently returning partial or empty results.
2. **Unified three-source snapshot scan:**
   Within one confirmed `(TableId, CommitNumber)` view, `PhysicalTableScan` merges three physical sources under uniform `seq` visibility (first classifying file/Part `[min_seq, max_seq]` ranges via `RangeVisibility::{AllVisible, NoneVisible, Mixed}` to bypass per-row checks where possible):
   - **Committed immutable `.vortex` files:** `TableStorage::prune` combines `PartitionSpec`, File/Part `FileEntry.stats`, static predicates, and ready Runtime Bloom/Min-Max Filters to emit surviving `ScanSplit`s.
   - **External and inline Deletion Vectors:** Prunes overlapping Position DVs and Key DVs (merged `delete_<uuidv7>.arrow` carrying per-key `delete_sequence`, plus `<= 4 KiB` inline `AddInlineDeleteFiles`) to `0 < del_seq <= seq_high_water` to obtain the maximum effective `effective_del_seq` inside the snapshot (preventing post-snapshot tombstones from masking earlier deletes), enforces valid rows `row_seq > 0`, and constructs a 64-bit initial liveness `Selection` bitmap masking every row with `row_seq <= effective_del_seq` (including `row_seq == del_seq`, unless superseded by a higher `reinsert_seq`).
   - **Writer Mem-tier and Head Log inline small writes:** Any un-checkpointed Mem-tier segments, Head Log inline small records, and active explicit-transaction private writes (Read-Your-Writes) expose as additional `seq`-filtered scan splits producing standard `Chunk`s transparently.
3. **Vortex Row Group / Part pruning and two-layer late materialization:**
   - `VortexReader` prunes whole Row Groups and `8,192`-row Parts via static predicates and Runtime Filters;
   - Reads only predicate and Runtime Filter columns first, evaluating directly on compressed `brew-vector` `Form`s (`BitPacked`/`Rle`/`Dictionary`/`Fsst`/`StringView`) and ANDing 64-bit mask words with DV masks; Parts with zero surviving rows perform **zero I/O** for remaining projected columns;
   - Cellar-managed blocks acquire `CachedBlockPin`s from `BufferManager` and are zero-copy bridged by `brew-vortex` / `brew-cellar` into `brew-vector::Buffer::Pinned` (`BufferPin`, bounded by deduplicated per-query `max_query_pin_bytes`), calling `detach_pin()` before entering stateful materialization operators.
4. **4 KiB full-table PK LSM-SST lookup and optional `3-gram` text skip index:**
   - `PhysicalPkLookupScan` feeds batched keys directly into `TableStorage::batch_lookup` (probing private txn buffers → Mem-tier → L0/L1+ 4 KiB-aligned `primary_key_lsm_v1` SSTs, where 10 bits/key Split-Block Bloom/Ribbon Filters reject >99% of absent keys with zero Data Block I/O) and `batch_fetch` (grouping hits by ascending `(FileSeq, RowIdx)` and restoring input order/duplicates), keeping physical coordinates strictly inside Cellar.
   - For text `LIKE '%substr%'` or substring/regex predicates, when `TableState` attaches optional 64-bit `3-gram` skip segments (`index/sec/<index_id>/<file_id>.idx`), scans skip non-matching files/Row Groups first and transparently fall back to normal scanning for uncovered files.

### 4.4 Dictionary Identity and Code-Space Safety Contract (Strict Anti-Mismerge Guard)

> **CRITICAL · Cross-File and Mixed-Batch Dictionary Pass-Through Safety Rule**
>
> Cellar's per-file / per-Row-Group Vortex `Dict` and intra-file cross-column **`SHARED_DICT` / `SHARED_TABLE`** encodings have code spaces valid strictly within their own file or Row Group—they are **NOT cross-file globally stable dictionaries**! Even when a per-file dictionary vector sets `is_stable == true`, raw code `code = 7` in File A and File B may map to completely different string values. Meanwhile, writer Mem-tier segments and Head Log inline rows typically produce `Flat` / `StringView` or local dictionary chunks.

To eliminate any possibility of corrupt grouping, misjoined keys, or silent wrong answers across multi-file or mixed batches, every dictionary pass-through operator (Hash Aggregation, Hash Join, `DISTINCT`, equality comparison) MUST enforce the **`DictIdentity` code-space contract**:

```rust
/// Global identity proof for a dictionary code space, propagated alongside Form::Dictionary metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DictIdentity {
    /// Local / single-file / RowGroup dictionary (including intra-file SHARED_DICT): never merge raw codes across instances.
    Local { instance_id: u64 },
    /// Same immutable Arc<Vector> value-vector pointer within this process (clones/slices of one dictionary).
    SharedValuesArc { values_ptr: usize },
    /// Cellar table-column global dictionary (global_dictionary_v1): code-space compatible across files
    /// ONLY within the same (TableId, ColumnId, dict_generation) under strict append-only version progression.
    CellarGlobal {
        table_id: TableId,
        column_id: ColumnId,
        dict_generation: u64,
        append_only_version: u64,
    },
}

impl DictIdentity {
    /// Returns true iff raw integer codes from two dictionary batches may be grouped/hashed/joined directly.
    pub fn is_code_space_compatible(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::SharedValuesArc { values_ptr: a }, Self::SharedValuesArc { values_ptr: b }) => a == b,
            (
                Self::CellarGlobal { table_id: t1, column_id: c1, dict_generation: g1, .. },
                Self::CellarGlobal { table_id: t2, column_id: c2, dict_generation: g2, .. },
            ) => t1 == t2 && c1 == c2 && g1 == g2,
            _ => false,
        }
    }
}
```

Four mandatory runtime guardrails:

1. **Strictly forbidden to merge solely by `is_stable == true`:** `Form::Dictionary { codes, values, is_stable }`'s `is_stable` flag guarantees only intra-dictionary code uniqueness; operators are **strictly prohibited** from grouping, hashing, or joining raw codes across batches based on `is_stable` alone without verifying `DictIdentity`.
2. **Dual condition required for pass-through:** Direct integer-code grouping/hashing/equi-join across multiple files or batches is allowed ONLY when ① `DictIdentity::is_code_space_compatible` holds (identical `Arc<Vector>` values or Cellar-proven same-table, same-column, same-generation append-only `global_dictionary_v1`) AND ② SQL equality matches code equality exactly (e.g., no case-insensitive/custom collation breaking code uniqueness, with `NULL` handled per operator semantics).
3. **Automatic safe fallback on heterogeneous or mixed batches:** Whenever batches combine different `.vortex` files' local `Dict`/`SHARED_DICT`, different `dict_generation`s, or Mem-tier / Head Log inline `StringView`/`Flat` batches, the operator MUST automatically fall back before hash-table insertion to either:
   - **Standard value decoding:** Decode to `StringView`/`Flat` and hash/compare actual values; or
   - **Unified re-encoding:** For high-repetition multi-file local dictionaries, map each file's distinct dictionary value vector once into an operator-private unified dictionary table and group/join on the unified codes.
4. **Never compare raw codes for ordering:** Dictionary code assignment order does not represent value sort order; `ORDER BY`, `MIN`/`MAX` (unless sorted values are proven), and range joins must never compare raw codes.

## 5. Spillable Heavy Operators

### 5.1 Unified `SpillManager`, Budget Accounting, and Memory Reclamation

To avoid duplicating temp-file management, aligned I/O, and cancellation cleanup across operators while strictly respecting [workspace.md](workspace.md) layering (`brew-runtime` depends only on `brew-common` and knows nothing about `brew-vector::Chunk`), `brew-exec` provides a shared internal **`SpillManager`** built directly atop four `brew-runtime` primitives:

- **Accounting and proactive reclamation:** Each heavy operator holds a `MemoryReservation` under `QueryBudget` and registers a `SpillHandle`. Whenever operator growth hits `QueryBudget` or `MemoryManager` issues a cross-query `ReclaimRequest` at the `>= 85%` spill watermark, the operator flushes cold partitions via `SpillManager` at a Chunk safepoint and calls `reservation.shrink(freed_bytes)` immediately.
- **`BufferPin`/`CachedBlockPin` detachment rule:** Every buffer entering heavy-operator materialization or spill serialization MUST call `Buffer::detach_pin()` so materialized structures and spill streams never pin shared `BufferManager` cache blocks.
- **Cache bypass + 4 KiB aligned I/O:** `SpillManager` opens query-private temp files via `FileSystem::open(OpenPurpose::TempSpill)` and routes through `IoManager` bypassing `BufferManager` (Linux default `O_DIRECT` + 4 KiB aligned blocks), with optional block-level LZ4 compression and CRC32C checksums; reload buffers remain strictly bounded by `QueryBudget`.
- **Deterministic cancellation and cleanup:** On cancellation or failure, `SpillManager` waits for `inflight_io == 0`, deterministically unlinks all temporary files on RAII `Drop`, and zeroes every `MemoryReservation`. **Silent OOM is strictly prohibited** (if temp disk space or unspillable headroom is exhausted, execution fails cleanly with `ErrorKind::ResourceExhausted`).

### 5.2 Partitioned Grace Hash Join (with Runtime Filter and Skew Handling)

Supports all 8 SQL join semantics—**`Inner`, `Left`, `Right`, `Full`, `Semi`, `Anti`, `Mark`, `Single`**—with uniform partitioned parallelism and spill:

1. **Parallel Build and partition spilling:**
   - Each `PipelineTask` hashes Build keys in lock-free `LocalState` (using unified logical-type hashing and Section 4.4 dictionary rules) and partitions rows by the top `B` hash bits into `P = 2^B` (default `64`, adaptive `32..=256`) compact row partitions (`[Hash(8B) | MatchBit/Flags | JoinKeys | BuildPayload]`).
   - When memory suffices, Build `FinalizeEvent` constructs per-partition lock-free hash tables in parallel (with 16-bit salt fingerprints for fast probe rejection) and publishes the **Runtime Filter (Split-Block Bloom Filter + exact column Min/Max)**, unblocking the Probe pipeline.
   - **Spill trigger:** Under `MemoryReservation` pressure or `ReclaimRequest`, largest victim partitions `k..P` spill sequentially via `SpillManager` while hot partitions `0..k` stay resident. Exact Min/Max filters remain valid across all rows; Bloom Filters publish only if every Build key was inserted (otherwise Bloom disables cleanly with zero false negatives).
2. **Parallel Probe and outer-join match tracking:**
   - With zero spill, Probe tasks probe resident partition tables completely in parallel.
   - With spilled partitions `k..P`, Probe rows hashing to `0..k` probe immediately, while rows hashing to `k..P` route into matching Probe spill partitions; after the initial pass, matching pairs `(BuildSpill[p], ProbeSpill[p])` reload partition-by-partition (or in memory-fitting groups) to complete the join.
   - **`Right`/`Full` outer joins:** Each Build row carries an atomic `matched` bit; once a partition's Probe finishes, parallel sweep emits unmatched Build rows padded with `NULL`.
   - **`Semi`/`Anti`/`Mark`/`Single`:** `Semi` emits once per matched Probe row; `Anti` emits unmatched rows (strict `NULL` handling for `NOT IN`); `Mark` emits 3-valued `Bool`; `Single` raises `ErrorKind::ConstraintViolation` upon `> 1` Build match for any Probe row.
3. **Data skew handling:**
   - Build monitors per-partition row shares: if a spilled partition exceeds `4×` average and still exceeds reload memory, it triggers **Salted Recursive Partitioning** (re-hashing with an independent seed up to `MAX_SPILL_DEPTH = 3`).
   - If a **single heavy-hitter key** itself exceeds one partition's memory budget, the operator switches that key into **Chunked Blockwise Nested-Loop Fallback**: loading fixed-budget slices of the heavy-hitter Build rows and streaming the matching Probe partition against each slice (preserving outer-join match bits across slices), preventing infinite recursion and OOM.

### 5.3 Two-Phase Partitioned Hash Aggregation and `DISTINCT`

Unifies `GROUP BY`, ungrouped aggregates, `DISTINCT`, `GROUPING SETS` / `ROLLUP` / `CUBE`, and `DISTINCT` aggregates (`COUNT(DISTINCT x)`):

1. **Thread-local pre-aggregation + Radix-partitioned global aggregation:**
   - **Stage 1 (Local Pre-Aggregation):** Each `PipelineTask` owns a small lock-free local hash table (default `1 MiB` / `4096` slots) laying out `brew-functions::AggregateFunction` states via the **In-Place compact byte-state contract** ([vector-engine.md](vector-engine.md) Section 6.3: contiguous `[Key | SumState | CountState | AvgState]`, zero per-group heap boxing). Supports Section 4.4-verified **dictionary-code pass-through grouping**.
   - **Adaptive pre-agg bypass:** Tracks local reduction ratio (`output_groups / input_rows`); if high cardinality yields `< 10%` reduction, bypasses local merging and Radix-partitions raw rows/states directly into `P` partitions.
   - **Stage 2 (Partitioned Global Merge):** Independent tasks merge each partition in parallel via vectorized `AggregateFunction::combine_batch` with zero global lock.
2. **Deterministic Radix partition spill:**
   - Under memory pressure or `ReclaimRequest`, largest Radix partitions spill their In-Place compact state blocks (zero per-group encoding for POD states; companion serializer for variable-length states) via `SpillManager` and release memory immediately.
   - After input exhaustion, each partition reloads its spilled runs, merges via `combine_batch`, and outputs final vectors via `finalize_batch`; oversized partitions recurse on subsequent hash bits up to `MAX_SPILL_DEPTH = 3`.
3. **Extended aggregation modes:**
   - **`GROUPING SETS` / `ROLLUP` / `CUBE`:** Lowers into multi-grouping pipelines sharing a single scan `MetaPipeline`, emitting `GROUPING(...)` bitmasks.
   - **`DISTINCT` aggregates:** Single-column `DISTINCT` lowers to two-phase deduplicating aggregation; multiple distinct keys deduplicate on `(group_key, distinct_col_idx, distinct_val)` per partition before updating target states.
   - **Direct-array fast path:** Narrow-range integer keys (e.g., `0..65536`) or verified compact single-dictionary keys within budget index directly into a collision-free flat array.

### 5.4 External Multi-Way Merge Sort and Bounded Top-N

1. **Order-preserving normalized binary sort keys:**
   - Encodes multi-column `ORDER BY k1 ASC NULLS FIRST, k2 DESC NULLS LAST, ...` into compact contiguous fixed-width prefix byte strings so composite comparisons become branchless `memcmp` (or `u64`/`u128` register compares):
     - Signed integers flip the sign bit to unsigned big-endian; IEEE-754 floats normalize `-0.0`/`+0.0` and `NaN` ordering;
     - `DESC` bitwise-inverts key bytes;
     - Nullable columns prepend a 1-byte NULL tag (`NULLS FIRST`: `0x00` = NULL, `0x01` = Valid; `NULLS LAST`: `0x01` = Valid, `0x00` = NULL);
     - Strings leverage `StringView::inline_key()` (exact `<= 12B` order) and `prefix_be()` into a fixed prefix (default `16B`) with variable-length tie-breaker pointer, resolving most comparisons with zero arena dereferences.
2. **In-memory run sorting and `k`-way merge via `SpillManager`:**
   - Each `PipelineTask` accumulates budgeted memory blocks; on run limit or `ReclaimRequest`, sorts in-place via Radix Sort (on fixed prefixes) + PDQSort, spills the sorted run via `SpillManager`, and immediately frees memory.
   - After `Finalize`, a **`k`-way loser tree** streams merged output across resident and spilled runs within strict `QueryBudget` read buffers; if run count `R` exceeds maximum fan-in `k_max = floor(merge_budget / (2 * spill_block_bytes))`, executes deterministic multi-pass merges until a single sorted stream remains.
3. **Bounded Top-N early pruning and large-`N` fallback:**
   - When `limit + offset <= topn_max_heap_rows` (default `100_000` rows and estimated heap fits budget), `PhysicalTopN` maintains per-task bounded heaps, rejects non-qualifying rows in O(1), and publishes the monotonically tightening threshold to `DynamicTopNBound` so Cellar/Parquet scans skip files and Parts early.
   - When `limit + offset` exceeds the threshold (or heap memory tightens dynamically), execution lowers cleanly to `PhysicalSort + PhysicalLimit`, reusing External Sort multi-way merge without unbounded heap growth.

### 5.5 Window Functions and Large-Partition Spilling

The Window operator orders inputs by `(PARTITION BY, ORDER BY)` and separates zero-buffer streaming frames from spillable buffered frames:

1. **External-Sort-backed partitioning and ordering:**
   - Window expressions sharing identical or prefix-compatible `(PARTITION BY, ORDER BY)` merge into one window stage sorting once;
   - Partitioning and ordering reuse Section 5.4's External Sort, making cross-partition ordering naturally spillable.
2. **Three-tier execution strategy (streaming first, paged spill for large frames):**

| Frame & Function Category | Typical Examples | Memory & Time Complexity | Execution Strategy |
| --- | --- | --- | --- |
| **Streaming O(1) zero-buffer** | `ROW_NUMBER()`, `RANK()`, `DENSE_RANK()`, `LAG(x, k)`, `LEAD(x, k)` (small constant `k`), running aggregates (`ROWS/RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW`) | O(1) or O(`k`) memory | Emits outputs while streaming the sorted partition with zero full-partition buffering; `RANK`/`DENSE_RANK` retain only current peer-group key and count |
| **Sliding incremental / segment-tree frame** | `ROWS/RANGE/GROUPS BETWEEN M PRECEDING AND N FOLLOWING` (moving averages, windowed sums/counts/min/max) | Active frame or paged frame window | Reversible aggregates (`AggregateFunction::supports_retract() == true`, e.g., integer `SUM`/`COUNT`) run O(1) insert + `retract_batch`; non-reversible aggregates (`MIN`/`MAX`, high-precision float `SUM`) use a fixed-fanout (e.g., 64-ary) segment tree for O(log W) range aggregation |
| **Full-partition / oversized buffered frame** | `UNBOUNDED FOLLOWING`, `NTILE`, `PERCENT_RANK`, `CUME_DIST`, wide `RANGE`/`ROWS` sliding frames | Strictly bounded by `QueryBudget` | Organizes partition rows into fixed-size pages (`64 KiB`–`256 KiB`) with a page index; **cold pages outside the active window spill via `SpillManager` and swap back on demand as frame pointers advance** |

3. **Oversized single-partition spill and budget safety:**
   - With `window_spill_enabled = true` (default), paged spilling keeps only the active head/tail frame pages resident so multi-million-row single partitions never OOM (full-partition aggregates perform a streaming pass for the aggregate result followed by a streaming output pass over paged data).
   - If spilling is explicitly disabled or an individual unspillable aggregate state (e.g., a massive single-frame `STRING_AGG`/`ARRAY_AGG`) exceeds limits, `MemoryReservation` fails cleanly with `ErrorKind::ResourceExhausted`.

### 5.6 Controlled Shared Materialization (Materialized CTE & `DelimJoin` Buffers)

Multi-reference CTEs and shared `DelimJoin` outer inputs materialize through a spillable **`PhysicalMaterialize` Sink + multi-cursor `Source`**:

- Producer detaches `BufferPin`/`CachedBlockPin`s and appends `Chunk`s to a shared block list; under memory pressure or `ReclaimRequest`, `SpillManager` spills cold blocks while keeping a compact block directory.
- Independent consumer pipelines stream cursors concurrently with separate filtering/projection.
- When the last consumer finishes or cancels and drops `GlobalState`'s `Arc`, memory blocks and temporary spill files reclaim immediately with zero cross-query result caching.

## 6. DML, Write Path, and Transaction Execution Integration

### 6.1 Unified Write Operator Pipeline (SQL DML, Batch Streams, and `REWRITE`)

All data mutations execute via `brew-exec` write operators on `brew-pipeline`, sharing identical target binding, type casting, NOT NULL / CHECK / primary-key uniqueness validation, default-value population (using `TableDefinition.write_default`, never `initial_default`), and conflict handling:

| Statement / Entry Point | Execution Topology and Key Semantics |
| --- | --- |
| `INSERT INTO t VALUES ...` / `INSERT ... SELECT` / Structured Batch API | Upstream emits normalized `Chunk`s → cast & constraint operator → for PK tables, global uniqueness probe via `TableStorage::batch_lookup` (duplicates abort the whole statement with `ConstraintViolation`) → Cellar write Sink |
| `INSERT ... ON CONFLICT (pk) DO NOTHING / DO UPDATE` | Deduplicates/checks conflicts within the input batch, then calls `TableStorage::batch_lookup` + `batch_fetch` for existing conflicting rows; `DO NOTHING` drops hits; `DO UPDATE` evaluates `SET` and optional `WHERE` guards on hits to emit delete + insert atomically alongside non-conflicting inserts |
| `UPDATE t SET ... WHERE ...` | Scan (`S = 0` linearizable read) filters visible rows and computes updated columns; for PK tables, handles PK modification or cross-partition migration inside a single atomic Head record (old Key/Position DV + new row + PK L0 SST, maintaining exactly 1 visible row per PK globally) |
| `DELETE FROM t WHERE ...` | Scan (`S = 0`) locates target rows; PK tables emit Key Deletion Vectors + PK `Delete` tombstone L0 SSTs; non-PK tables emit Position Deletion Vectors bound to target `FileSeq` and row indices |
| `COPY t FROM ...` | `brew-formats` external source decodes in parallel directly into the exact same validation and write Sink as `INSERT ... SELECT`, committing or rolling back atomically as one statement |
| `REWRITE TABLE t [...]` | **100% reuses Cellar's horizontal/vertical Data Compaction `brew-pipeline` path** ([cellar.md](cellar.md) Section 7.2) at `Background` priority to rewrite historical files under evolved `Schema`/`PartitionSpec`/`SortOrderSpec`/global dictionary via `ReplaceFiles` or atomic full-snapshot replacement—no separate rewrite code path |

### 6.2 Read-Dependent-Write Read/Write Footprint Collection and Serializable Retry (I12)

To uphold [metastore-txn.md](metastore-txn.md) Invariant **I12 (every committed table state is equivalent to executing all accepted writes serially in commit order, with at most 1 live row per primary key)**, read and write operators automatically record both footprints for Cellar Head CAS verification:

1. **Read Footprint collection:**
   - **PK probes and uniqueness checks (including absent keys):** `PhysicalPkLookupScan`, uniqueness checks, and `ON CONFLICT` record **every probed primary key—including keys that did not exist in the snapshot**—preventing concurrent inserts of absent keys from violating serializability.
   - **Non-PK scan predicates and ranges:** `PhysicalTableScan` inside `UPDATE`/`DELETE ... WHERE`, `INSERT ... SELECT`, and explicit transactions records `(TableId, scan_predicate, projected_columns)`; predicates containing `Volatile` functions conservatively record a whole-table read footprint.
2. **Write Footprint collection:**
   - Write operators populate Cellar's tiered Key Footprint (PK Hash Bucket → per-file key `min/max` → sorted 64-bit key digest; small lists inline, large lists in blobs referenced within `H = 128 KiB`) covering all inserted, updated, and deleted keys or file positions.
3. **Head CAS validation and bounded retry/replan:**
   - If the Head advanced since the snapshot, Cellar checks **every** committed record since the snapshot against the footprints: whether any committed write touched a read/write key or modified a row matching the scan predicate in either its before-image (original snapshot) or after-image (winner's new row).
   - Non-intersecting writes (`compatible`) shift `seq` via Buffer Shift and retry CAS directly.
   - Intersecting read-dependent writes (`retryable`): for auto-commit single statements without unreplayable external side effects, the engine retries by re-binding/re-executing against a fresh `S = 0` Head up to `dml_conflict_max_retries` (default `3`, with randomized exponential backoff). Exceeding the retry limit—or any conflict in an explicit transaction that already exposed intermediate reads—deterministically returns **`ErrorKind::WriteConflict`**.

### 6.3 Small vs. Bulk Write Routing and Physical Publication

Write operators route batches cleanly onto Cellar's two native persistence paths (both publishing via the same Head CAS with zero external hot-write log):

| Write Pattern | Routing Criterion | Cellar Persistence & Publication |
| --- | --- | --- |
| **Small / Hot Micro-Batch Writes** | Batch volume below `mem_tier_direct_vortex_bytes` (default `4 MiB`), or high-frequency point inserts/upserts | Buffers in writer-native **Mem-tier** (per-table monotonic `seq`, immediately visible locally) and commits at SQL `COMMIT` via `Writer::prepare_group` group commit: tiny payloads inline directly into Head Log records (within `R = 32 KiB` / `16 KiB` spill bound: 1 Head CAS, zero separate data-file PUTs) and flush to L0 `.vortex` at the next Checkpoint while clearing Shadow in the exact same atomic record (Invariant I16); deletes `<= 4 KiB` inline via `AddInlineDeleteFiles` |
| **Bulk Writes** | `INSERT ... SELECT`, `COPY FROM`, or batches `>= 4 MiB` | Bypasses Mem-tier accumulation, streaming directly in parallel into final-key immutable `data/<table_id>/<write_id>_<n>.vortex` files partitioned/sorted per `PartitionSpec`/`SortOrderSpec` (with synchronous Footer stats & HLL sketches), merged `delete_<uuidv7>.arrow`, and 4 KiB-aligned PK L0 SSTs `index/pk/<file_id>.sst`; after parallel uploads finish, publishes via one Head CAS (acknowledging `COMMIT` strictly after CAS succeeds, Invariant I2) |

### 6.4 Single-Table Transactions, Cross-Table 2PC, and Session State Machine

Query execution strictly adheres to `brew-txn` and [metastore-txn.md](metastore-txn.md) Section 7:

- **Single-table transactions:** Collapse into one atomic Head Log record on the target table (1 Head CAS), providing Read-Your-Writes and commit-order serializability (I12).
- **Cross-table transactions (2PC):** Mutations spanning multiple tables within one persistent attached database execute the 5-step `transactions/<id>/{intent,decision}` 2PC protocol (`intent` → per-table `Prepare` reserving Footprints and Cutoff Cap → `create-if-absent` `decision` → per-table `Resolve` copying decision into each table's Head Log → delete `intent` before deleting `decision`), guaranteeing **write-side all-or-nothing atomicity (Invariant I6)**.
- **Explicitly no cross-table atomic snapshot isolation:** Multi-table reads capture each table's confirmed `(table, commit)` view independently; during the brief window between individual tables' `Resolve` commits, concurrent readers may observe one table updated while another still reflects its prior commit. The query engine never promises cross-table atomic snapshot isolation in any SQL interface or documentation.
- **Cross-database boundary & session state machine:** `TransactionCoordinator` enforces **multi-DB read / single persistent write DB** (session temp tables do not consume the persistent write-DB slot). Inside an explicit transaction, any post-acceptance parse/bind/optimize/execute error or cancellation transitions the session to `Failed` and initiates immediate background rollback freeing snapshots and write reservations until `ROLLBACK` or `COMMIT` (which explicitly reports not committed) returns to `Idle`. Ambiguous storage outcomes return **`ErrorKind::CommitOutcomeUnknown`** and must never be misreported as rolled back or blindly replayed.

## 7. External Formats and Data Import/Export (`brew-formats`)

### 7.1 `brew-formats` Isolation Boundary and Unified `FileFormat` / `FileSource` Integration

`brew-formats` (Layer 3) is the **sole crate in the workspace permitted to pull in `parquet`, `csv`, JSON parsing, and general `arrow` crates as normal dependencies** ([workspace.md](workspace.md) Guardrail #8), keeping `brew-cellar`, `brew-vortex`, and all Layer 0 crates 100% free of heavy format dependencies:

- **Unified data source integration:** Parquet, CSV, JSON/NDJSON, Arrow IPC files, and bare external `.vortex` files all register table functions (`read_parquet`, `read_csv`, `read_json`/`read_ndjson`, `read_arrow`, `read_vortex`) under `brew-common`'s unified `FileFormat`/`FileSource` contract and enter `brew-pipeline` through `PhysicalTableScan` without requiring an AttachedDatabase or Catalog.
- **Shared cache bypass + strict `QueryBudget` control:** Bare external file I/O opens via `FileSystem::open(OpenPurpose::ExternalScan)` directly against `IoManager`, **always bypassing the shared `BufferManager` block cache** (cache routing follows managed ownership, not format). Decode buffers, readahead windows, and export write buffers account strictly through `MemoryReservation` under `QueryBudget`, shrinking readahead and applying `WaitCause::SlowIo` / `WaitCause::OutputBackpressure` backpressure under load.
- **External file consistency caveat:** Bare external files are not protected by Cellar Head Logs or retention window `T`; concurrent external modification, truncation, or deletion during a scan offers no repeatable-read guarantee and fails explicitly with `ErrorKind::Corruption` / `ErrorKind::DataFileUnreadable` upon detecting format or length inconsistency.

### 7.2 Five External Formats: Read Optimization and Streaming Export

| External Format | Read Entry Point & Optimizations | Export Entry Point (`COPY (...) TO`) | Memory & Flow Control |
| --- | --- | --- | --- |
| **Parquet** | `read_parquet(path[, options])`: exact column pruning, Row Group / Page Min-Max & Bloom static pruning, **Runtime Filter pushdown pruning**, Morsel-parallel Row Group scanning, async column-chunk readahead, and direct decoding from Plain/Dictionary/RLE pages into `brew-vector::Chunk` (avoiding redundant Arrow copies) | `COPY (...) TO '...parquet'`: streaming writes by target `row_group_size` with Zstd/Snappy/LZ4/Uncompressed codecs, stats emission, and dictionary encoding | Readahead depth and Row Group buffers capped under `QueryBudget`; readahead shrinks dynamically under pressure |
| **CSV** | `read_csv(path[, options])`: full deterministic quote/escape/delimiter state machine (RFC 4180 + custom options); **parallel byte-chunk splitting** with exact newline boundary alignment when semantically safe, column pruning, sampled schema/type inference (incl. date/timestamp detection), and configurable error-row policies (`on_error = 'fail' | 'skip' | 'null'` with skipped-row telemetry) | `COPY (...) TO '...csv'`: parallel block formatting (order-preserving or high-throughput unordered), supporting `HEADER`, custom delimiter/quote/`NULL` strings, and streaming gzip/zstd compression | Fixed-size streaming chunks (default `4 MiB`); never loads full files into memory |
| **JSON / NDJSON** | `read_json` / `read_ndjson(path[, options])`: streaming line-delimited (NDJSON) and top-level array parsing, parallel newline-aligned chunking, projection pushdown (skipping unreferenced fields), nested `Struct`/`List` decoding straight into `brew-vector`, sampled schema inference, and `on_error` policy | `COPY (...) TO '...ndjson'` / `...json`: streaming serialization of `Chunk`s (including nested `Struct`/`List` and canonical timestamp/Decimal formatting) | Bounded line buffers + max single-object guard (default `64 MiB`) preventing malformed giant-line OOM |
| **Arrow IPC** | `read_arrow(path)` (Arrow IPC File & Stream): streams RecordBatches converting across the `brew-formats::arrow` boundary into `brew-vector::Chunk`; also exposes the standalone in-memory Arrow bidirectional conversion module for external SDK/interop (**explicitly an interchange boundary, never constraining internal compressed layouts**) | `COPY (...) TO '...arrow'`: streaming standard Arrow IPC File/Stream output (LZ4/Zstd frame compression), round-tripping schema, values, and NULLs faithfully | Converts chunk-by-chunk (`8192` rows) without accumulating full Arrow tables |
| **Bare External Vortex** | `read_vortex(path)`: reuses Layer 1 `brew-vortex` reader for Row Group/Part stats pruning, Runtime Filter pruning, and compressed-form mapping while bypassing `BufferManager` per bare-file policy | `COPY (...) TO '...vortex'`: reuses `brew-vortex` writer, defaulting to `interop_strict_standard = true` to emit 100% standard `.vortex` readable by external ecosystems | Streams one Row Group (`122,880` rows) at a time under `QueryBudget` |

**`COPY TO` transactional error boundary (strictly aligned with L1 Section 2):**

- External exported files never participate in Cellar Head Log commits or crash recovery and offer no cross-system atomicity with database mutations.
- If `COPY TO` fails or is cancelled mid-flight, the engine cleans up incomplete external files on a best-effort basis; **if an accepted `COPY TO` fails or is cancelled inside an explicit SQL transaction (`InTransaction`), that explicit transaction still transitions to `Failed` and rolls back in full**.

## 8. Observability, `EXPLAIN` / `EXPLAIN ANALYZE`, Parameter Table, and Verification Matrix

### 8.1 Unified `EXPLAIN` and `EXPLAIN ANALYZE` Structure

`EXPLAIN`, `EXPLAIN ANALYZE`, and historical `system` detailed profiles share the **exact same structured tree (`ExplainNode`) and metric definitions** ([architecture.md](../arch/architecture.md) Sections 5 & 7), supporting human-readable `TEXT` trees and machine-readable `JSON`:

- **`EXPLAIN [LOGICAL | PHYSICAL]`:** Purely static output of the logical or physical plan and Pipeline topology with **zero execution**; displays bound `ColumnId`/physical slot mappings, chosen join tree (including DPccp evaluated pair count and greedy-fallback reason), estimated rows/bytes, access paths, Runtime Filter producer/consumer wiring, and statically pushed predicates.
- **`EXPLAIN ANALYZE`:** Executes the query exactly once and returns live execution profiling identical to the persisted `system` profile:

```text
ExplainAnalyzeReport (shared schema with QueryProfiler & system.query_profiles)
├── QuerySummary: query_id, sql_digest, plan_time_us (parse/bind/opt/phys),
│                 exec_wall_us, total_cpu_us, peak_memory_bytes,
│                 dpccp_pairs_evaluated, dpccp_fallback_reason,
│                 wait_breakdown_us { slow_io, external_input, output_backpressure, mem_reclaim, sched }
├── Pipelines[]: pipeline_id, meta_pipeline_id, priority, max_parallelism,
│                morsels_processed, tasks_spawned, bg_yield_count
└── Operators[] (nested tree):
    ├── identity: operator_id, name, pipeline_id, extra_info (keys/filters/dict_mode)
    ├── cardinality: estimated_rows, actual_rows, estimated_bytes, actual_bytes, chunks_out
    ├── timing: wall_us, self_cpu_us (exclusive of children), wait_us_by_cause
    ├── memory_and_spill: peak_mem_bytes, spill_triggered, spill_partitions,
    │                     spill_bytes_written, spill_bytes_read, spill_files_count,
    │                     skew_heavy_hitters_handled
    ├── cellar_scan (Scan / PK Lookup operators only):
    │   ├── snapshot_commit, view_lag_s, confirm_head_us
    │   ├── files_total, files_pruned_partition, files_pruned_stats, files_pruned_rf, files_pruned_3gram
    │   ├── parts_total, parts_pruned_stats, parts_pruned_rf, parts_late_skipped
    │   ├── dv_files_applied, dv_inline_applied, rows_filtered_by_dv, mem_tier_rows_read
    │   └── pk_sst_probes, pk_bloom_negatives, pk_data_blocks_read
    └── vector_telemetry: fallback_count, fallback_rows, dict_passthrough_batches, dict_fallback_batches
```

### 8.2 Core Configurable Parameters and Default Thresholds

| # | Parameter | Default | Scope | Purpose and Tuning Guardrails |
| --- | --- | --- | --- | --- |
| 1 | `optimizer_dpccp_max_leaves` | `14` | Runtime-tunable | Max relation leaves in an inner-join subgraph for exhaustive DPccp (aligned with BrewDB `main`; larger regions fall back to greedy) |
| 2 | `optimizer_dpccp_max_conditions` | `64` | Runtime-tunable | Max search conditions (including implied equivalence edges) accepted by DPccp |
| 3 | `optimizer_dpccp_max_pairs` | `100000` | Runtime-tunable | Deterministic candidate-pair evaluation cap for DPccp (never wall-clock time, guaranteeing 100% deterministic plans) |
| 4 | `optimizer_join_byte_weight_alpha` | `0.25` | Runtime-tunable | Row-width byte weight relative to intermediate row count in join cost scoring |
| 5 | `optimizer_metadata_exact_enabled` | `true` | Runtime-tunable | Enables metadata-only `COUNT(*)`/`MIN`/`MAX` short-circuit strictly when `exact == true` with zero unapplied DV/Mem-tier delta |
| 6 | `runtime_filter_enabled` | `true` | Runtime-tunable | Enables Hash Join Build→Probe Runtime Bloom + Min/Max Filter pushdown |
| 7 | `runtime_filter_max_build_rows` | `2000000` | Runtime-tunable | Max Build rows for constructing a Runtime Bloom Filter; exceeding disables Bloom while retaining lightweight Min/Max |
| 8 | `hash_join_initial_partitions` | `64` (power of 2) | Runtime-tunable | Initial Radix partition count for Partitioned Grace Hash Join |
| 9 | `hash_agg_local_bypass_ratio` | `0.10` (10%) | Runtime-tunable | Minimum local pre-aggregation reduction ratio below which Stage 1 bypasses directly to Radix partitioning |
| 10 | `spill_max_recursion_depth` | `3` | Runtime-tunable | Max recursive salted re-partitioning depth for skewed Hash Join / Hash Agg spills before switching to chunked fallback |
| 11 | `topn_max_heap_rows` | `100000` | Runtime-tunable | Max `limit + offset` for bounded-heap `PhysicalTopN`; larger limits degrade cleanly to `External Sort + Limit` |
| 12 | `window_spill_enabled` | `true` | Runtime-tunable | Allows oversized single-partition Window frame buffers to spill pages deterministically via `SpillManager` |
| 13 | `dml_conflict_max_retries` | `3` | Runtime-tunable | Max automatic re-plan/re-execute retries against fresh `S = 0` Head for auto-commit read-dependent writes hitting retryable `WriteConflict` |
| 14 | `mem_tier_direct_vortex_bytes` | `4194304` (`4 MiB`) | Runtime-tunable | Byte threshold above which bulk writes bypass Mem-tier and stream directly into final-key immutable `.vortex` files |
| 15 | `external_csv_chunk_bytes` | `4194304` (`4 MiB`) | Runtime-tunable | Parallel scan split size and streaming backpressure unit for `brew-formats` CSV/NDJSON |
| 16 | `external_json_max_object_bytes` | `67108864` (`64 MiB`) | Runtime-tunable | Single JSON/NDJSON object size cap preventing malformed giant lines from exhausting `QueryBudget` |

### 8.3 Complete Verification and Benchmark Matrix

All verification suites below must pass independently in automated regression and benchmark pipelines (all performance claims must be empirically validated on fixed hardware, datasets, and complete suites per L0/L1):

| # | Verification Suite | Test Construction, Workload, and Fault Injection | Pass Criteria |
| --- | --- | --- | --- |
| **1** | **Join Ordering Benchmark & Deterministic Budget Verification** | Construct three graph topologies: **Star (6–14 tables, incl. TPC-H & JOB subsets)**, **Chain (6–16 tables)**, and **Dense/Clique (8–14 tables, including cases hitting the `100,000`-pair cap and `>14` leaves)**; record plan time, peak planner memory, estimated vs. actual intermediate rows, and total execution time; repeat 20× under injected CPU noise | ① 100% byte-identical logical/physical plans across all 20 runs including budget-exhausted topologies (zero wall-clock nondeterminism); ② never introduces more cross products than the original tree; ③ complex star/snowflake queries (e.g., TPC-H Q5/Q9) pick optimal bushy/selective-first join trees with major intermediate-row and runtime reductions; ④ `>14` leaves or `>100,000` pairs degrade cleanly to greedy with strictly bounded planner memory |
| **2** | **Multi-File Heterogeneous Dictionary + Mem-tier Mixed Grouping & Join Correctness** | Construct one table spanning mixed sources: ① File 1 local `Dict` (`"a"->0, "b"->1`); ② File 2 local `Dict` / `SHARED_DICT` (`"b"->0, "a"->1`, same raw codes with flipped values and `is_stable == true`); ③ Files 3–4 sharing same-generation append-only `global_dictionary_v1`; ④ writer Mem-tier & Head Log inline rows (`StringView`/`Flat` with `"a"`, `"c"`, `NULL`). Run `GROUP BY`, `DISTINCT`, multi-table `INNER/LEFT/ANTI JOIN`, and `COUNT(DISTINCT)` against a forced-`Flat` reference | ① 100% row-for-row, count, and NULL-group equivalence with forced-`Flat` reference; ② heterogeneous per-file `Dict`/`SHARED_DICT` and Mem-tier mixes automatically fall back to decoding or unified re-encoding (`dict_fallback_batches > 0` in `EXPLAIN ANALYZE`, zero raw-code mismerge); ③ same-generation append-only `global_dictionary_v1` files hit direct code pass-through (`dict_passthrough_batches > 0`) |
| **3** | **Tight `QueryBudget` Forced Spill Equivalence & Peak Memory Cap** | Tighten per-query `QueryBudget` to `5%–15%` of input size (forcing multi-partition spill and multi-pass merges) across: ① **Hash Join** (all 8 join kinds, outer unmatched rows, and 50% single-key extreme skew); ② **Hash Aggregation & `DISTINCT`** (high cardinality + `GROUPING SETS` + `COUNT(DISTINCT)`); ③ **External Sort & large-`N` Top-N** (multi-column `ASC/DESC`, `NULLS FIRST/LAST`, mixed short/long strings); ④ **Window Functions** (huge single-partition `ROWS`/`RANGE`/`GROUPS` sliding frames and `UNBOUNDED FOLLOWING`); ⑤ **Materialized CTE**; combine with mid-flight cancellation and temp-disk write fault injection | ① 100% row- and order-equivalent results compared to in-memory runs; ② peak managed memory strictly within `QueryBudget`, never encroaching on `8% ReservedHeadroom`, zero OOM; ③ `EXPLAIN ANALYZE` accurately reports `spill_bytes_written`/`spill_bytes_read`/`spill_files_count`; ④ zero leaked temp files and zero lingering reservations after completion, error, or cancellation |
| **4** | **Correlated Subquery Decorrelation Edge-Case Matrix** | Cover every tricky SQL semantic boundary: ① `EXISTS`/`NOT EXISTS` with `NULL` outer correlated keys; ② `IN`/`NOT IN` with empty RHS, `NULL` in RHS, `NULL` LHS, in `WHERE` vs. `SELECT` vs. `OR`; ③ correlated scalar aggregates (`COUNT(*)`/`COUNT(c)`/`SUM`/`AVG` on unmatched outer rows plus `HAVING`); ④ non-aggregate scalar `SingleJoin` (0 rows → `NULL`, 1 row → value, 2+ rows → `ConstraintViolation`); ⑤ 3-level nested correlation and correlated `LIMIT`; differential-test against a pinned DuckDB baseline | All logical plans eliminate correlated nested loops via `DelimJoin`/`DelimGet`/`MarkJoin`/`SingleJoin`; values, column names, types, and error categories match the reference baseline 100% |
| **5** | **Cellar Scan Consistency, DV, PK-LSM-SST, and Deadline `T` Fault Injection** | ① Compare replica `S = 1 s` vs. linearizable/write `S = 0` and inject Head GET stall `> G = 10 s`; ② mix `.vortex` + external/inline Key/Position DVs + Mem-tier + Head Log inline rows + cross-partition PK moves, comparing `PhysicalTableScan`, `PhysicalPkLookupScan`, and optional `3-gram` pruning; ③ test `exact == true` metadata short-circuit and verify automatic disablement when unapplied DV or Mem-tier rows exist; ④ advance simulated clock past retention `T = 1 h` and inject missing/ETag-mismatched data/DV/SST objects; ⑤ run two crossing `UPDATE ... WHERE` writes to test I12 Read/Write Footprint conflict detection | ① `G` expiry returns `Timeout`, past `T` returns **`QueryExpired`**, missing/corrupt objects return **`DataFileMissing`/`DataFileUnreadable`/`Corruption`**, **zero silent partial results**; ② PK lookup absent-key Bloom rejection `> 99%` and 100% scan equivalence; ③ never short-circuits metadata when `exact == false` or DV/Mem-tier delta is present; ④ write-skew pairs are caught by footprints and serialized per I12 or rejected with `WriteConflict` |
| **6** | **External Formats (Parquet/CSV/JSON/Arrow/Vortex) Roundtrip & Streaming Memory Cap** | ① Run full `COPY TO -> read_* -> INSERT INTO -> COPY TO` roundtrips across Parquet, CSV (multi-line quotes/escapes and `fail`/`skip`/`null` error policies), JSON/NDJSON (nested `Struct`/`List`), Arrow IPC, and bare standard `.vortex` covering all supported types and NULLs; ② stream-scan and export single Parquet/CSV/NDJSON files `10×` larger than `QueryBudget`; ③ cancel an accepted `COPY TO` inside an explicit SQL transaction | ① 100% schema, value, and NULL roundtrip fidelity across all 5 formats; Parquet column/Runtime Filter pruning verified; bare external files confirmed bypassing shared `BufferManager`; ② `10×`-budget files complete streaming strictly below `QueryBudget` while `brew-cellar` static dependency tree remains free of `parquet`/`csv`/`arrow`; ③ cancelled `COPY TO` cleans up partial external output best-effort and moves the explicit transaction to `Failed` with full rollback |
