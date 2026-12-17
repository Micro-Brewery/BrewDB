# Predicate transfer and exact reduction

## 08.1 Problem and mechanism

A poor cardinality estimate can select joins that create a large intermediate result and discard most of it later. Predicate transfer uses qualifying join-key sets to filter related inputs before those expensive joins. Filters can travel across several relations even when the original predicate appears on only one.

For example, a predicate on customer first yields qualifying customer keys. Those keys restrict orders; surviving order keys then restrict lineitem. A backward pass can also remove customers or orders that have no partner further along the query. This is a query-wide scheduling problem, distinct from a filter emitted by one hash join.

The classic basis is Yannakakis: on an alpha-acyclic join query, exact semijoins from leaves to root and then root to leaves on a valid join tree remove dangling tuples. Normal joins then run on the reduced inputs. Predicate Transfer uses Bloom filters to make those membership checks cheaper, retaining false positives that the real joins subsequently reject. [Yannakakis and PT background](https://arxiv.org/html/2502.15181v1#S2), [Predicate Transfer](https://arxiv.org/abs/2307.15255)

## 08.2 RPT scheduling

Robust Predicate Transfer adds LargestRoot and SafeSubjoin. They address different sources of intermediate blowup. [RPT algorithms](https://arxiv.org/html/2502.15181v1#S3)

LargestRoot builds a maximum spanning tree of the weighted join graph. An edge's weight is the number of shared join attributes after equality normalization, not an estimated join cost. It starts at the largest relation; ties favor larger incoming relations. For an alpha-acyclic query, the resulting tree has the running-intersection property: relations containing each attribute form a connected subtree.

The forward schedule processes children before parents, so selective inputs can narrow a large relation before it builds its outgoing filters. The backward schedule propagates the root's surviving restrictions toward the leaves. Merely orienting every edge from a smaller relation to a larger one can fail to pass a predicate from one branch to another.

Exactness and scheduling are independent obligations. Even an exact bitmap on each edge does not establish full reduction if the tree is invalid, a direction is missing or a necessary step was skipped.

## 08.3 SafeSubjoin and the guarantee

SafeSubjoin checks whether a proposed subjoin can be connected in some valid join tree. It first builds the subjoin's maximum spanning tree, extends that tree across the full query and checks whether the extension is still a maximum spanning tree. Its role is to avoid an intermediate join that expands beyond what the final result needs.

It is not the rule for deciding whether pushing a predicate across an outer or single join preserves SQL results. Those semantic admission checks are separate and remain mandatory.

Gamma-acyclic queries are a subset of alpha-acyclic queries. After full exact reduction, their connected binary join orders are safe. An alpha-acyclic query outside that subset can still have unsafe orders; general cyclic queries can benefit from RPT but do not inherit the same robustness guarantee. Bloom approximation retains residual work, so exact full-reduction bounds must not be asserted literally for arbitrary Bloom-filtered data. [Definitions and SafeSubjoin](https://arxiv.org/html/2502.15181v1#S3.S2)

## 08.4 Physical filtering

For a reduction `R semijoin S`, build membership from S's qualifying join keys, probe it with R, retain possible matches and derive any next-hop filters from R's surviving rows. Composite keys require a membership representation that preserves the relevant key tuple.

The paper's DuckDB prototype inserts CreateBF and ProbeBF operators around scheduled inputs. CreateBF buffers chunks and constructs filters; ProbeBF performs vectorized membership tests and updates the selection. This is a research implementation, not evidence that every upstream DuckDB release runs the complete algorithm. [Prototype integration](https://arxiv.org/html/2502.15181v1#S4), [source](https://github.com/embryo-labs/Robust-Predicate-Transfer)

Blocked Bloom filters reduce random memory accesses. The filter's sizing, hash scheme and false-positive rate are implementation and workload choices, not universal constants. Reuse compatible key hashing only when its equality and null rules match the join.

## 08.5 What brewdb implements

| Path | Planner and runtime | Scope |
| --- | --- | --- |
| Build-side runtime restrictions | `Sideways` wired by construction | Eligible joins and reachable scans after build completion |
| Key-reach and semi rewrites | `reach`, `keys`, `semi` | Push restrictions into otherwise unreachable scans or grouped inputs |
| Stored graph reduction | Graph links, key maps and row sets | Eligible verified relationships and preserved row identity |
| Exact two-sweep reducer | `ConsistentExtremes`, `Reducer`, executor `consistent` | Eligible ungrouped MIN/MAX queries over acyclic integer equijoins |

The last path can avoid materializing the join entirely because MIN/MAX do not depend on how many partners duplicate a surviving value. It does not apply that reasoning to SUM or COUNT. The optimizer constructs a join forest using its GYO-based implementation, and the executor uses exact integer sets, with dense bitmaps and a hash set for keys outside the dense range. It is not an implementation of a general LargestRoot/SafeSubjoin Bloom scheduler. [Admission and tree](../../../crates/brew-logical-planner/src/optimizer/consistent.rs), [plan contract](../../../crates/brew-logical-planner/src/plan/reducer.rs), [execution](../../../crates/brew-physical-planner/src/operators/consistent/reduction.rs)

Rows are normally scanned children first. The upward sweep filters while scanning and publishes key sets to parents. The downward sweep revisits retained rows along paths needed by the requested extremes. The implementation also supports specific trailing-leaf schedules and late fetch of extreme values; those have explicit contracts and must not be replaced by an assumption that every input is reread twice.

Graph membership can be exact without a Bloom false-positive rate. That proves membership on the eligible edge; complete query reduction still requires the valid schedule and applicable semantics. General joins without stored links can also use exact key sets, as the consistent reducer demonstrates. [Graph reduction tests](../../../crates/brew/tests/reduction.rs), [consistent tests](../../../crates/brew/tests/consistent.rs)

## 08.6 Work remaining

A general transfer planner would extract eligible regions, normalize equality classes and composite keys, construct a valid schedule, check join-order safety where required and express dependencies in plan data. Admission must account for outer joins, anti and single joins, null-safe equality, volatile expressions, limits and aggregation barriers.

It should choose per-edge membership from exact key sets, verified graph row sets and Bloom filters according to domain, coverage and cost. Stored links are an option, not a prerequisite for exact reduction. The existing specialized reducer and runtime filters are starting points, not proof that this general planner already exists.

The baseline ordinary plan must remain available. Per-query evidence must include reduction work, intermediate rows and output size; no fixed speedup is promised by a bitmap or a paper result.

## 08.7 Gating and safe abandonment

A scheduled pass costs scans, filter construction and possible materialization. A single-table query has no transfer work. Small or weakly selective regions may be better served by ordinary joins and their existing runtime filters.

A relation with no local predicate can still be selective because an earlier reduction removed keys, or because unmatched rows exist. Therefore absence of a local predicate is not a sufficient rule for skipping every outgoing edge.

A membership filter built from only a prefix of its producer is unsafe: it can reject keys that occur later. A safe abort discards that incomplete filter and falls back to no restriction, or stops applying an already complete filter to remaining probe rows. A partial bitmap must not be mistaken for the full qualifying set.

Abandonment may weaken a prefilter before a real join because false positives are allowed there. It may not weaken the exact `Consistent` reducer while still using its survivors as the final MIN/MAX answer. That would remove the proof that made eliminating the join valid.

## 08.8 Diagnostics and measurement

For each edge, record eligibility, key representation, direction, filter size, rows tested and retained, skipped parts and any fallback. Distinguish a predicate merely wired from one that was actually consumed.

Correctness checks compare ordinary execution with each admitted reduction path, including nulls, duplicate keys, missing partners, stale links, empty results and cyclic rejection. Performance checks include cases where almost every row matches, so overhead is visible. Use separate counters for bytes read and rows removed; filtering after decoding is different from skipping a page. [Testing](12-explain-and-testing.md), [measurement workflow](14-checklist.md)
