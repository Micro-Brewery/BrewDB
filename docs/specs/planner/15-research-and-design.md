# Research and design rationale

This chapter retains the primary sources that motivated the two September designs. Their reported systems and workloads are not current brewdb measurements. Unverified search summaries, stale code-size inventories and numerical extrapolations are not carried forward as implementation claims.

## 15.1 Reduction and join robustness

| Source | Question it informs | Boundary |
| --- | --- | --- |
| [Predicate Transfer: Efficient Pre-Filtering on Multi-Join Queries](https://arxiv.org/abs/2307.15255) | Propagating membership across multiple joins | Bloom approximation is not exact reduction |
| [Debunking the Myth of Join Ordering](https://arxiv.org/abs/2502.15181) | LargestRoot schedules and SafeSubjoin | General cyclic queries do not inherit the acyclic guarantee |
| [Yannakakis+](https://qichen-wang.github.io/files/yannakakis+.pdf) | Practical semijoin rewrites and reduced work | Reported improvements depend on workload and admitted rewrites |
| [Parachute](https://www.vldb.org/pvldb/vol18/p3299-stoian.pdf) | Precomputed information passing | Stored structures have maintenance, space and relationship assumptions |
| [RPT+](https://people.iiis.tsinghua.edu.cn/~huanchen/publications/rpt+-vldb26.pdf) | Dynamic filtering and cost control | A proposed dynamic scheduler is not current brewdb behavior |
| [I Can't Believe It's Not Yannakakis](https://www.vldb.org/cidrdb/papers/2026/p29-zhao.pdf) | Production runtime-filter placement | Approximation depends on the representation, not the word bitmap |

The resulting planner contract is in [predicate transfer](08-predicate-transfer.md). Correct the former claims explicitly: SafeSubjoin checks intermediate-size safety of join orders, gamma-acyclicity is narrower than alpha-acyclicity, and exact edge membership does not remove the need for a valid complete schedule.

## 15.2 Search and cardinality

DPccp, Moerkotte and Neumann's VLDB 2006 connected-subgraph enumeration, motivates the current bounded search. DPhyp, their SIGMOD 2008 hypergraph extension, motivates a possible extension to more complex legal regions. Stoian and Kipf's DPconv motivates considering cost recurrence requirements before replacing enumeration.

These are different algorithms with different admissible structures and costs. [Join ordering](07-join-ordering.md) identifies the one implemented here and its limits. [Statistics](06-cardinality-and-cost.md) separates measured facts, estimates and proof-based rewrites.

The Join Order Benchmark and later optimizer retrospectives motivate measuring intermediate sizes and estimation tails. They do not justify declaring join ordering solved on inputs that have not received full reduction.

## 15.3 Representation and compilation

| Source | Retained design question |
| --- | --- |
| [Compiled versus vectorized queries](https://db.in.tum.de/~kersten/vectorization_vs_compilation.pdf) | Which work benefits from fewer instructions or better latency hiding? |
| [Excalibur](https://www.vldb.org/pvldb/vol16/p829-boncz.pdf) | How can execution alternatives share a useful intermediate representation? |
| [Declarative Sub-Operators](https://www.vldb.org/pvldb/vol16/p3461-jungmair.pdf) | Which primitives can be lowered and tested independently? |
| [Incremental Fusion / InkFuse](https://www.cs.cit.tum.de/fileadmin/w00cfj/dis/papers/inkfuse.pdf) | How much fusion can avoid per-query compilation cost? |
| [TPDE](https://arxiv.org/abs/2505.22610) | What compile-time/code-quality tradeoff does a fast backend provide? |

The September inference that a fixed-layout ablation bounds the value of compilation for brewdb is not retained. Code, layout, fusion and algorithm changes interact. Compare concrete implementations with end-to-end latency and retained state. The direct backend is implemented; it is no longer a speculative future tier. [Current specialization](17-specialization.md), [compiler design](../compiler/00-README.md)

## 15.4 State, spilling and SQL semantics

[Global Hash Tables Strike Back](https://arxiv.org/abs/2505.04153) motivates measuring shared versus partitioned aggregation rather than hardcoding a universal winner. [Saving Private Hash Join](https://www.vldb.org/pvldb/vol18/p2748-kuiper.pdf) motivates runtime memory decisions and examining latency around spill thresholds.

[On the Vexing Difficulty of Evaluating IN Predicates](https://www.vldb.org/cidrdb/papers/2026/p3-birler.pdf) motivates treating nullable membership and mark joins as semantic algorithms, not replacing them with ordinary anti joins.

These sources inform [physical choices](10-physical-planning.md), [runtime decisions](09-runtime-filters-and-adaptivity.md) and [subquery lowering](05-subquery-unnesting.md). A source citation is not a substitute for a concrete admission check and a fallback test.

## 15.5 How to add evidence

A new research-driven proposal names the relevant result, the conditions needed for it and the implementation point it changes. Numerical claims retain the original workload, system versions and measurement conditions.

A brewdb performance claim additionally requires exact candidate and baseline identities, runner configuration, per-query medians and IQRs and raw artifacts. Put measured investigations under [perf](../perf/README.md); keep unresolved proposals in [remaining work](13-the-plan.md).
