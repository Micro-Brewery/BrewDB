# Join ordering

## 07.1 Current search

`JoinOrder` extracts eligible inner-join and cross-product regions, builds their predicate relationships and searches using cardinality estimates. It computes a greedy candidate and uses bounded DPccp enumeration for suitable smaller regions. The current limits are 14 relations and 100,000 scored pairs. [Implementation and limits](../../../crates/brew-logical-planner/src/optimizer/order.rs)

These are work bounds, not a configurable wall-clock deadline. The documentation must not describe DPhyp, DPconv or a random left-deep default as implemented policy.

## 07.2 Regions and equivalence classes

Relations are leaves of the reorderable region. Predicates identify which leaf sets can be joined. Equality classes expose implied edges without requiring every pairwise equality to be written in SQL.

Outer, semi, anti, dependent and other semantic barriers cannot be treated as arbitrary inner joins. A condition reading an unavailable correlated binding or a leaf with no usable row estimate can cause the pass to decline. Keep the original valid plan when the search lacks the required information.

The graph-theoretic notion of a tree is not enough for a join tree: every attribute's participating relations must remain connected. This distinction matters for [reduction scheduling](08-predicate-transfer.md).

## 07.3 Objective and fallback

The search scores produced intermediate rows. The original order is evaluated with the same measure, and a replacement must improve it. Candidates that introduce more cross products than the original region are refused.

Greedy remains available when DP enumeration cannot run within its bounds. This is not a guarantee that the chosen order is truly fastest: every candidate still depends on estimates, and memory footprint, layout and cache behavior are not fully modeled by intermediate rows.

Missing estimates must not be filled with invented exact counts merely to permit enumeration. [Statistics](06-cardinality-and-cost.md)

## 07.4 DPccp, DPhyp and DPconv

DPccp enumerates connected subgraph/complement pairs rather than all subset pairs. The current implementation uses this bounded search for eligible regions.

DPhyp extends enumeration to hypergraphs and can express more complex reorderability constraints. It remains future work here. Any extension must preserve outer-join and dependency legality, not merely add predicates to a cost calculation.

DPconv is a research alternative with requirements on the cost recurrence. It is not a drop-in replacement for every cost function or semantic join region. Consider it only after a measured planning-time bottleneck on supported shapes. [Primary references](15-research-and-design.md)

## 07.5 What reduction changes

Reducing input relations can make join order less sensitive to estimation errors. Runtime filters and exact graph reductions already help some queries; a general complete RPT schedule is not implemented for every region.

Do not replace bounded search with a weaker heuristic on the assumption that every input is fully reduced. Even after exact full reduction, some alpha-acyclic queries need safe subjoin orders; general cyclic queries have no corresponding RPT guarantee. [RPT and SafeSubjoin](08-predicate-transfer.md)

## 07.6 Scope and verification

The design retains named rewrites and dedicated local search, without a Cascades memo or a learned plan selector. Revisit search breadth only with planning-time and end-to-end evidence.

Tests should cover equivalent predicates, original-order retention, unavailable statistics, semantic barriers, disconnected regions and exhausted budgets. For a performance investigation, retain per-node estimates and actual rows, planning time, memory and intermediate sizes. A lower estimated score alone is not a measured improvement. [Verification](12-explain-and-testing.md)
