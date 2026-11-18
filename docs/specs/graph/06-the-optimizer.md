# 6. The optimizer

This is the graph-layer design from September. The current optimizer has catalog facts, bounded DPccp join ordering, runtime filters and specialized exact reduction. The consolidated [planner](../planner/00-README.md) identifies implemented coverage; the passes and gates below are design contracts where not yet implemented generally.

## 6.1 The decision, in the order it is made

Four passes, each of which can decline and leave the plan as it was.

**Pass one: annotate.** Walk the plan and mark, for every output of every node, whether it still carries a base table `rid`, per document 05 section 5.1. This pass is mechanical, has no cost model in it, and is the precondition for everything after it. It belongs in `crates/brew-plan` beside the other plan properties rather than in the optimizer, so that it is maintained by whoever adds a node rather than by whoever remembers.

**Pass two: match relationships.** For each equi-join, look up whether a verified relationship exists between the two columns and whether its link is built. Record the match on the join node with the direction and the cardinality. Still no cost model: this pass only discovers what is available.

**Pass three: reduce.** Build the join graph, choose a reduction schedule, and insert the reduction operators. Section 6.5.

**Pass four: rewrite joins.** Turn the joins whose links survived the reduction into link joins, and choose the build side for the rest. Section 6.4.

The ordering matters. Reduction comes before join rewriting because a reduction changes the cardinalities the join decision is made against, and because a reduction that ran is often enough that the join after it does not need to be a link join at all.

## 6.2 The statistics this needs, and where they come from

Exactly four numbers per relationship, all of them recorded at build time in the section header per document 03 section 3.3 and therefore exact rather than estimated: the child row count, the parent row count, the number of child rows with no parent, and the maximum degree. From those, the join's output cardinality for an inner link join is exact, it is the child row count minus the unmatched count, which is a strictly better position than any cost model this project will have for a long while, and it is worth noticing that this is a side effect of storing the join rather than an additional feature.

`../stats/07-graph-statistics.md` adds five more facts of the same kind and the same cost, computed inside the same build: the degree distribution, which is what decides whether factorization pays and whether a backward traversal parallelises by parent or by edge; the measured gather locality, which replaces section 6.4's plan-time approximation of the link-versus-hash crossover; and the uniqueness and totality certificates, which license join elimination.

All four cross the interface as `Fact` values with class `Exact` and provenance `LinkHeader`, per `../stats/02-the-catalogue.md` section 2.1.1, and so does the output cardinality derived from them. That is worth being fussy about at the boundary. An exact join cardinality is the single most valuable number in the whole catalogue, because join cardinality is where every cost model in the literature goes wrong by orders of magnitude, and handing it to the planner as a bare number would let it be mistaken for an estimate two layers later. It has to arrive carrying its class, and the physical planner's cost comparison has to be able to see that one side of the comparison is not a guess.

What is still estimated is the selectivity of a predicate on the parent table, which decides whether a reduction pays. Three sources, in order of quality. The frequency synopses of `../storage/05-statistics-and-certificates.md`, which are exact for leading values and carry a certified bound for the rest. The zone maps, which bound a range predicate per part and so bound a selectivity by counting the parts that survive. And a default, which is a guess, and which is recorded as a guess in `EXPLAIN` so a bad plan is attributable.

## 6.3 The floor

`../02-the-goal.md` states that no query may be slower than DuckDB, ever, on any suite. Applied here that becomes a rule with teeth: **the graph path is taken only where the plan without it is still available and the fallback is cheap.**

That rules out one class of decision entirely, which is a reduction whose cost cannot be bounded before it runs. It permits the rest because of three properties. A link join's cost is bounded by the child row count, which is known exactly. A reduction's cost is bounded by one pass per edge, which is known exactly. And both degrade at runtime: a reduction that has processed a third of its input and removed nothing can stop, keep the `Full` bitmap of section 4.3, and cost only the third it did. That last one is adaptivity in the sense of `../engine/12-adaptivity.md` and it is the cheapest possible version of it, because the thing being adapted is a filter that is allowed to be incomplete.

## 6.4 Choosing between a link join and a hash join

The link join wins when the parent's projected columns are few and the gather is local. The hash join wins when the parent is small enough that its hash table is cache resident and the link join's gathers are random over a parent that is not. The crossover is a memory hierarchy question, and the plan-time approximation is:

- Parent fits in the last level cache after projection: hash join. A dimension table of twenty five nations is not worth a link.
- Parent does not fit, child is clustered by the parent `rid`, so the gathers are ascending: link join.
- Parent does not fit, child is not clustered: measure. This is the case the default has to be chosen for and the default is the link join when the projected parent width is under thirty two bytes and the hash join otherwise, with both numbers settings and both defaults owed a measurement in document 09 section 9.3.

A semi or anti join over a verified relationship is always the link join, because it never touches the parent at all.

## 6.5 Scheduling the reduction

Given the join graph after pass two, decide which edges to reduce and in what order.

The full algorithm is the Yannakakis shape: build a valid join tree, pass semijoins bottom up and top down, then join. RPT's LargestRoot constructs a maximum spanning tree whose weights count shared join attributes; SafeSubjoin checks intermediate-size safety of candidate join orders. Exact membership does not remove the need for a valid tree and complete schedule. Current brewdb's Consistent MIN/MAX reducer uses its own GYO-based tree construction and exact key sets; there is no general LargestRoot/SafeSubjoin scheduler across all joins. [Reduction coverage and guarantees](../planner/08-predicate-transfer.md)

What brewdb adds is a gate, because a full reduction on a query where everything joins is pure overhead. Three tiers:

**Always reduce an edge whose parent side has a predicate on it.** This is nearly free and it is where the wins are. TPC-H has a filtered small table on almost every query that joins.

**Reduce an edge with no predicate only if an adjacent edge's reduction removed more than a threshold fraction**, default half. This is the propagation that turns a filter on `region` into a filter on `lineitem`, and gating it on the previous edge's observed effect means the chain stops as soon as it stops paying. The threshold is observed at runtime, not estimated at plan time, which means this decision is made by the executor with the optimizer having only laid out the option.

**Never reduce an edge whose child is smaller than a threshold**, default one hundred thousand rows, because the pass costs more than the join.

The learned gating in the selective-Yannakakis work reports 4.4x end-to-end on DuckDB and is the obvious next step; it is not scheduled, because a learned model is a dependency and a component with no measurements behind it yet, and the runtime-observed threshold above gets a large fraction of the same effect with none of the machinery. Document 11 keeps it open.

## 6.6 Join order

Complete reduction can make safe join orders less sensitive to estimates. Exact edge filters alone do not give that result, and general cyclic queries do not inherit the acyclic guarantee. brewdb already uses bounded DPccp with greedy fallback; it must not weaken that policy on the assumption that every input was fully reduced.

Evaluate additional reduction and search work against the existing implementations, recording exact-path coverage, intermediate sizes and per-query time. The current policy and remaining search work are specified in [join ordering](../planner/07-join-ordering.md).

## 6.7 What `EXPLAIN` has to show

Per join: whether a relationship was found, whether its link was built, whether the `rid` survived, which algorithm was chosen, and for the ones not chosen, the reason. Per reduction: the edge, the estimated and the observed removal fraction, and whether it stopped early. Per scan: how many parts the reduction's zone map skipped.

Every one of those is a number the operator already has, and the reason to insist on all of them is that this layer's failure mode is silence. A hash join that is slow is visibly a hash join. A link that was not used because a projection dropped the `rid` two nodes up looks exactly like a link that does not exist, and without the reason in the plan output nobody finds it.
