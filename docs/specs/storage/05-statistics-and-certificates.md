# Statistics, order facts and certificates

## 05.1 Scope and use

Storage supplies row counts, bounds, null counts, summaries, dictionaries and optional statistics sections. A consumer must know the data generation and row coverage to which a fact applies.

The shared `Stat<T>` interface separates known values with class/provenance from Unknown. Answer, Decide and Enable uses have different evidence requirements. A guess may choose an equivalent plan but must never become an exact SQL answer or a pruning proof. [Shared type](../../../crates/brew-common/src/stat.rs), [planner contract](../planner/06-cardinality-and-cost.md)

## 05.2 Stripe and part ranges

Stripe metadata stores column bounds and null information. Finer per-column part-range pages permit more selective skipping without reading unrelated columns' range data. The column's type and comparison semantics determine whether a bound is usable. [Ranges](../../../crates/brew-storage-cask/src/ranges.rs), [zone exposure](../../../crates/brew-storage-cask/src/zones.rs), [storage predicates](../../../crates/brew-storage/src/zone.rs)

A bound can prove that no value in a range satisfies a predicate. It does not prove that every retained row matches. Missing or incomparable bounds keep the range for ordinary evaluation.

An outward or truncated string bound can be safe for skipping while being unsafe as the exact MIN or MAX answer. Exact extremes require their own evidence.

## 05.3 Summaries and sketches

Native summary construction connects `brew_storage::stats` payloads to table columns. Summaries can include counts, widths, extrema, distinct information, ordering and sketches. Class follows what was actually counted or proved; an overflowing sketch is not Exact merely because it was built during writing. [Native builders](../../../crates/brew-storage-cask/src/stats.rs), [statistics payloads](../../../crates/brew-storage/src/stats/mod.rs)

Some exact numeric aggregates and distinct counts have additional catalog or directory representations. Consumers use those concrete interfaces, not an assumed complete histogram for every column. Applicable quantiles and samples inform estimates without licensing exact answers. [Native interfaces](../../../crates/brew-storage-cask/src/lib.rs)

## 05.4 Certified frequency prefixes

A retained frequency list can hold exact counts for selected values plus an upper bound on omitted values. For an admitted count-ordered TopN, the consumer may answer from those leaders only when the required boundary, including offset and tie/order rules, is proved against omitted values. Otherwise it falls back.

Bounded candidate selection can nominate heavy values, but approximate candidate counters are not SQL results. Exact recounting and a valid omitted bound are essential. The retained design uses bounded candidates rather than storing an unbounded histogram of a high-cardinality column. [Frequency construction and reader](../../../crates/brew-storage-cask/src/lib.rs)

String candidates can use dictionary occurrence counts. Demoted dictionaries and partially retained row occurrences need explicit coverage. A prefix's omitted-value bound must not be reused as a bound on an entirely different omitted row region.

## 05.5 Derived and composite groups

A composite group's count is bounded by each component's count, but marginal frequencies do not identify which combinations attain that bound. Exact pair-frequency and host-expression structures have their own admitted forms. They do not provide arbitrary multi-column GROUP BY answers.

The host grouping implementation applies a specifically versioned expression and certifies its candidates. A scalar expression looking similar in SQL is not automatically that expression. [Host groups](../../../crates/brew-storage-cask/src/host.rs), [aggregate admission](../../../crates/brew-exec-vectorized/src/build/pipeline_builder.rs)

Any complete or bounded synopsis used by a result shortcut must match predicates, group expressions, null treatment, ordering and data visibility. Preserve the ordinary aggregate for unsupported forms.

## 05.6 Ordering and dense domains

A writer can prove non-decreasing order, distinctness or a gapless integer domain while seeing the actual values. These properties are different. A sorted column can have duplicates; a dictionary sorted by text does not prove that table rows are sorted.

Closed groups, sort elimination and identity-style key maps must use exactly the property they require. An absent declaration or unavailable proof keeps the general path. [Order exposure](../../../crates/brew-storage-cask/src/zones.rs), [clustering](../../../crates/brew-common/src/clustering.rs), [closed groups](../../../crates/brew-logical-planner/src/optimizer/cluster.rs)

Append, update, deletion and row reordering can invalidate different facts. A stale exact distinct count or frequency certificate must not survive merely because the old data pages still exist.

## 05.7 Invalidation and fallback

Derived sections carry generation information; mutable/grown table views have narrower statistics coverage than an unchanged native snapshot. Consumers must account for current deletes, patches and appended rows or decline the shortcut.

A missing or stale optional statistic means unavailable evidence and the ordinary query. A required data read failing checksum is not a missing-statistic case and must remain an error. [Sections](08-indexes-and-relationships.md), [transaction integration](07-transactions-and-recovery.md)

## 05.8 Verification

Compare summary answers with forced ordinary execution on nulls, ties, zero rows, all-null values, skew, demoted dictionaries and modified tables. Distinguish a skipped shortcut from a successfully exercised one.

Measure build time and section bytes as well as covered-query time. Report exact/certified/estimated coverage and q-error separately from the correctness of result shortcuts. [Testing](11-measurement-and-testing.md)
