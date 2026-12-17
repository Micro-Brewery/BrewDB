# Statistics, cardinality and cost

## 06.1 Evidence and scope

Cardinality estimates guide join search, build sides, table sizing and other choices. Their errors can compound through filters and joins. Good base statistics do not establish conditional or cross-table correlations. Preserve uncertainty rather than turning an unavailable statistic into a zero or a fabricated measurement.

The current estimator is substantially beyond September's row-count map and two constants. It consumes plan and catalog facts, column distinct counts and applicable bound or sample information while retaining defaults for unsupported conditions. [Estimator](../../../crates/brew-logical-planner/src/optimizer/estimate.rs)

## 06.2 Fact interface

The shared type is `brew_common::stat::Stat<T>`, not a new planner-owned `Fact { value: f64 }`. It is either `Known { value, class, provenance }` or `Unknown`. `Class` has `Exact`, `Certified { bound, direction }` and `Estimated`; unknown is a separate result, not a fourth `Class` variant. [Types and consumption API](../../../crates/brew-common/src/stat.rs)

Provenance identifies the producer, including row counts, dictionaries, sketches, zone maps, samples, defaults, observed values and propagated results. A sketch is not automatically exact, and a value tagged with an exact source does not become valid after an arbitrary filter.

`estimate::Facts` stores catalog-derived row and distinct counts with a generation. File measurements can also ride on plan bindings. `rows_stat` and related APIs propagate class and provenance through operators. [Facts](../../../crates/brew-logical-planner/src/optimizer/estimate.rs), [catalog integration](../../../crates/brew-engine/src/query.rs)

The encoding layer's KMV overlap and dependence helpers are useful supply, not proof that every join estimate uses persisted pairwise correlation. A future overlap estimator must also model key frequencies; overlap alone is insufficient under skew. [Sketch](../../../crates/brew-vector/src/encoding/sketch.rs), [statistics supply](../stats/00-README.md)

## 06.3 Estimation and correlations

Base counts and measured file counts provide exact starting points. Applicable column bounds, distinct counts and sampled predicates improve selection estimates. Unsupported predicates retain defaults, including the residual constant selectivity paths in the estimator. Inspect the provenance on the final estimate rather than treating all filters as sampled.

Join estimates account for available key-space information and the inputs' surviving shares. Semi and anti outputs are bounded by the preserved input; a single join preserves its left cardinality; outer joins cannot estimate below their preserved side. These semantic bounds do not make a guessed match fraction exact.

Multi-column and cross-table correlation remain limits. Multiplying marginal selectivities is not a proof of independence, and a sketch over an unfiltered column does not describe the keys surviving an arbitrary predicate. Samples, overlap summaries and degree information need concrete producers and consumers before their coverage can be claimed.

## 06.4 Costs and stability

Current join search scores intermediate cardinalities and compares candidates with the input order. It is not a complete machine-calibrated cost model covering every physical alternative. [Search](../../../crates/brew-logical-planner/src/optimizer/order.rs)

A future physical cost model should compare implementation work such as rows probed, bytes retained, random gathers and entries built. Keep weights explicit, defaults stable and near-tie behavior deterministic. Calibration on one machine does not establish portability: memory bandwidth and random access can affect alternatives differently.

A decision made from an estimate must choose between semantically equivalent plans. Cost cannot license an elimination or a speculative exact answer.

## 06.5 Estimate quality

Q-error compares estimated and produced rows; the implementation specifies how zero values are normalized. Report distributions and tails, separated by class and provenance when available. A contradiction of an exact statement is a correctness or snapshot bug, not an ordinary estimation miss. [Q-error](../../../crates/brew-common/src/metrics/qerror.rs), [integration tests](../../../crates/brew/tests/qerror.rs)

Metrics availability does not establish that every benchmark's distribution has been published. Record the actual workload, revision and artifacts. [Measurement](12-explain-and-testing.md)

## 06.6 Exclusions

The current design does not require trained cardinality models, a learned join order, online sketch construction for every query or multidimensional histograms. An embedded database needs usable defaults for unfamiliar data. This does not make missing statistics harmless; [remaining work](13-the-plan.md) includes measuring the foreign-format and unknown-fact cases.

## 06.7 Three uses

| Use | What it does | Required evidence |
| --- | --- | --- |
| Answer | Produces a query result from a summary | Exact, or a certificate whose obligation is discharged with fallback |
| Decide | Chooses between equivalent execution paths | Any class; Unknown uses an explicit default |
| Enable | Removes or changes work whose validity depends on the fact | Exact under the shared API |

Consumers declare their use through `Stat::answer`, `decide`, `enable` and `Use`. A certificate is useful only for its stated direction and scope. A proof-based bound may skip impossible rows, but an ordinary cardinality estimate may never become a pruning condition.

Uniqueness, totality, ordering and null rules must all hold where a rewrite needs them. A runtime guard used to select a faster implementation is not permission to return a guessed answer. [Supply-side contract](../stats/05-every-query.md)

## 06.8 Generation and availability

`Facts::generation` identifies the catalog generation used to populate counts. The database caches and refreshes catalog-derived facts by generation. This existing mechanism is narrower than the former proposal for a universal asynchronously loaded fact service. [Facts cache](../../../crates/brew-engine/src/query.rs)

Every correctness-sensitive persisted fact or relationship must apply to the statement's snapshot. A stale exact fact cannot license an Enable use. Future asynchronous sources must return Unknown or a separately justified bound when unavailable or stale; they must not relabel an old number exact.

Cold and warm plan comparisons must record which facts were available. A fact arriving late is distinct from a timing-derived preference. The blanket claim that all statistics arrive through a nonblocking `Facts::get` load scheduler is a design goal for additional sources, not an implemented universal service.
