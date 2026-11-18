# Storage verification and measurement

## 11.1 Source audit versus execution

This documentation consolidation records current source contracts. It is not a fresh crash-test, compatibility or benchmark run. Existing evidence is retained with its original revision, data size, engine route and caveats.

New implementation claims identify the producer and consumer, whether the path ran, and the data generation. A file-format tag, SQL setting or structure name alone is insufficient evidence.

## 11.2 Correctness coverage

| Boundary | Cases |
| --- | --- |
| File open | Valid generations, torn slot, bad catalog checksum, unsupported version/tag and out-of-bounds span |
| Table persistence | Multiple tables, empty tables, append, replacement, DDL, close/reopen |
| Types | Null validity, scalar widths, nested round trips and VARIANT bytes |
| Dictionary | Hash collisions, identity, demotion, mixed coded/uncoded coverage, payload failures |
| Reads | Projection, sparse/out-of-order/duplicate selection, late fetch and required ordering |
| Facts | Bounds, exact/certified eligibility, ties, append/delete/update invalidation |
| Derived sections | Missing, stale, corrupt/unsupported optional payload, safe fallback |
| Transaction and log | Commit/abort, replay, checkpoint cut, retained readers and extent reuse |
| Mirrors | Creation, reuse, options, source changes and disabled mode |

Use the relevant module tests plus [storage](../../../crates/brew/tests/storage.rs), [checkpoint](../../../crates/brew/tests/checkpoint.rs), [journal](../../../crates/brew/tests/journal.rs), [transactions](../../../crates/brew/tests/transactions.rs), [vacuum](../../../crates/brew/tests/vacuum.rs) and [mirror](../../../crates/brew-cli/tests/mirror.rs) families.

The simulated filesystem provides operation/crash injection for callers using that interface. Report which path a crash test covered rather than extending it to every direct read or filesystem operation.

## 11.3 Comparison configuration

Separate native and external paths for each engine. Record source files, row count, schema, physical order, loaded native file and hash, indexes, summaries, graph sections and mirror state.

Distinguish cold process, OS page cache, decoded-cache reuse and pre-existing mirrors. A direct-Parquet claim requires explicit mirror control. First-use conversion, load, checkpoint and index construction must not disappear from the reported cost.

Development ladders help find bugs but do not establish full-scale ratios. A projection-only input table does not represent the memory or open cost of the complete wide table. Historical investigations demonstrate both mistakes. [Evidence index](../perf/storage/00-README.md)

## 11.4 Timing and resources

Use the current querybrew benchmark runner and retain its resolved configuration, warmups, repetitions and raw samples. Baseline and candidate release builds run sequentially on the same machine, data and settings. Old per-document harness settings are historical conditions, not replacements for this workflow. [Runner](../15-brewdb-bench.md#current-runner)

Report per-query medians and IQRs, failures and regressions. Load wall time, CPU, peak RSS, accounted memory, file size, bytes read/written and query time answer different questions. Do not average an incomplete query into a suite result or hide regressions in a suite mean.

Record exact source and binary identities, commands, environment and uncommitted inputs. Recheck affected validation after changing the final candidate.

## 11.5 Diagnosis

A storage investigation first reproduces and benchmarks the symptom. Use querybrew's `perf.py doctor`, `record` and `report` to check available events, capture and inspect the affected path, then verify with a separate benchmark run.

Warm-query profiling can differ from the observed cold symptom; state that difference. Attribute costs to metadata, I/O, integrity, decoding, predicate evaluation, materialization or operator work rather than pricing an entire query from one layer.

Keep raw profiles, reports and benchmark samples under `target/querybrew/`. Write a dated note under [perf](../perf/README.md) covering reproduction, evidence, solution, before/after and remaining gaps.

## 11.6 PR gate

The repository's [agent instructions](../../../AGENTS.md) govern PR delivery, including local full regression, MSRV, the compatibility corpus and remote CI for the final candidate.

On Linux x86-64 the full local workflow is:

```sh
CARGO_INCREMENTAL=0 \
CARGO_PROFILE_DEV_DEBUG=line-tables-only \
RUSTFLAGS="-D warnings -C target-cpu=x86-64-v3" \
RUSTDOCFLAGS="-D warnings" \
cargo xtask ci --full
```

Use the sibling testing checkout by default and confirm that corpus and MSRV actually ran. Keep its engine dependencies optimized with debug assertions and the generated parser's package debug override.

Before creating or updating a PR, run `cargo xtask bench clickbench` and `cargo xtask bench tpch` against merge-base and final candidate builds unless explicitly waived. They cover all 43 ClickBench queries and 22 TPC-H SF10 queries. Report blocked suites as unmeasured.

Verify remote CI was triggered for the newest push and follow required jobs to completion. Local validation is separate from remote CI. Keep build outputs and logs under target.

## 11.7 Documentation checks

A documentation-only change uses prose, local-link/fragment, stale-path and diff checks. Preserved historical notes can retain their measurements while links are rebased and paragraph layout is normalized. Those checks do not imply any new engine regression or performance measurement.
