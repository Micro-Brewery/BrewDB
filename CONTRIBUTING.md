# Contributing

Thanks for looking. This document is short because most of what a contributor needs to know is in [`docs/specs/`](docs/specs/), and this is only the part about how changes get made.

## Before you start

Start with [the project integration notes](docs/specs/00-README.md#current-project) and the tests for the affected crates. The repository contains a working storage and query engine, not just the original M0 design. Use [the open questions](docs/specs/history/19-open-questions.md) as design context and confirm whether a question is still open in the current implementation before planning work.

Keep changes focused on the requested behavior and include the appropriate regression case. The numbered milestone documents record design dependencies; their historical issue numbers are not current Bitbucket issue IDs.

## Versions and releases

The workspace version in `Cargo.toml` is shared by the database packages. The original milestone-to-version schedule is historical planning, not a way to infer current feature support from the version number. Check the implementation and tests for the feature you need.

Release automation is defined in `.github/workflows/release.yml`, including its tag, changelog, build and publishing checks. The source repository is hosted in internal Bitbucket; that workflow runs only in a configured GitHub execution environment. Do not assume that pushing a Bitbucket tag triggers it, and do not publish or push release tags without authorization.

Every release states its storage format version, including the releases that do not write files, where it states that it does not write files. A database file outlives the build that wrote it and the release notes are where somebody finds out whether their file is still readable.

## Running the checks

```
cargo xtask ci
```

That runs the checks the per-commit CI job runs, cheapest first, so a formatting mistake costs you seconds rather than a full test run.

The individual pieces:

```
cargo xtask layers      # the dependency graph against xtask/layers.toml
cargo xtask style       # prose against the house rules
cargo xtask msrv        # the workspace still builds on the oldest Rust the manifest claims
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features
cargo test --workspace --all-features
```

`cargo xtask bench` is not in that list, because it takes about ten seconds of measuring on top of a `bench` profile build and the local gate is meant to be cheap. Run it by hand when you touch the tokenizer, the matcher, the transformer or the generated table, and put the before and after in the pull request. It rebuilds itself under the `bench` profile first, because `cargo xtask` is an alias for a debug `cargo run` and a debug number is not a number. CI runs it too and throws the numbers away, since a timing from a shared runner is not a timing and the only question there is whether the table still prints. It is not the benchmark: whole queries against whole engines are [querybrew](https://code.fineres.com/users/wenlong/repos/querybrew/browse), and that is where any number anybody quotes comes from.

`cargo xtask bench <suite>` builds the release `brew` binary and delegates to the Python runner in the sibling `querybrew` checkout, or the path selected by `QUERYBREW_REPO`. It uses the configured systems rather than discovering every installed engine. Prepare querybrew's `.venv` and `uv` first. `clickbench` selects `conf/clickbench-local.json`; `tpch` selects `conf/tpch-sf10.json`. See [the current benchmark integration](docs/specs/bench/15-brewdb-bench.md#current-runner) for configuration, data and result paths.

For a PR, run `cargo xtask ci --full` with the environment in [AGENTS.md](AGENTS.md), including the external compatibility corpus. Install the manifest's minimum Rust toolchain so the MSRV stage actually runs; a skipped MSRV or corpus is incomplete validation. Also run the required full ClickBench and TPC-H release comparisons before creating or updating the PR. Keep the configured warmups and repetitions, retain all per-query medians and IQRs, and record failures and regressions under `target/querybrew/`.

## What a change has to come with

**A change to behavior comes with a test that fails without it.** Not a test that exercises the code, a test that fails. If you cannot write one, say so in the pull request and explain why, and we will work out what the right test is together.

**A change that could return a different answer comes with a case in the differential corpus.** A wrong answer is the worst thing this project can ship, worse than a crash, because a crash is noticed. [`docs/specs/testing/16-testing.md`](docs/specs/testing/16-testing.md) section 16.9 says a release has no known wrong-answer bug, and the way that stays true is that every fix arrives with the query that found it.

**A new encoded fast path comes with the equivalence test that runs it against the decoded path.** This is the specific hazard of the design in [`docs/specs/history/06-compression.md`](docs/specs/history/06-compression.md) section 6.7: an operator that runs on dictionary codes and an operator that runs on decoded values are two implementations of one thing, and two implementations of one thing disagree eventually. Section 16.2 says they are tested against each other over generated data rather than reviewed for agreement, and that is not negotiable no matter how obvious the kernel looks.

**A performance claim comes with the command that reproduces it.** [`docs/specs/bench/15-brewdb-bench.md`](docs/specs/bench/15-brewdb-bench.md) section 15.1 has ten reporting rules and they apply to pull request descriptions as much as to the README. Median of at least five runs with the interquartile range, never a minimum, cold and hot separately, the full table including the losses, and the machine described. Load time and on-disk size belong next to every runtime number, because a runtime win paid for with a 10x load is a different product than it looks.

**A change to the storage format comes with a version bump and a round trip test.** A file written by a build in the wild outlives the build. Writing the same data twice has to produce the same bytes, which means no hash iteration order and no timestamps in the output.

**A new dependency comes with a row in the table in [`docs/specs/18-package-layout.md`](docs/specs/18-package-layout.md).** Adding one should be a reviewable decision, which is what the table is for. The budget is under forty crates including transitives for the database itself, and `cargo deny` enforces the license and advisory side of it.

**A new `#[ignore]` or corpus exclusion comes with an issue number.** No test is deleted to make CI green. It is marked, given an issue, and counted in a report that is visible.

## Compatibility work

The D series milestones are DuckDB compatibility and they have their own rules, because the first month of that work was done one function at a time and at that rate the function table alone is twenty years. [`docs/specs/sql/duckdb/`](docs/specs/sql/duckdb/) is the plan and [`docs/specs/sql/duckdb/12-the-order-of-work.md`](docs/specs/sql/duckdb/12-the-order-of-work.md) is the order.

**No pull request that adds one function name**, unless that function closes a family or unblocks a milestone item. The pinned binary answers `duckdb_functions()` with 3245 overload rows and the harness measures all of them in one run, so a day spent measuring one function by hand is a day spent doing something a program does better. Families, not names.

**Nothing goes on the compatibility page that the harness did not compute**, and there is no single headline compatibility percentage anywhere, in the README or in a release note. Eleven numbers with eleven denominators and provenance on each, per [`docs/specs/sql/duckdb/11-the-number.md`](docs/specs/sql/duckdb/11-the-number.md). A number without the brewdb commit, the brewdb-testing commit, the DuckDB commit and binary hash, the corpus commit, the machine and the seed is a rumour.

**The number is allowed to go down.** A function counts as implemented only while every overload row of it passes the signature differential, and it stops counting the day a boundary input disagrees. A coverage number that can only go up is a count of pull requests wearing a percentage sign.

**Every feature comes with its resource ratios.** Time, CPU seconds and peak resident set, brewdb over DuckDB, on the records the feature newly makes passable, recorded by the harness rather than by a person. The goal is 0.1 on all three and the per milestone gate is weaker than the goal on purpose. This is in the compatibility harness and not only in `querybrew` because ordering a year of work by corpus records with nobody watching the engine is the mistake that produced `docs/specs/engine/`.

**No failure reaches a human unreduced**, once the reducer exists. Fifty thousand corpus failures are a few hundred distinct minimal cases, and the difference between those two numbers is whether the queue gets read.

**A DuckDB difference gets a reduced regression case and an exact reference identity.** Keep the case in `brewdb-testing` or the affected engine tests, with the statement, both answers and the DuckDB version or pinned commit. Coordinate external bug filing with the maintainers; historical fork reports do not establish a current fork or issue-tracker destination.

**No dialect enters the registry** without a corpus in the harness, a fuzz target and a published pass rate, on the same terms as SQL. ClickHouse shipped a `kusto` and a `prql` dialect and marked both experimental in 25.1 after parser crash bugs, having shipped them without the coverage its main parser gets. A dialect with a parser and no conformance suite is worse than no dialect, because a user who hits a crash has learned something about the whole engine rather than about one setting.

**The pin moves in one change.** The vendored grammar with its sha256 manifest, the DuckDB binary the harness runs, and the upstream corpus, together, with both sets of numbers published for one release. That is what separates "the number moved because upstream changed" from "the number moved because we did", which is the only question anybody reading the page has.

## The layer rule

The workspace is 27 crates and each has a rank in `xtask/layers.toml`. A crate may depend only on crates of strictly lower rank, and `cargo xtask layers` is a required CI job. If your change needs an edge that goes the wrong way, that is a design conversation and not a rank edit. Usually the answer is that a type belongs further down than where it currently lives.

## Style

**Rust.** `cargo fmt` decides layout, so there is nothing to argue about there. Beyond that: comments explain why, not what, and a comment that restates the line above it is worse than no comment. Public items get documentation. Anything with a precondition gets a `# Panics` section, and `clippy::undocumented_unsafe_blocks` means every `unsafe` block gets a safety comment saying what invariant makes it sound.

Unsafe is allowed in five crates and forbidden in the rest, which the crate roots say for themselves. Those five are where the buffer manager hands out pointers into mapped pages, where the vector layer indexes without bounds checks behind a validity mask that has already been consulted, where the kernels use `core::arch` intrinsics, and where the C API takes a pointer from a caller. If you find yourself wanting `unsafe` outside them, that is a signal about where the code belongs.

Where a decision in the code follows from something in the specification, cite the document. `// per docs/specs/history/06-compression.md section 6.7` costs one line and saves the next person an afternoon.

**Prose.** README, specification documents, commit messages, issue and pull request text. Plain English, written the way you would explain it to a colleague. No em dashes and no en dashes: a comma, a colon, a period, parentheses or the word "to" all work and one of them is always right. No horizontal rules; use a heading. Do not hard-wrap sentences across lines, because a one-line-per-paragraph file produces readable diffs and a wrapped one does not. `cargo xtask style` checks all three of those mechanically.

Publish the losses next to the wins. A benchmark table with the regressions removed is not a benchmark table.

## Commits and pull requests

One logical change per commit. The subject line is imperative and under about seventy characters, the body says why rather than what, because what is in the diff.

Pull requests describe the problem, then the change, then how it was verified. If it touches performance, the numbers go in the description. If it touches the layer graph, say which rank changed and why.

Rebase rather than merge. The history is meant to be bisectable, and a performance regression is found by bisecting far more often than by reading.

## Reporting a wrong answer

This is the most valuable kind of bug report the project can get, so it gets its own issue template and its own handling.

Reduce it if you can. A schema, a few rows and one `SELECT` is a bug report where a fifty-table warehouse is a project. If you cannot reduce it, file it anyway and we will reduce it. Say whether it survives `SET threads = 1` and whether it survives with the optimizer disabled, because each of those cuts the search in half.

If DuckDB and PostgreSQL agree with each other and disagree with us, say so. That settles which engine is wrong before anyone opens a debugger.

## Security

See [SECURITY.md](SECURITY.md). A crash on a malformed database file is a bug and possibly worse, because people open files they did not create.

## License

The project is under Apache-2.0 and a contribution is offered under the same terms, which is what section 5 of the license says about a contribution submitted for inclusion in the work. There is no separate agreement to sign.
