# Agent instructions

## Design documentation

- Keep development designs, refactor plans and task drafts under `docs/dev/`, which is ignored by Git.
- Once the design is complete and validated, write a separate maintained specification under `docs/specs/`; do not publish an unfinished development draft there.
- When adding or editing a document under `docs/`, update matching paths in `docs/zh/` (Chinese) and `docs/eu/` (English) and their reciprocal relative links in the same change.

## Code style and naming

- When developing or refactoring code, consult implementations with matching semantics and responsibilities in mature systems such as DuckDB, DataFusion or Velox. Adapt established names and interface designs to Rust conventions.
- Use the same BrewDB term for the same concept across crates. Avoid invented terms, ambiguous abbreviations, competing names for one concept and unnecessary abstractions.
- Before committing, review the names and responsibilities of all new or changed modules, types, traits, methods and states. Check that responsibility boundaries are clear and update documentation and tests as needed.

## SQL regression coverage

- For SQL-visible fixes, features and refactors, add or extend end-to-end cases in `tests/slt/` alongside the change. Prefer a case that reproduces the original problem and checks the resulting rows or error. For failed writes, query the affected tables afterwards to verify atomicity.
- Keep Rust integration tests for behavior that needs API calls, controlled interleaving, cancellation or crash injection. Cover the SQL-visible part in SLT where practical. Follow `tests/README.md` for counts and validation.

## PR delivery and CI

- When the user requests a PR, complete the requested changes, local validation, commit, push, PR creation or update, and CI follow-up as one task. Do not stop after opening the PR or starting checks. Merge only when already authorized by the user.
- Use a `codex/` branch unless the user specifies another name. Preserve unrelated working-tree changes. Keep changes in sibling repositories separately reviewable and make any required harness revision available to remote CI.
- Identify the actual hosting service and CI integration from the configured Git remote. Use that provider's PR and check tools; do not assume GitHub Actions runs merely because `.github/workflows/` exists.
- Before creating or updating the PR, run the local regression workflow below and the required performance regression against the final candidate. Record the exact revision and any uncommitted inputs used for validation.
- After pushing, verify that PR CI was actually triggered. Follow all required jobs for the latest candidate commit, including the compatibility corpus. An older commit's green checks do not validate a newer push.
- If a required job fails, inspect its logs, fix failures within the task's scope, rerun affected local checks and required benchmarks, push the fix, and follow the new CI run. Do not disable checks, suppress failures, or add exclusions to make the gate green.
- If access, dependencies, data, or CI integration blocks a check, report the concrete blocker and which checks remain unmeasured. Distinguish local validation from remote PR CI and do not describe skipped, cancelled, pending, or unavailable checks as passed.
- Report the PR link, candidate commit, local validation, performance results and artifacts, and remote CI status. Keep logs and generated artifacts under `target/`; do not commit build outputs. For long background runs, persist the PID, log, and exit status in a process that survives the turn, and verify completion before reporting success.

## Local regression before a PR

- Run from the repository root. Use the sibling `../brewdb-testing` checkout by default, or set `BREW_TESTING_REPO` to its location. Install the toolchain specified by the workspace's `rust-version` so the MSRV check actually runs.
- Run `cargo xtask ci --full` with the environment from `.github/workflows/ci.yml`. The current Linux x86-64 invocation is:

```sh
CARGO_INCREMENTAL=0 \
CARGO_PROFILE_DEV_DEBUG=line-tables-only \
RUSTFLAGS="-D warnings -C target-cpu=x86-64-v3 -C llvm-args=--x86-branches-within-32B-boundaries" \
RUSTDOCFLAGS="-D warnings" \
cargo xtask ci --full
```

- On other architectures, use the matching workflow flags. An explicit `RUSTFLAGS` replaces Cargo's configured flags, so retain the applicable target CPU and branch alignment settings.
- Require the full gate to reach and pass its `corpus` stage in `brewdb-testing`. A green exit that skipped the harness or MSRV is not a complete regression run. Confirm that the harness links this checkout's `brew` library and uses this checkout's built shell through `BREW_COMPAT_BREW`.
- In `brewdb-testing`, retain `opt-level=2` and debug assertions for engine dependencies. Keep the generated parser's debug information limited with this package override; do not lower optimization or disable runtime checks to work around slow compilation:

```toml
[profile.dev.package.brew-pgparser]
debug = 1
```

- Record commands, environment, exit codes, test counts, existing ignored cases, and artifact paths. Recheck any validation affected by subsequent changes and ensure the PR summary describes the final candidate.

## Performance regression before every PR

- Before creating or updating any PR, run `cargo xtask bench clickbench` and `cargo xtask bench tpch` against the final changes. These invoke the querybrew benchmark runner with `conf/clickbench-local.json` (all 43 queries) and `conf/tpch-sf10.json` (SF10, all 22 queries). Skip only when the user explicitly waives it.
- Compare the PR target's merge base and candidate release builds sequentially on the same machine, data and settings. Keep the configured warmups and repetitions.
- Record commit and binary identities, commands, per-query medians and IQRs, including regressions and failures. Summarize the results and artifact locations in the PR.
- Keep raw results under `target/querybrew/`; do not commit datasets or binaries.
- If a run is blocked, explain why and which suites remain unmeasured. Do not claim performance passed.

## Performance investigations

- Use the querybrew benchmark runner (`benchmark.py`, also available through `cargo xtask bench <suite>`) to reproduce the symptom, establish a baseline, and measure the final change. Compare release builds sequentially on the same machine with the same workload, data, and settings. Record the exact revisions, binary identities, commands, resolved configuration, and per-query medians and IQRs. See the [benchmark integration notes](docs/specs/bench/15-brewdb-bench.md#current-runner).
- Use querybrew's `perf.py` to locate bottlenecks on affected queries. Run `perf.py doctor` to check available events, `perf.py record` to capture profiles, and `perf.py report` to inspect or compare them. Record which hotspots and counters support the diagnosis, and verify the impact with a separate benchmark run. `perf.py record` repeats warm queries, so record any difference between the profiling conditions and the observed symptom. Keep raw profiles, reports, and benchmark samples under `target/querybrew/`.
- Write a Markdown note for each investigation under [`docs/specs/perf/`](docs/specs/perf/). Follow the format of [Holding by table](docs/specs/perf/96-holding-by-table.md) and cover the observed symptom and how to reproduce it, the analysis and evidence that identified the bottleneck, the final solution and why it addresses the bottleneck, and the before-and-after results. Include artifact paths and report any regressions, trade-offs, or validation gaps.
