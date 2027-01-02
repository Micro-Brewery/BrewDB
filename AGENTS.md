# BrewDB rewrite instructions

## Scope and design

- Start an independent feature branch from the latest `github/codex/brewdb-rewrite` in `Micro-Brewery/BrewDB`. Preserve unrelated changes. Push only the feature branch and target `codex/brewdb-rewrite` in the GitHub PR. Never push directly to the base, force-push or enable auto-merge. Merge only with explicit user authorization.
- Use the [roadmap](docs/en/roadmap.md) to identify the slice, prerequisites, contract and acceptance tests. Keep PRs independently reviewable. Read the [goals](docs/en/arch/goal.md), [architecture](docs/en/arch/architecture.md) and relevant subsystem design before changing a contract. Verify implementation status in source and tests.
- Keep local drafts in Git-ignored `docs/dev/`. Except for performance reports in `docs/perf/`, maintain matching documents under `docs/zh/` and `docs/en/` with reciprocal relative links in the same change. Use `arch/` for L0/L1, `design/` for L2 and `roadmap.md` for milestones.

## Code and tests

- The [workspace design](docs/en/design/workspace.md) covers 21 libraries in `crates/` and two binaries in `bins/` (`brewdb` and `brewtap`). Cargo also includes `xtask/` as tooling. Respect the five layers, eight dependency rules and client feature isolation.
- Introduce real contracts in the owning slice. Leave unstarted crates alone. Record future constraints in the design without adding placeholder APIs, modules or tests. Update all callers, tests and the bilingual L2 design together when changing a frozen interface.
- Consult equivalent implementations in DuckDB, DataFusion or Velox. Adapt established names to Rust, use consistent BrewDB terms and review names and responsibilities before committing. Avoid unnecessary abstractions.
- Add positive and negative tests alongside changes. Use crate unit tests and crate-local integration tests for public APIs, controlled interleavings, cancellation and fault injection.

## Local validation

Before opening or updating a PR, verify changed paths, links and commands. Install `cargo-deny` and the minimum Rust toolchain specified in `Cargo.toml`. Run these checks from the repository root on the final commit.

```sh
git diff --check github/codex/brewdb-rewrite...HEAD
cargo fmt --all --check
RUSTFLAGS="-D warnings" cargo check --workspace --all-targets
cargo clippy --workspace --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
cargo +1.91.0 check --workspace --all-targets
cargo xtask check-deps
cargo deny check bans
cargo test --workspace
```

- Run the dependency tree checks and implemented slice tests in [roadmap §6.2](docs/en/roadmap.md#62-mandatory-m0-ci-gate-commands). Also inspect `cargo tree -p brew-runtime --edges normal`. Verify that `brew-vector` and `brew-runtime` are independent and that `brew-tap/client` is enabled for `brewtap` and disabled for `brew-server`. Check actual test counts. For M0.4 run the filesystem contract and Unix process recovery targets. Use a disposable MinIO bucket for the separate s3 feature run.
- Check `cargo xtask --help` and `xtask/src/main.rs` for available tasks. Run `cargo xtask vortex-compat` when changing Vortex support and `cargo xtask vortex-compat --full` when changing wire encodings or updating the reference version. After changing Vortex schemas, regenerate bindings with `cargo xtask vortex-bindings` and verify with `cargo xtask vortex-bindings --check` (flatc 26.12.11). The Vortex bindings workflow checks regeneration only. There is no `ci` or `bench` subcommand. Report `cargo deny` failures against `deny.toml` separately from `check-deps`, even if reproduced on the base.

## SQL and performance gates

- When SQL execution lands (M3), cover SQL-visible changes end to end. Assert rows or errors and read back affected tables after failed writes to verify atomicity. Once integrated, run the SQL logic tests and compatibility corpus against this checkout's engine and binaries. Verify the corpus actually ran and make required harness revisions available to CI.
- At M4.4, compare all 43 ClickBench and 22 TPC-H queries with pinned DuckDB for correctness. Once parity and the querybrew runner are available, run ClickBench and TPC-H SF10 before opening or updating each PR unless the user explicitly waives them. M5.4 adds full acceptance against DuckDB and original `main`, including agent workloads.
- Compare merge-base and candidate release builds sequentially on the same machine with identical data, settings, warmups and repetitions. Record revisions, binary identities, resolved configuration, per-query medians and IQRs, failures and regressions. Keep raw results under `target/querybrew/`.
- For performance investigations, reproduce the symptom and profile affected workloads. When querybrew is integrated, use its `perf.py` doctor, record and report commands. Document hotspots, counters, profiling conditions, the fix, trade-offs and an independent before/after benchmark.
- Write one English report per investigation in `docs/perf/<number>-<slug>.md`. Keep the full report there without translation copies or redirect pages. Start with [report 0](docs/perf/0-worker-pool.md) and increment by one (1, 2, …) independently of task IDs.

## PR delivery

- Complete local validation, commit, push and PR creation or update together. Inspect GitHub checks and review feedback on the latest SHA. Investigate failures, fix in-scope issues, rerun affected checks and benchmarks, and follow each new push until mergeable. Never weaken checks or hide failures.
- Report the PR link, SHA, uncommitted inputs, commands, environment, exit codes, test counts and ignores, performance results and artifact paths. Separate local evidence from remote CI and review status. Identify blockers and unmeasured suites. Missing, skipped, cancelled or pending checks never count as passed.
- Keep logs and outputs under `target/` and out of Git. For long runs persist the PID, log and exit status across turns and verify completion.
