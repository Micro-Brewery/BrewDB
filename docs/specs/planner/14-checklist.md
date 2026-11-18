# Planner review and delivery checklist

## 14.1 Source and semantics

- Identify the actual plan nodes, passes, construction path and runtime consumers affected.
- Preserve unrelated working-tree changes.
- Check bindings, output types and width after rewrites.
- Preserve duplicates, null extension, scalar errors, volatility and ordering requirements.
- State which facts are Answer, Decide or Enable uses and which generation they cover.
- Keep missing evidence Unknown or use a justified fallback.
- Test both admitted and declined paths for a correctness-sensitive change.

## 14.2 Reduction and physical choices

- Distinguish one join's runtime filter from a complete transfer schedule.
- Prove tree validity, directions and safe join ordering before claiming full reduction.
- Preserve composite-key and null semantics.
- Never publish an incomplete producer set as a complete membership filter.
- Do not abandon an exact answer-producing reducer while retaining its answer shortcut.
- Record the chosen path, representations, state and fallback.
- Verify that forcing a setting actually changes the intended implementation.

## 14.3 Documentation-only checks

Check prose style, relative links and fragments in the changed documents, stale paths and whitespace errors. Review changes against the pre-existing worktree, not just HEAD, when unrelated edits are present.

A documentation-only consolidation does not need engine benchmarks to validate unchanged code. It must not report that regression, compatibility or performance passed when those checks were not run.

## 14.4 Local regression for PR delivery

The repository's [agent instructions](../../../AGENTS.md) govern delivery. Before creating or updating a PR, run from the repository root with the sibling `../brewdb-testing` checkout, or set `BREW_TESTING_REPO` explicitly. Install the workspace's declared MSRV.

For Linux x86-64, retain the workflow's target CPU when setting RUSTFLAGS:

```sh
CARGO_INCREMENTAL=0 \
CARGO_PROFILE_DEV_DEBUG=line-tables-only \
RUSTFLAGS="-D warnings -C target-cpu=x86-64-v3" \
RUSTDOCFLAGS="-D warnings" \
cargo xtask ci --full
```

On other architectures, use the matching workflow flags. Confirm the run reaches and passes the compatibility corpus and actually runs MSRV. Confirm the harness links this checkout's brew library and uses its built shell through `BREW_COMPAT_BREW`. A successful command that skipped either stage is incomplete.

In the testing checkout, retain opt-level 2 and debug assertions for engine dependencies, and limit parser debug information with `[profile.dev.package.brew-pgparser] debug = 1`. Do not lower optimization or disable runtime checks to bypass compilation cost.

Record exact candidate revision, uncommitted inputs, commands, environment, exits, test counts, existing ignored cases and artifact paths. Revalidate inputs affected by later changes. [CI environment](../../../.github/workflows/ci.yml)

## 14.5 Required performance before a PR

Run both suites unless the user explicitly waives them:

```sh
cargo xtask bench clickbench
cargo xtask bench tpch
```

They use all 43 ClickBench queries and all 22 TPC-H SF10 queries. Compare target merge-base and final candidate release builds sequentially on the same machine, data and settings, preserving warmups and repetitions.

Record revision and binary identities, resolved configuration, per-query medians and IQRs, regressions and failures. Keep raw results under `target/querybrew/`. A blocked suite is unmeasured, not passed. [Runner contract](../15-brewdb-bench.md#current-runner)

For a performance investigation, use querybrew's `perf.py doctor`, `record` and `report`, then verify with a separate benchmark run. Keep profiles and reports under target and write a dated investigation note under [perf](../perf/README.md).

## 14.6 Remote delivery

When a PR is requested, complete changes, validation, commit, push, PR creation/update and CI follow-up as one task. Use a `codex/` branch unless otherwise requested. Detect the hosting and CI provider from the configured remote; workflow files alone do not establish the remote CI service.

Verify CI was triggered for the latest candidate and follow every required job, including compatibility. Older green checks do not validate a newer push. Inspect failures and fix scoped problems without disabling checks.

Report the PR, candidate, local validation, performance artifacts and remote status separately. Persist PID, log and exit status for long background runs and verify completion before reporting success. Merge only when authorized.
