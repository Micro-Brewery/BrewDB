# BrewDB SQLLogicTest regressions

Place handwritten `*.test` files directly in `tests/slt/` and data fixtures in `tests/data/`. Tests run with `tests/` as their working directory. Update the file and record counts in `slt.rs` when adding coverage.

Run `cargo xtask conform` from the engine root. It runs these regressions and the DuckDB compatibility gate using the local engine library and shell. Set `BREW_TESTING_REPO` to the compatibility checkout if it is outside the default sibling directory, and set `BREW_COMPAT_DUCKDB` to the absolute path printed by its `scripts/duckdb`.

The suite checks the optimizer with all passes enabled, all disabled, and each pass enabled individually. It also compares the shell with the library on single-connection records, subprocess execution with in-process execution, and four shards with the whole corpus. The engine, grouping sets, transaction writes and insert atomicity fixtures also run against the pinned DuckDB CLI. The plan test runs `slt/grouping_sets_sum.test_plan` explicitly with all optimizer passes enabled. Files imported from DuckDB belong in the compatibility repository with their upstream revision.
