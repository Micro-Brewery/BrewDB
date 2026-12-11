# BrewDB SQLLogicTest regressions

Add handwritten engine regression files to `corpus/slt` and their data to `corpus/data`. The working directory during tests is this package. Update the file and record counts in `corpus.rs` when adding coverage.

Run `cargo xtask conform` from the engine root. It runs these regressions and the DuckDB compatibility gate using the local engine library and shell. Set `BREW_TESTING_REPO` to the compatibility checkout if it is outside the default sibling directory, and set `BREW_COMPAT_DUCKDB` to the absolute path printed by its `scripts/duckdb`.

The suite checks the optimizer with all passes enabled, all disabled, and each pass enabled individually. It also compares the shell with the library on single-connection records, subprocess execution with in-process execution, and four shards with the whole corpus. The grouping sets fixture has a separate check against DuckDB. Files imported from DuckDB belong in the compatibility repository with their upstream revision.
