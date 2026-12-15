# 207. Moving a value through Appender

## The problem

[The Insert regression run](206-appender-input.md) found slower Rust and C loads of two INTEGER columns. Both enter [Appender::append](../../../crates/brew-engine/src/appender.rs). Each row calls it twice. Closing the handle delivers the sealed chunks to the physical Insert. To locate the cost, the follow-up measured opening, filling the columns, ending the eight full vectors and closing separately.

## The change under test

The [shared cast helper](../../../crates/brew-engine/src/insert.rs) takes ownership of a Value and returns Result<Value> even when the column already has the right type. The isolated release experiment changes just one expression in Appender. It resolves the field first and borrows the original value for the type check. Only an actual conversion returns a fallible value. The rest of the method, including memory reservations, stays identical.

```rust
let field = self.next()?;
let value = if value.is_null() || value.is_of(&field.ty) {
    value
} else {
    brew_functions::common::cast::cast_value(&value, &field.ty, false)?
};
```

This was a diagnostic prototype. The [Builder follow-up](208-appender-builders.md) measures the production change against this prototype and the two existing implementations.

## Results

Each time is the median in milliseconds followed by the IQR in parentheses. Each end-to-end sample writes 65,536 rows into a fresh table. Rust uses append_row and C uses two calls to duckdb_append_int32 followed by duckdb_appender_end_row. The text control uses one integer and an eight-byte string.

| Workload | Base | Current | Prototype | Current vs base | Prototype vs current |
| --- | ---: | ---: | ---: | ---: | ---: |
| Rust integers | 10.331 (0.210) | 11.540 (0.367) | 10.138 (0.154) | +11.7% | -12.2% |
| C integers | 10.141 (0.218) | 11.032 (0.155) | 9.820 (0.182) | +8.8% | -11.0% |
| Rust integer and string | 11.707 (0.173) | 12.960 (0.228) | 11.698 (0.307) | +10.7% | -9.7% |

Both verification runs used the same three binaries and different run orders. The two-column integer totals in each run were as follows.

| Run and API | Base | Current | Prototype |
| --- | ---: | ---: | ---: |
| First Rust | 10.394 (0.137) | 11.517 (0.453) | 10.146 (0.109) |
| First C | 10.166 (0.163) | 11.038 (0.209) | 9.832 (0.144) |
| Repeat Rust | 10.270 (0.273) | 11.545 (0.286) | 10.125 (0.201) |
| Repeat C | 10.089 (0.208) | 11.019 (0.127) | 9.809 (0.275) |

A second loop uses individual append calls in both languages. It times only the eight end_row calls that seal a vector of 8,192 rows. The remaining row time includes ordinary end_row calls. C close includes handle destruction. Each phase has its own median, so the entries need not sum to the median total.

| Phase | Base | Current | Prototype | Current vs base | Prototype vs current |
| --- | ---: | ---: | ---: | ---: | ---: |
| Rust open | 0.003 (0.000) | 0.003 (0.000) | 0.002 (0.000) | -4.6% | -0.4% |
| Rust rows | 2.530 (0.091) | 3.312 (0.104) | 1.960 (0.091) | +30.9% | -40.8% |
| Rust seal | 1.220 (0.044) | 1.276 (0.030) | 1.269 (0.045) | +4.6% | -0.6% |
| Rust finish | 5.969 (0.077) | 6.014 (0.074) | 6.036 (0.057) | +0.8% | +0.4% |
| C open | 0.004 (0.000) | 0.004 (0.000) | 0.004 (0.000) | +4.7% | -4.5% |
| C rows | 2.981 (0.093) | 3.878 (0.117) | 2.578 (0.106) | +30.1% | -33.5% |
| C seal | 1.240 (0.048) | 1.220 (0.044) | 1.244 (0.049) | -1.6% | +2.0% |
| C finish | 5.950 (0.096) | 5.940 (0.070) | 5.959 (0.076) | -0.2% | +0.3% |

## Isolating the cause

Two separate release binaries compare one change at a time inside the same process. Methods use the same Appender fields, execute through a function pointer and rotate the starting method each round. The first uses 33 timed rounds and the second uses 36, each after four warmups. The table reports the row phase only. Diagnostic removals apply solely to known integer inputs in the isolated source copies.

| Experiment | Row time | Change from same-binary control |
| --- | ---: | ---: |
| A. Current | 3.387 (0.077) | +0.0% |
| A. Skip heap traversal for integers | 3.279 (0.067) | -3.2% |
| A. Reserve a full column on first growth | 3.418 (0.069) | +0.9% |
| A. Simplify ordinary end_row | 3.318 (0.086) | -2.0% |
| A. Omit the seal retry check | 3.292 (0.053) | -2.8% |
| A. Test the value before conversion | 2.017 (0.050) | -40.4% |
| A. Test before conversion and skip integer heap traversal | 1.734 (0.038) | -48.8% |
| B. Current | 3.450 (0.202) | +0.0% |
| B. Force inlining of the original helper body | 3.413 (0.096) | -1.0% |
| B. Resolve the field first, same cast helper | 3.446 (0.076) | -0.1% |
| B. Resolve first and force inlining | 3.427 (0.106) | -0.7% |
| B. Local check with a common Result | 2.858 (0.094) | -17.1% |
| B. Local check with only the conversion fallible | 1.911 (0.042) | -44.6% |
| B. Use shared borrowed matching and conversion helpers | 1.906 (0.054) | -44.7% |

The largest effect comes from the way the already typed case returns its value. Resolving the field before the helper changed the row time by 0.1%. Forcing inlining changed it by 1%. Returning the original value directly and applying `?` only in the conversion arm saved 44.6% in experiment B. Borrowing the value in a shared type predicate gave a similar result. That preserves a common type rule across the API and the engine.

The release assembly shows why the result shape matters here. In the current Rust driver, append copies a 64-byte Value into a stack slot before the type check. The successful branch writes it to a second slot, checks the result tag and reloads the payload. The prototype passes the input address directly to the type check and removes that intermediate result on the matching path. The C library shows the same change. These are moves of the Value representation. The experiment found no deep copy of string data on this path.

Callgrind counted about 30 data reads and 21 writes per value in the Rust append function itself, falling to 26 reads and 17 writes in the prototype. The count excludes callees. In the C input loop the current and prototype versions both called Value::heap 131,072 times and Reservation::grow 28 times. Twenty reservations were for the two expanding columns and eight for sealed chunks. Both versions spent 14,564,233 simulated instructions under seal. The time improvement survives unchanged accounting and sealing. Skipping integer heap traversal in isolation had a much smaller effect. The absolute time cost of individual machine instructions remains unmeasured.

The C loop executed 42.1 million simulated instructions in the current build and 47.5 million in the baseline. The current build did less work in buffer growth and logical type construction. Instruction counts alone would have missed the regression. The paired native timing and the isolated code changes are the main evidence for the diagnosis.

## Reproduction and evidence

The baseline is main at `7266baf87a6da495a4307bc03e04fd33cc8944a8`, built from `7e59a9fdcfdc657e05543d2fb1a971b2b302da44` with identical tree `043a94d1442eff9db1297d4d0f659fb4fb0b40d1`. The current engine is `1ce72be87cbbfc6dd903f17d586103ae585daca1`. Its successor `a243b08529dc284482d9f1a781a5beb0ab153992` only changed documentation. The prototype uses an archive of that successor and the single edit shown above. Rust 1.98.0 built release binaries with thin LTO, one codegen unit, x86-64-v3 and the repository branch alignment flags.

The experiment uses querybrew `067d5d0d118c55ad1df0fd26a8cac583e390f1e5` and its benchmark.py run_benchmark function through a local adapter for the embedding API. The shell SQL adapter cannot invoke Appender. The adapter runs one resident process per version, API and round. It takes elapsed times from inside each driver. Every sample checks both columns and the row count outside the timer. Four rounds per run use three warmups and ten timed samples per workload and version. The second run changes the version order. This gives 80 timed samples per cell across the two runs. Drivers run sequentially with threads set to four on CPUs 10 through 13.

The first verification run uses base, current and prototype in rounds 1 and 4, reversing that order for rounds 2 and 3. The independent repeat starts with prototype, base and current and uses the same reversal pattern. All 1,200 measured samples matched the querybrew CSV after rounding. Build with `cargo build --release --locked -p brew-ffi -p brew-cli -p brew`. The commands below run the isolated release comparisons from the querybrew checkout with the local driver directory in `D`. Use new output directory names for another run.

```sh
taskset -c 10-13 .venv/bin/python "$D/runner.py" verify base candidate local
taskset -c 10-13 .venv/bin/python "$D/runner.py" repeat local base candidate
python3 "$D/confirm.py"
```

The prototype passed the 6 Appender and 18 Insert path tests against its release library. This investigation did not run the full CI suite on the prototype. The evidence covers the measured workloads only.

Artifacts are local under `target/querybrew/appender-analysis/`. See `api.rs`, `api.c`, `runner.py`, `verify.sh`, `local/change.diff`, `hashes.txt`, `verify/`, `repeat/` and `summary.json` for the builds, configuration and samples. The `variants*.csv` files, `gen*.py` scripts, `*.asm`, `*.cg` and `*.exclusive` files contain the comparisons and instruction evidence. Querybrew's perf.py doctor and its record collector found no usable CPU sampler for either driver with perf_event_paranoid set to 4. The offline report under `profiles/report/` contains diagnostics only. Valgrind Callgrind 3.22 provided dynamic counts independently of the native timing runs. Its counts are not measured CPU cycles or hardware stalls.
