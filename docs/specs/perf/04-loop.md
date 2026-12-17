# The development loop

This note records a historical four-size development ladder. Current PR validation uses the complete suites and settings in [AGENTS.md](../../../AGENTS.md); a smaller ladder does not replace those comparisons. See [current benchmark integration](../bench/15-brewdb-bench.md#current-runner).

## The command

Prepare one explicit querybrew configuration for each input size, with separate data and database paths and the intended systems, warmups and repetitions. Run them from the brewdb repository root:

```sh
for rows in 1k 10k 100k 1m; do
  cargo xtask bench --config "/path/to/configs/clickbench-${rows}.json" default
done
```

The file names label prepared configurations; there is no querybrew --rows flag or separate Rust benchmark binary. Preserve the raw samples and binary manifests from each target/querybrew/run-* directory. The observations below describe the original experiment and its machine, not a new measurement of the current build.

## What to read out of it

Four rows and one block, in this order.

**`query time`** is what each engine says the queries cost it, and it is the row the public board publishes and the row the ratio is taken on. Use it for the headline.

**`hot cpu`** is the row that cannot be bought with hardware. A change that improves query time and leaves CPU alone bought its win with cores. A change that improves CPU is real work. Report both, always, and if only one can be quoted, quote CPU.

**`peak RSS`** is set by the single worst query and by nothing else, so it moves in steps rather than smoothly, and a change that halves the memory of thirty nine queries and leaves q34 alone does not move it at all.

**`vs duckdb on 41 shared`** is the number the goal is about.

**`where brew spent it, by kind of operator`** is the block at the bottom, and it is the work list. If a change was meant to move FileScan and Aggregate moved instead, something else happened.

## Why the ladder and not one size

The four sizes say different things and all four are needed.

At 1k and 10k almost nothing is being measured except what it costs to start, and we win both by a wide margin. That lead is real and worth protecting, since the per query floor is one of the four axes, but it is not evidence about the engine.

At 100k we use four times less CPU than DuckDB and are 1.7 times behind on wall clock, which is the clearest single picture of the parallelism gap that exists anywhere in the data.

At 1m the CPU curves cross and we start to lose on both axes, which is where the per row costs become the story.

Reading any one of the four alone gets you a wrong conclusion, and reading 1m alone gets you the specific wrong conclusion that our per row cost is worse than DuckDB's as a general fact, when it is better at 100k and worse at 1m.

## Before anything gets claimed

The ladder is a development number and the harness says so in its own output. Two things have to happen before a number leaves the repository:

1. Run it at 10m. Every win at 1k and 10k evaporates there and some wins at 1m do too, so 10m is where a change proves it scales rather than that it moved a constant.
2. Run all 43 queries. Today we run 41 and skip q19 and q33 because the hash aggregate does not spill, and every ratio we quote carries that asterisk until F3 removes it.

## The rule that keeps this honest

DuckDB loads the file into its own format first and is timed on that. We read the Parquet where it lies and decode it inside every query. The harness prints both facts in the `storage` and `load` rows and it is right to, because it is the largest single structural difference between the two columns and it is 52.9 percent of our CPU.

Until F2 exists, every comparison we publish has to carry both rows. After F2 exists, the native format column becomes the headline and the Parquet column stays as a second row, because reading somebody else's file quickly is a real thing to be good at and dropping the measurement the moment it stops flattering us is not.
