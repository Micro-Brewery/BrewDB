# 217. Ordered PostgreSQL projections over text and integers

## The problem

In the earlier polars02 runs, a single PostgreSQL client with 40 threads lost throughput between #82 (`c69eb427956b182e1f72e501b5a0692b0221b322`) and `161fdb1124a89968ff149c743381ef2824c2d816`. The first two columns of measurements below are the median changes in the archived paired runs. The last two columns count pipeline instances in a separate debug diagnostic on the latter revision and with this change.

| Second column | Simple protocol | Extended protocol | Instances before | Instances after |
| --- | ---: | ---: | ---: | ---: |
| `length(upper(t))` | -72.86% | -71.84% | 1 | 8 |
| `abs(i)` | -40.30% | -46.40% | 1 | 8 |
| `cast(i as integer)` | -48.37% | -46.02% | 1 | 8 |
| `length(regexp_replace(t, '[0-9]+', 'x'))` | -29.36% | -34.97% | 8 | 8 |

Use a PostgreSQL session with a streaming row sink. Run `SET threads = 40` and `CREATE TABLE big AS SELECT i, 'row ' || i AS t FROM range(0, 200000) r(i)`, then select `i` and each expression from `big`. PostgreSQL EXPLAIN shows a sequential scan. The prepared project and the metrics of the one pipeline show why the first three projections ran serially. Each can throw and needs the prefix of the failing batch. Each also had a step that declined read-ahead, so the pipeline could only run one instance. The scan's existing work estimate gives eight instances for these queries when parallelism is allowed.

## The change

The prepared calls opt in at the implementations that evaluate them. PostgreSQL `upper` uses pinned Unicode tables and a constant collation OID. The registered `length` and its final narrowing cast already supported read-ahead. The three signed integer `abs` overloads call `checked_abs`. Explicit narrowing from bigint to integer or smallint and from integer to smallint runs through the intrinsic `__brew_pg_number`. These integer conversions check the range of each value. All these operations can be repeated on shorter prefixes and discarded if a preceding row fails.

Every operand and sibling still has to qualify. Registered calls must be immutable, free of side effects, parallel safe and retry safe. The change leaves `can_throw` intact. Only a single qualifying projection between an ordered scan and a bounded ordered streaming root can use this path. The root holds later morsels until the earlier ones finish. Within a failed batch the project retries shorter prefixes to find the first failing row even if another expression failed first in evaluation order.

## Results and limits

The streaming tests check NULL, Chinese text, integer limits and cancellation. One test makes an earlier worker wait for a later worker to report an error in the same projection. Another puts real bigint and integer errors at keys 32785, 32786 and 170000 and checks the complete ordered prefix, SQLSTATE and message. After failure or cancellation, the database memory charge returns to zero. The simple and extended wire checks matched the archived hashes on all eight successful requests. All 30 failing requests returned the expected prefix and error at key 65535, 65536 or 196609, followed by a successful query on the same connection.

The regex query hit backpressure in all four diagnostic executions on each build. In 43 of 50 blocked sink calls the ready queue was empty and later morsels had filled the read-ahead allowance. The threshold was 16384 rows. Admission checks whole batches, and the current morsel must still make progress. The instrumentation counted retries under the queue lock and affected scheduling. These observations establish that workers can wait for earlier morsels. They do not explain the variation between historical throughput rounds. Queue bounds and reservations are unchanged.

The archived inputs are in `target/querybrew/abcd/` on the original workstation. Local evidence in `target/pg-ordered-projection/` includes `probe.patch`, `baseline.log`, `candidate.log`, `checks.log`, `repeat.log` and `wire1.log`. Run `cargo test --locked -p brew-engine --lib -- execution_tests::postgres_` to reproduce the correctness checks. This investigation measured execution paths only. Release throughput and profiles remain unmeasured for the new code. An isolated comparison should repeat the archived `pg.py` workload on sequential release builds with the same clients, warmups and repetitions, including the regex control and one-thread runs.
