# 219. Allocation in PostgreSQL case conversion

## Observations

In a PostgreSQL session, set `threads = 40`, run `CREATE TABLE big AS SELECT i, 'row ' || i AS t FROM range(0, 200000) r(i)` and stream `SELECT i, length(upper(t)) FROM big` through each protocol. In four archived runs the throughput of 59220ee4 relative to c69eb427 varied from −49.51% to +91.62%. Both servers showed two ranges of CPU time per request, 60 to 68 ms and 112 to 137 ms, using process CPU totals divided by ten requests. Both protocols moved together within each process. The runs lack per-request profiles and queue wait durations, so the cause of this variation is open.

Separate simple-protocol samples attributed 1259 of 3961 user-space cycle samples on 59220ee4 to five allocation and deallocation symbols. The scalar loop in `PgFunction::evaluate` copied every input into a `Value` and held the converted strings until it built a vector. Counting server calls to `malloc` for 5 to 10 bytes, the exact input lengths, gave about 400,000 per request on both builds.

## Change

For a strict call with a constant supported collation, `pg_unicode` borrows text, reuses one conversion buffer and copies each result into a `StringColumn`. The largest converted string can keep its capacity for the rest of the batch. Scalar and batch calls share the pinned mappings for upper, lower, initcap and casefold. Inputs requiring decoding and unsupported collations retain scalar evaluation. Read-ahead eligibility stays unchanged.

## Verification

Fixed-input probes check ordered keys, a digest of all DataRow payloads and completion messages. The debug build without queue tracing and with a malloc counter recorded 141 to 162 small requests on the simple protocol and 257 to 285 on extended. The same client against the archived release of 59220ee4 recorded 400,108 to 400,130 and 400,225 to 400,253. Matching debug probes with queue tracing also verified the reduction. The counts include unrelated server activity and exclude other allocation APIs.

The local evidence is in `target/querybrew/pg-upper-a/` in the physical-expression-binding workspace. See `recompute.py`, `summary.csv`, `alloc.c`, `count.py`, `binaries`, `old.count`, `finaltrace.count`, `wirecheck.py` and `REPORT.md`. Release throughput after this change remains unmeasured. A comparison should rotate fresh processes and protocol order, capture CPU and queue waits per request, and separate client validation from a drain-only control.
