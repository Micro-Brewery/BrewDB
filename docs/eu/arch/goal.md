# BrewDB Product Positioning and Design Goals (L0)

[中文](../../zh/arch/goal.md) · English

BrewDB is an embeddable real-time analytics database for application developers. Applications can continuously append records, correct existing records by primary key, and use SQL to analyze the latest committed data directly.

## Core use case

An application accepts new orders and updates the amounts or statuses of existing orders while serving aggregate queries for a dashboard and running long reports. Continuous appends and updates by primary key are equally important, though their proportions may vary across workloads.

## Correctness and visibility

- Once a commit succeeds, every new read view acquired by any connection to the same database instance sees that commit or a subsequent update. No manual refresh is necessary.
- Once a query acquires a snapshot, it uses the same view of the data until it finishes. Concurrent updates cannot cause a report to mix old and new versions.
- In durable mode, writes acknowledged as successful must be recoverable after a process crash.

### Acceptance example for the order dashboard

The database initially holds two orders for 100 yuan and 50 yuan. Report A acquires a snapshot before the correction and keeps running. After each successful commit, another connection queries the dashboard using a fresh read view.

| Operation | Order count and total in Report A | Order count and total in a new query |
|---|---|---|
| Initial state | 2 orders, 150 yuan | 2 orders, 150 yuan |
| Correct the first order from 100 yuan to 80 yuan by primary key and commit | 2 orders, 150 yuan | 2 orders, 130 yuan |
| Append an order for 20 yuan and commit | 2 orders, 150 yuan | 3 orders, 150 yuan |

The corrected order must count exactly once. Since the initial and final totals are the same, the acceptance test must check both the order count and the total. In durable mode, terminate the process immediately after the final commit succeeds and reopen the database. A query must still return 3 orders totaling 150 yuan, with individual amounts of 80 yuan, 50 yuan, and 20 yuan.

## Priorities and acceptance criteria

1. Correctness, snapshot consistency, and the recoverability of acknowledged writes are mandatory.
2. The top performance goal is fast queries under sustained writes. Run dashboard aggregations and long queries concurrently under three workloads covering appends only, updates by primary key only, and a mix of both. Record sustained write throughput, P95 and P99 latencies for commits and for each query class, peak memory usage, and the failure rate. Report results separately when updates concentrate on a few primary keys.
3. Preserve support for complex SQL analytics on a single machine. Separately compare analytical performance against the original BrewDB using the same environment and workload.

Numerical thresholds will be set once the hardware configuration and test workloads are fixed.

## Product scope

Embedded deployments on a single machine can run independently. The architecture leaves room for a standalone service and distributed deployments. A future object storage deployment will use S3 as its only external dependency for persistence.

Acceptance of the first release does not require a distributed cluster, support for highly concurrent transactions across multiple tables, or full replication of the legacy interfaces.
