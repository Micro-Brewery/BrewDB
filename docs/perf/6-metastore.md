# 6. Metastore acknowledgement and recovery

**Propose the append-only WAL for M1.2, pending review.** With the same 128 requests, the WAL acknowledged a decision in 477 µs at the median versus 1,227 µs for one immutable file per transaction. Warm reopen took 1.59 ms versus 5.71 ms. A second run also favored the WAL. The [contract](../en/design/metastore-txn.md#13-managed-commits-and-recovery) leaves table payloads opaque.

## What ran

Base `fbecceef` contained a crate skeleton and no executable backend to time. The two layouts use the same [release test driver](../../crates/brew-metastore/tests/persistence/main.rs) and [frame codec](../../crates/brew-metastore/tests/persistence/frame.rs) at `3f27c4f0`. Binary SHA-256 was `76d977f8ac4f4245534f621c8d981330ec7577c64e2bf96b56bcca0c6f6f8072`. Linux 6.8.0-147-generic x86_64, Intel Xeon Platinum 8168 guest, Rust 1.98.1, ext4 under /tmp on /dev/sda1. Both use the Rust standard library for persistence. The Unix integration tests use libc for SIGKILL. No metadata database dependency was added.

- **WAL.** Append one length-delimited frame containing the request and decision, then sync the file. Sync the directory at open. Replay complete frames on reopen and truncate an incomplete suffix. A complete frame with a bad checksum fails recovery.
- **Files.** Sync a stage file, rename to its next sequence number and sync the directory before acknowledging. Discard an unpublished stage and replay published files in sorted order. Reject sequence gaps and incomplete published files.
- **Common work.** One process owns a fresh directory. One mutex serializes validation, encoding, persistence and in-memory publication. Each of 32 groups creates two keys, updates one, rejects a stale two-key batch and commits a valid two-key batch. Each value is 256 bytes. The timer starts after request construction and includes the decision barrier, including for conflicts. Reopen includes reading all frames and rebuilding history, attempt bindings and retired IDs. The test compares the entire recovered state to the original and to its paired layout after timing.

## Measurements

Each invocation alternates layout order for 12 pairs. Exclude the first two pairs. Values are median µs (inclusive Q1–Q3) pooled over ten retained rounds per layout. Each request class has 320 observations, all decisions have 1,280 and reopen has ten.

| Operation | WAL | Files | WAL repeat | Files repeat |
|---|---:|---:|---:|---:|
| create | 502.0 (446.0–541.6) | 1229.8 (1126.2–1285.0) | 423.5 (393.8–483.7) | 922.2 (881.8–1066.3) |
| update | 458.6 (427.5–502.0) | 1223.0 (1113.5–1275.4) | 401.1 (384.6–426.6) | 910.9 (872.8–1040.6) |
| conflict | 476.0 (432.8–525.3) | 1228.3 (1122.6–1285.0) | 410.7 (387.1–448.1) | 914.4 (877.6–1060.6) |
| batch | 478.7 (433.4–522.1) | 1223.1 (1131.9–1281.8) | 411.7 (390.3–451.4) | 916.3 (878.8–1059.6) |
| all | 476.8 (434.8–524.9) | 1226.8 (1124.1–1280.9) | 410.8 (388.5–447.3) | 916.4 (877.8–1056.5) |
| reopen | 1593.8 (1491.7–1748.7) | 5710.2 (5578.7–5749.6) | 1362.9 (1311.9–1509.3) | 4680.3 (4372.1–5598.1) |

The file layout incurs an extra directory barrier per decision and opens 128 files during replay. The experiment measures the combined cost. It does not isolate individual syscalls. Absolute latencies shifted across runs. Neither run evicted the page cache or measured throughput under load.

## Fault boundaries

Both layouts passed all three child-process kills per invocation. A half-written frame left both old values visible and the new attempt unresolved. Killing after durable publication before reply, or after the caller received the reply, preserved both new values and the decision. Retrying with the same ID, reopening and retrying again produced one logical change. Additional tests cover concurrent writers at one version, changed payloads, stable conflicts after conditions change, recreation with a fresh identity and corrupt frames.

This comparison covers process death with a live kernel. It cannot establish power-loss safety or detect every lost suffix. A complete unsynced WAL frame can survive a kill. An unacknowledged write requires decision lookup. The prototypes assume exclusive access and retain full requests and history. Before production, define an initialization marker, format compatibility, writer exclusion, integrity and retention rules, checkpoint bounds and recovery from missing or damaged storage. Recheck longer histories, larger payloads, disk-full failures, grouped flushes and contention before setting operational targets.

## Reproduction

```sh
mkdir -p target/querybrew/metastore
for trial in primary repeat
do
  BREW_M11_SAMPLES="$PWD/target/querybrew/metastore/$trial.csv" \
    cargo test --locked --release -p brew-metastore --test persistence -- --test-threads=1
done
```

Each CSV contains layout, zero-based round, operation, index and elapsed nanoseconds. Keep rows from round 2 onward. Divide by 1,000 for µs and use inclusive quartiles. Aggregate all operations except reopen for the all row.
