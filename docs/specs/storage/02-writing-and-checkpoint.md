# Writing and checkpoint publication

## 02.1 Integration

Database persistence and the eligible native load sink connect SQL-produced chunks to `brew_storage_cask::Writer`. The writer can create, extend or replace tables while carrying forward unchanged tables by directory reference. One committed catalog covers the resulting database snapshot. [Database persistence](../../../crates/brew-engine/src/persistence.rs), [Cask writer](../../../crates/brew-storage-cask/src/store.rs), [writer](../../../crates/brew-storage-cask/src/lib.rs)

The current writer is beyond the first single-instance implementation. The native sink separates preparation, dictionary merging, page encoding and placement. It does not assemble the complete input table merely to call the file writer.

Different write shapes can take different paths, including transactional mutable state, bulk native loading and checkpoint rewrite. A streaming bulk path is not a claim that every DML statement writes its final native page immediately.

## 02.2 Parallel preparation

`Preparer::prepare` builds a stripe outside the shared writer lock. Plain columns are encoded from the stripe; dictionary columns first receive stripe-local codes. The stripe can release its original rows after preparation.

`Writer::merge` merges local dictionaries into global domains under the shared lock and returns local-to-global mappings. `Merged::pages` encodes globally mapped codes and dictionary blocks outside that lock. `Writer::write` assigns and writes the resulting buffers under the placement lock. [Four-stage implementation](../../../crates/brew-storage-cask/src/prepare.rs)

This arrangement reduces serial encoding and retained rows while preserving dictionary identity. It still has shared merge and placement work, and preparation concurrency can increase working memory. Report actual stage times and in-flight stripes.

## 02.3 Logical order

The native sink tracks source order separately from completion and file placement order. A parallel encoder may finish later-source work first without redefining logical table order. The committed directory and row-ordinal mapping must preserve the source contract.

Any reorder or clustering transformation must be explicit. A sorted projection is separate from the base order. Dictionary ranking can change code assignment without sorting table rows.

## 02.4 Dictionary growth

Stripe buffering can be bounded while a global dictionary still grows with distinct values. The writer applies sample-based admission and a shared dictionary-memory cap, currently 512 MiB by default, and can demote growing columns. Earlier parts may remain dictionary-coded while later parts use other representations. [Preparation and cap](../../../crates/brew-storage-cask/src/prepare.rs), [dictionary contract](04-encoding-and-dictionaries.md)

Demotion is not loss of data. Raw or independently encoded later values must still be read, filtered and included in counts. Any whole-column summary or postings path must know which rows its coded prefix covers.

The cap does not establish a process-RSS bound. Include stripe buffers, merge mappings, statistics, file cache and other state in load measurements.

## 02.5 Publication

After closing table directories, the writer serializes and writes the new catalog. It syncs pages and directory bytes before publishing the new slot, writes the alternate header slot, then syncs that publication. This order is the snapshot commit protocol.

The previous slot remains until overwritten by a later generation. Extents referenced by a readable old generation cannot be reused merely because the new catalog no longer names them. [Generation and reuse](07-transactions-and-recovery.md)

### Initial INSERT and CREATE TABLE AS

An eligible autocommit INSERT into an empty table and CREATE TABLE AS with an unused name share [load admission and installation](../../../crates/brew-engine/src/insert.rs). The instance writer lock serializes file changes. The engine lands any background checkpoint, checks the current target and selects a store. If committed records remain above the log anchor, it checkpoints them and rechecks file eligibility before opening the load. Otherwise recovery could replay a logged CREATE over a generation that already contains its table.

[CREATE TABLE AS](../../../crates/brew-engine/src/command.rs) reads its source under a shared state guard and reacquires exclusive access before publication. The engine checks creation conflicts again, builds the new table in a private copy of the state and installs the snapshot there. INSERT checks the existing table's identity, schema and emptiness before installing into its private copy. Both paths validate the snapshot name, schema and row count.

The [Cask load](../../../crates/brew-storage-cask/src/store.rs) supplies the reader for the generation being written before switching slots. That generation includes table declarations and current sequence counters. A failed installation leaves the old slot visible. For a new file the slot is private until rename, and failure before rename discards the scratch file. After publication the engine swaps in the prepared state without another path lookup. Ordinary external writers keep their existing contract. The [default store adapter](../../../crates/brew-storage/src/persisted.rs) for legacy stream writers reopens the published table through the same store.

If the final file sync or parent directory sync fails after a visible switch, the engine installs the visible state and reports uncertain durability. On a failed slot write, Cask checks the selected slot against both the original and the proposed slot, including the offset, length, generation and checksum. Only the original slot establishes that the switch failed. The proposed slot establishes visibility with uncertain durability. Any other result, including a failed read, leaves the outcome unknown.

An unverifiable switch, an uninstalled published snapshot or an unwind during publication and installation requires releasing the instance and reopening the database. The engine records that error before releasing the state guard. It rejects subsequent SQL and prevents checkpoint or shutdown from overwriting the main file with stale state. Recovery never reruns the input query.

Embedded callers can handle this error with [`try_with_catalog`, `try_with_catalog_mut` and `try_table_names`](../../../crates/brew/src/database.rs). When reopening is required the closures never run. The original methods without a `Result` panic after releasing the guards in this case. Both mutable methods retain the existing policy of deferring checkpoint errors. An application that needs confirmation of persistence should check the result of `CHECKPOINT` or `close`.

## 02.6 Checkpoint and WAL

A transaction commit can be durable through the WAL before a checkpoint writes native pages. Checkpoint publishes a log anchor in the native catalog before retiring covered log segments. Large writes or unsupported log encodings can take a checkpoint path instead of ordinary row logging. [Journal integration](../../../crates/brew-txn/src/journal.rs)

Automatic checkpoint settings and explicit CHECKPOINT belong to database transaction integration. Finishing a standalone native writer does not prove that the SQL transaction manager's entire durability contract was exercised.

## 02.7 Validation

Verify close/reopen, multiple tables, carrying forward unchanged tables, append versus replacement, parallel source order, dictionary demotion and failed publication. Check that interrupted writes leave either the previous complete snapshot or the newly complete one, with recovery handling logged commits separately.

Load performance records input and native file identities, rows, schema, threads, memory, dictionary state, stage timings and final file bytes. Include secondary-structure construction rather than hiding it after the load timer. [Measurement](11-measurement-and-testing.md)
