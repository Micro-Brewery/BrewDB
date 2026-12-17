# Transactions, recovery and space reuse

## 07.1 Durability layers

The native snapshot protocol publishes pages and directories through a catalog slot. The database journal makes eligible transaction changes durable between checkpoints. Transaction visibility, log commit and native-generation publication are separate boundaries.

The [transaction coordinator](../../../crates/brew-txn/src/coordinator.rs) validates serializable reads and merges the private snapshot under the committed state lock. It publishes staged records only after a successful merge. Rollback releases claims and discards the private state and journal. The engine then handles file synchronization and checkpoint scheduling according to the database settings.

Each serializable statement registers a [read set](../../../crates/brew-txn/src/serial.rs) before execution, including empty results and missing keys. The [physical planner](../../../crates/brew-physical-planner/src/planner/read_set.rs) collects independent table accesses and prepares their filter and projection steps through the last safe filter. Programs capture the statement time zone and bound parameter values. If an unsafe expression prevents replay, the preceding safe filter still protects its full range. A scan with no such filter protects the entire table.

Commit checks changed rows against both images. When row positions change, validation compares the projected results with duplicate counts preserved. Failed replay conservatively reports a serialization conflict. Each invocation owns its expression state. No plan or backend is needed at commit.

The journal logs appends, updates, deletes and replayable DDL. Other changes can require a checkpoint at commit. [Journal integration](../../../crates/brew-txn/src/journal.rs), [log implementation](../../../crates/brew-storage/src/txn/log/mod.rs)

The durability promised by a return from COMMIT also depends on its configured synchronization policy. Do not test a relaxed mode and describe it as a synchronous power-loss guarantee.

## 07.2 Log and anchor

A file-backed database uses a companion `<database>.wal/` directory with log lanes and segments. Records carry logical operations; replay restores them in the required committed order against the checkpointed schema.

The native catalog stores a log anchor containing database identity, durable cut and per-lane replay positions, with void timestamps supported by the format. A checkpoint publishes the anchor before recycling covered segments. A crash in between must not apply the same committed change twice. [Anchor](../../../crates/brew-storage-cask/src/anchor.rs), [replay](../../../crates/brew-storage/src/txn/log/replay.rs)

Records larger than supported staging limits, unsupported value encodings and schema changes outside replayable DDL use the database's checkpoint fallback. A WAL format primitive alone does not establish coverage for every SQL write.

## 07.3 Snapshot publication

The writer writes pages, table directories and the catalog, syncs them, writes the alternate generation slot and syncs again. Opening chooses the highest valid committed catalog.

A torn slot, truncated catalog or out-of-bounds span cannot be accepted merely because its generation is newer. Both valid slots and invalid candidates are part of recovery tests. Required data corruption after publication is reported rather than silently treated as an older logical row.

Fresh-file rename publication and in-place generation append have different crash cases. Test each path used by database persistence.

## 07.4 Mutable and frozen rows

`brew-storage` has hot stripes, frozen stripes, delete vectors, undo and horizon/graveyard structures. Mutable-row visibility is governed by transaction timestamps and state, not by whether a row's bytes are already in a native page. [Stripe directory](../../../crates/brew-storage/src/stripes.rs), [hot rows](../../../crates/brew-storage/src/hot.rs), [undo](../../../crates/brew-storage/src/undo.rs)

Delete vectors combine a checkpointed base representation with later entries. Native snapshots also persist gone and patched row information through catalog extensions. Any summary or index consumer must respect current visibility. [Delete vectors](../../../crates/brew-storage/src/deletes.rs), [native row overlays](../../../crates/brew-storage-cask/src/lib.rs)

Freezing, thawing and hot-image codecs have their own ownership and persistence interfaces. Their existence does not establish that every conceptual background policy in earlier designs runs automatically for every table. [Freezer](../../../crates/brew-storage/src/freezer.rs), [hot images](../../../crates/brew-storage-cask/src/images.rs)

## 07.5 Free extents and readers

The native free list tracks runs no longer named by a new generation. Reuse waits until the older slot can no longer name them and in-process reader holds no longer cover them. Extents freed at generation g become candidates at g+2 or later subject to those holds.

Catalog holds and per-table reader holds differ. Keeping a reader for an unchanged table should not pin every other table's superseded extents. Vectors, dictionary payloads and pages can retain the relevant table hold. [Free-space implementation](../../../crates/brew-storage-cask/src/free.rs)

The hold mechanism does not track readers in another process. The implemented operating boundary is one process per database file, not unrestricted concurrent independent processes.

## 07.6 Compaction and VACUUM

Space reuse, rewriting live rows, and truncating a file are different operations. Database VACUUM and checkpoint paths determine which is performed, which locks/readers are involved and which derived structures are rebuilt or invalidated. [Database integration](../../../crates/brew-engine/src/persistence.rs), [vacuum tests](../../../crates/brew/tests/vacuum.rs)

A rewrite can alter ordinals or physical layout. Graph links, sorted projections and statistics must be valid for the resulting generation before reuse. An unused extent is not necessarily reclaimable while an old reader remains alive.

## 07.7 Verification

Exercise transaction commit/abort, reads across writes, process reopen, WAL replay, anchor publication, old-reader holds, free-space reuse and partial publication. Crash tests must identify the filesystem operations and sync policy they inject around.

Existing test families include [storage](../../../crates/brew/tests/storage.rs), [checkpoint](../../../crates/brew/tests/checkpoint.rs), [journal](../../../crates/brew/tests/journal.rs), [transactions](../../../crates/brew/tests/transactions.rs) and native/log module corruption tests. This source audit does not claim a new run of those suites.
