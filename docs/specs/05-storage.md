# Storage and transactions

A BrewDB instance coordinates concurrent connections within one process. The storage layer supplies a consistent view of the database to each transaction. It separates the lifetime of a query, the visibility of a commit and the lifetime of a database file.

## Reading a snapshot

A transaction reads a catalog and table versions visible to it, including its own changes. Readers can continue using an older snapshot while newer changes become visible to other transactions. Storage retains the data needed by active readers.

The planner and both execution backends use shared storage interfaces. A reader can request just the columns a query needs. The storage provider decides how to obtain them from memory, a native snapshot or an external file.

## Committing changes

Execution stages changes under the transaction. At commit, the transaction coordinator checks for conflicts and coordinates publication. Serializable validation also considers the data the transaction read. A rollback discards unpublished changes.

For a persistent database, the journal records changes between checkpoints. A commit can become durable before the next snapshot is written. This separation lets the database accept writes while it prepares a checkpoint.

## Checkpoint and recovery

Cask stores the native columnar snapshot. A checkpoint writes the data and catalog before publishing the new generation. The published snapshot records how far the journal has been incorporated.

On restart, the database opens a committed generation and replays the required journal entries. It can retire covered journal segments after publication. Reuse of older storage also depends on which generations remain visible to readers.

## External data

File providers expose external data such as Parquet through the storage interfaces. They own format decoding and file access. Native recovery applies to BrewDB's own database state. SQL dialect compatibility, external format support and native database file compatibility are separate guarantees.

See the [storage design](storage/00-README.md) for the individual read, write and recovery paths.
