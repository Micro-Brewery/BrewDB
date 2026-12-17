# Insert and row input

## What owns a write

The [logical Insert](../../../crates/brew-logical-planner/src/operators/insert.rs) closes a bound append statement. It records a qualified table name, object identifier, expected fields, input relation and result schema. The optimizer may rewrite the input. Every target column remains live even when the client only requests a count.

The [physical Insert](../../../crates/brew-physical-planner/src/operators/insert/mod.rs) is an immutable, unary terminal operator. Its input schema describes rows ready for the target. Its result schema describes the count or projected rows that the statement owner returns. The [engine](../../../crates/brew-engine/src/insert.rs) resolves the destination against the current transaction. The physical plan carries no mutable writer, transaction or reusable execution cursor.

Each execution owns one [InsertGlobalState](../../../crates/brew-physical-planner/src/operators/insert/sink.rs). Its Sink receives only the input side of the write. [WriteWorkers](../../../crates/brew-storage/src/engine.rs) declares whether workers can run concurrently, whether they need source partition boundaries and how many rows to gather. Each InsertLocalState holds one LocalTableWriter. Combining a worker finishes its private input. Finalization seals the input after all workers finish. Only the matching destination can take it, once.

The [engine](../../../crates/brew-engine/src/insert.rs) supplies an ordered worker for buffered rows and serial writers. An outer join may drain unmatched rows after the first worker finishes. Its next worker continues the same batch and any open writer. Storage can supply its own workers through TableWriter. Only the engine holds the publication handle and it checks cancellation before calling finish_with_result.

The global and local state names follow [DuckDB PhysicalInsert](https://github.com/duckdb/duckdb/blob/main/src/execution/operator/persistent/physical_insert.cpp). [DataFusion](https://github.com/apache/datafusion/blob/main/datafusion/datasource/src/sink.rs) distinguishes the plan driving the input from its destination. [ClickHouse](https://github.com/ClickHouse/ClickHouse/blob/master/src/Storages/IStorage.h) lets a storage engine supply its own destination. BrewDB keeps that distinction through its existing Sink and TableWriter interfaces. The engine assembles count and RETURNING results, so Insert needs no read cursor.

## Producing input

| Entry | Delivery |
| --- | --- |
| Planned INSERT, including INSERT SELECT | The vectorized builder prepares the terminal operator on the input pipeline. The compiled driver [compiles the child](../../../crates/brew-exec-compiled/src/driver/mod.rs) and delivers its output to the same execution state. |
| Prepared rows with direct bindings | The direct executor checks eligibility and evaluates defaults. A borrowed row can enter [the transaction write phase](../../../crates/brew-engine/src/insert.rs) directly. It cannot outlive the call. |
| Database::append | An in-memory row table with matching values and no expression, foreign key or clustering work can borrow the caller's rows. Other inputs go through conversion and ordered batches. |
| Rust and C Appender | The [engine handle](../../../crates/brew-engine/src/appender.rs) builds a typed column per field on its creating connection. The C handle uses the same Appender. |
| Connection::load and [PostgreSQL COPY](../../../crates/brew-protocol-pg/src/session/copy.rs) | Validate column positions, lengths and types before delivery. The protocol owns the transaction spanning COPY messages. |

Compiled admission may decline the input before execution. A running producer's error ends the write. The engine cannot replay the input through another backend. EXPLAIN shows the operator without opening a writer. EXPLAIN ANALYZE executes once. The Insert counter distinguishes received candidates from affected rows.

[OrderedDelivery](../../../crates/brew-pipeline/src/serial.rs) drives the sink for preformed batches and compiled output. Already evaluated rows needing generated expressions use [ChunkScan](../../../crates/brew-logical-planner/src/operators/chunk_scan.rs) with a bound projection. A [TableScan adapter](../../../crates/brew-physical-planner/src/operators/table_scan/chunks.rs) opens a fresh cursor over the batches. Zero-column input retains its row count when a default supplies every value.

## Visibility and failures

The engine rechecks target identity and layout under the writer lock. A saved load target also records the database instance, defaults and generated expressions. Dropping a table and creating another with the same name invalidates an open handle. Explicit transactions retain their own write sets. Autocommit settles a successful statement or flush. Earlier successful autocommit flushes remain visible after a later failure.

* **Row storage** retains ordered chunks until the statement can validate CHECK and foreign key constraints, detect conflicting keys and evaluate fallible projections. The transaction coordinator stages the mutation, journal and write set together. A mixed ON CONFLICT update and insert applies the resulting table image together. Preview relations for CHECK, excluded rows and RETURNING are private.
* **External storage** opens a TableWriter lazily by default. A table that advertises supports_parallel_write opens the writer before scheduling input and must provide its worker factory. An absent factory or worker error fails the statement without retry. An empty input releases an eagerly opened writer through abort. CHECK, foreign keys and RETURNING require ordered delivery and defer opening the writer until the batch passes constraint validation. Dropping an unfinished writer calls abort. A writer consuming itself in finish owns cleanup on failure. The interface has no rollback after publication, so an explicit transaction or conflict action requiring that capability is refused before delivery.
* **Initial file load** writes private lanes for eligible empty tables. The [key check](../../../crates/brew-engine/src/insert.rs) keeps a shared set of keys and reports a duplicate from its current row. A failed load cannot replay the source to recover an error message. Only the matching sealed stream can be published. Eligible file CTAS uses the same [Cask TableWriter](../../../crates/brew-storage-cask/src/store.rs) and worker factory. Catalog creation and ordinary CTAS remain DDL operations.

The budget accounts for buffered chunks, Appender column capacity, owned variable-length data and the streaming key index. Ordered row storage may retain a whole statement. The key index grows with the distinct keys. Neither buffer spills. Exhausting a reservation fails the operation. These charges measure retained engine allocations and do not bound the process's RSS or private allocations in an external writer.

## Row boundaries

Each field has one [Builder](../../../crates/brew-vector/src/vector.rs). The Appender borrows a matching value or NULL and converts other values to the logical target type. A flat column writes directly to its native buffer. A short string lives inside its view, a long string in the column arena. Nested columns follow Builder's existing deferred layout. The reservation grows with column capacity, null masks, arenas and nested values.

A complete flat column shares its pages with the sealed chunk. Sealing first prepares all vectors and any unfinished row. After the batch reservation succeeds, the chunk takes ownership of the pages and fresh builders take over the next row. A failed seal leaves the original columns available for a retry. Completed chunks go through the connection's ordered delivery to physical Insert.

The column cursor advances after a successful push. A failed cast or reservation leaves the cursor in place. Only end_row completes a row. Each column contains the same completed prefix and may contain one further value. A flush seals the completed prefix and retains that extra value, even if every column has one. Automatic delivery starts at 262,144 queued rows.

An explicit close consumes the handle and reports an unfinished row or a write error. Drop makes a best effort to flush a handle at a row boundary. The handle detaches submitted chunks before calling the engine, so Drop cannot retry a rejected batch. Use explicit close when the caller needs the final status.

## Verification

[Cross-entry tests](../../../crates/brew/tests/insert_paths.rs) check constraints, schema changes, defaults, transaction visibility, memory refusal, automatic flush and execution reports. [External writer tests](../../../crates/brew/tests/custom_storage.rs) observe delivery, abort and finish on success and late failures. [Protocol tests](../../../crates/brew-protocol-pg/tests/server.rs) cover cancellation, disconnect, a late constraint error and fragmented binary COPY. The [C ABI tests](../../../crates/brew-ffi/src/lib.rs) exercise connection ownership and handle errors.
