# Transitional engine services

R02 establishes instance and connection ownership without replacing existing query, transaction or storage algorithms. These implementations keep direct calls on the existing Shared handle while their owning tasks introduce the final service contracts. This directory is internal and introduces no dispatch table, extra resource owner or public extension API.

| Current implementation | Responsibility retained temporarily | Replacement and deletion owner |
| --- | --- | --- |
| `query.rs` | Parsing, binding, optimization, backend routing, caches and mirror orchestration | R20-R27 and R47; R49 removes the remaining Shared service entry points |
| `native_query.rs` | Narrow SQL recognizers, exact native aggregates and one-shot shell reads | R20-R27; R49 removes direct native access from the query entry |
| `planning.rs` | Native facts, index and relationship selection | R12-R14, R20-R27; R49 removes catalog/physical storage coupling |
| `execution.rs` | Backend-specific Under, backend execution, output, diagnostics and partial-error results | R26-R27 and R30-R32; R49 removes the transitional execution envelope |
| `access.rs` | Prepared point/range/front reads and direct writes, target validation and guards | R28-R29 and R38; R49 removes the Prepared/Shared private dependency cycle |
| `command.rs` | Existing Bound routing, triggers, constraints, loading and embedding writes | R34-R38; R49 removes the monolithic command and write adapters |
| `transaction.rs` | Snapshots, conflict tracking, retry and commit coordination | R39-R40; R49 removes Shared transaction service methods |
| `persistence.rs` | Recovery, catalog/native conversion, checkpoint, background Flight and log retirement | R41-R45; R49 removes the mixed persistence/maintenance adapter |
| `native_storage.rs` | Native writers, sinks, publication, attach/catalog conversion and stored graph facts | R12-R14 and R43-R44; R49 removes physical storage matching from engine services |

The following neighboring modules also retain explicit transitional responsibilities. Their current crate-local names preserve existing call chains; they are not permanent facade implementations.

| Module | Replacement and deletion owner |
| --- | --- |
| `prepared.rs` | R28 moves statement definitions and description; R29/R38 move physical read/write preparation; R47 handles cache dependencies; R49 removes the access adapter |
| `settings.rs` | R34 separates setting descriptions, session state and resource/catalog side effects; R49 removes the combined settings adapter |
| `journal.rs` | R41-R43 separate logical codec, recovery and durability/checkpoint coordination; R49 removes Flight coupling |
| `txn.rs`, `serial.rs` | R39-R40 separate transaction state and source validation; R49 removes direct catalog Rows and executor calls |
| `export.rs` | R45 moves COPY TO output; R49 removes direct result/storage coupling |
| `foreign.rs`, `upsert.rs` | R35-R38 move write/constraint services; R49 removes direct physical storage coupling |
| `mirror.rs` | R12-R18 and R30 replace nested Database construction with shared-resource mirror scheduling; R49 removes this adapter |
| `ordered.rs`, `recluster.rs` | R44-R45 move native ordering and maintenance coordination; R49 removes these engine-side storage adapters |
| `stream.rs` | R32 finalizes result delivery; R49 removes this compatibility adapter. Entry registration binds the receiver to the explicit query identity, and nested registration restores its predecessor on return or unwind; the facade reexports this exact implementation |
| `result/arrow.rs`, `syntax.rs` | R32/R49 finalize output and API utility adapters; the current result retains its single Arc body and Reservation |
| `embedding.rs` | R35-R38 replace the existing catalog/write entry adapters; R49 verifies that only public handle forwarding remains in brew |

Instance resources remain fields of database::Inner. Conn in session owns transaction state, prepared names, local settings and temporary objects, and retains only a Weak reference back to Inner for cleanup. Field order, writer then catalog then journal lock order, last-owner persistence and close error propagation remain unchanged. Methods may live in a service module without moving their state or introducing an extra Arc or lock.

The neighboring `query.rs` now owns the explicit statement scope used by ordinary SQL, Prepared fast paths, named EXECUTE and both backend entries. It borrows the connection's read tracker while the public Budget/Execution views in brew-pipeline carry only existing resource and semantic borrows. Internal output permission is distinct from caller delivery; compiled results retain their existing materialization behavior. Later tasks still own physical backend unification, Prepared access separation and result backpressure.
