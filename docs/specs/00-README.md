# BrewDB architecture

## Current project

BrewDB is a single-node analytical database. Applications can embed the engine or connect through a PostgreSQL protocol server. Both routes share the same planner, execution backends and transaction manager. Cask stores native database snapshots.

## Reading the architecture

| Architectural question | Design |
| --- | --- |
| How does a statement become a result? | [Query lifecycle](04-architecture.md) follows a request from the client through planning and execution to completion. |
| Which changes can a reader see, and what survives a restart? | [Storage and transactions](05-storage.md) explains snapshots, publication and recovery. |
| Which parts of the system can change independently? | [Package boundaries](18-package-layout.md) describes dependency direction and shared interfaces. |

The [reference index](reference/00-README.md) leads to subsystem designs, validation procedures, measurements and historical proposals.
