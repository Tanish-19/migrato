# Migrato architecture

```mermaid
flowchart LR
    App[Application writers] --> MySQL
    MySQL -->|Locked boundary and InnoDB read views| COPY[Migrato streaming COPY]
    MySQL -->|ROW and FULL binlog| Debezium
    Debezium -->|One routed Kafka partition| CDC[Migrato transaction replay]
    COPY --> PG[PostgreSQL]
    CDC --> PG
    PG --> Verify[Verification and cutover]
    MySQL --> Verify
    Worker[Local worker and SQLite progress] --> COPY
    Worker --> CDC
```

## Correctness invariants

- The connector is live before Migrato selects its snapshot boundary. A captured marker transaction and a durable Kafka Connect source offset covering its GTID prove this. The source global read lock covers opening every repeatable-read snapshot and obtaining the next binlog coordinate. All readers share that boundary.
- PostgreSQL publishes the snapshot, constraints, plan and first replay offset in one commit. A lost source read view means retrying the entire transaction from a new boundary.
- A single connector task routes transaction metadata and table events into one pre-created Kafka partition. The producer has one in-flight request and the stream is append-only. Replay requires complete transaction ordinals and rejects gaps or conflicting duplicates.
- The snapshot contains transactions before its next binlog coordinate. Replay applies complete transactions at or beyond that coordinate. PostgreSQL commits changes, event identities and the next offset together. Kafka commits follow PostgreSQL.
- Authoritative checks run under a writer fence after a captured barrier transaction has committed at the target. Route activation and durable target state share a PostgreSQL transaction.

## Initial scope

One MySQL 8.4 primary with stable binlog lineage, one migration per dedicated empty PostgreSQL schema, named InnoDB base tables with supported primary keys, no DDL during migration, and no target writes before cutover. Application integration must fence every source writer and honor the target route. Kafka retention must preserve the reader offset and MySQL must retain connector recovery coordinates. The demonstration workload implements the writer contract with a MySQL advisory lock and durable PostgreSQL route. A deployment without that integration requires its own adapter.

## Failure handling

The PostgreSQL checkpoint is authoritative for replay and route activation. Local SQLite stores worker status, retry history, and progress for the CLI. A crash after a sink commit can leave the Kafka group offset behind. The next worker explicitly seeks the PostgreSQL checkpoint. A connector replay can also append an older event at a new Kafka offset. The stored transaction and event identifiers distinguish that delivery from an unapplied event.

Target constraints, source transactions and target progress share the same transaction boundary. An incomplete source transaction, an offset gap or a conflicting event identity stops replay. Cutover drains the ordered stream through a new captured marker while all integrated writers hold to the fence. The application route and the engine's completed state commit together in PostgreSQL.
