# Migration operating guide

Use the [CLI reference](CLI.md) to set up the local stack, select a configuration, or run the isolated interview demo.

## Snapshot and capture

Migrato requires a single MySQL 8.4 primary with GTID mode, an unfiltered ROW/FULL binlog, stable source UUID and binlog lineage, and strict dates. Target tables and the Kafka namespace must be dedicated to this migration. Concurrent DDL, source failover, log rewrites, Kafka topic replacement and target writes before cutover are outside the supported scope.

Migrato creates a marker table and provisions a single Debezium task in `no_data` mode. It reads the ordered stream from its current end, writes a unique marker, and waits for its transaction END and a persisted Kafka Connect offset covering its GTID. This readiness check is stronger than Connect's RUNNING status because the connector must capture a new committed write and durably store a restart position past it. The Compose worker flushes source offsets every second. Protect that offset topic and Debezium schema history alongside the ordered CDC topic.

A short MySQL global read lock holds back commits while each configured reader establishes a consistent REPEATABLE READ transaction. Migrato reads the next binlog file/position before releasing the lock. A transaction committed before the coordinate belongs to the snapshot. A transaction whose row events begin at or after the coordinate belongs to replay. Migrato fails if it observes a transaction split by that boundary. GTIDs identify source transactions across connector retries. Run against durable MySQL settings such as `sync_binlog=1` and `innodb_flush_log_at_trx_commit=1` for crash durability.

Each snapshot reader keeps a bounded batch in flight while one PostgreSQL transaction owns schema creation and COPY. Additional reader sessions prefetch scans under the same snapshot boundary. Foreign keys are added after copy and validated by PostgreSQL. A failure before the snapshot commits rolls back the target schema and its checkpoint. A resumed worker opens new read views and copies the full selection again.

## Replay and recovery

Kafka Connect uses a RegexRouter to send table events and transaction BEGIN/END envelopes to one append-only partition. One in-flight producer request and a single connector task preserve publication order. The consumer checks Kafka offset continuity, transaction ID, event count, ordinals and binlog order. Event hashes reflect binlog coordinates and row images and ignore delivery timestamps. PostgreSQL deduplicates source transaction and event identities. The checkpoint advances with the data commit, and Kafka acknowledgment follows. Replay is at least once.

When PostgreSQL or Kafka disconnects, the worker retries with exponential backoff and reopens from the target checkpoint. Repeated failures stop the worker with the error available in `report` and `logs`. Recover a permanently failed Debezium task using Kafka Connect after resolving its cause, then run `migrato resume` if necessary. If required Kafka offsets have expired or a topic is replaced, start a new migration with fresh target schema and namespace after reviewing the failure. Preserve MySQL binlogs long enough for the connector's worst-case recovery interval.

`pause` requests exit between snapshot batches or CDC records. A pause during snapshot discards the uncommitted snapshot. A pause during replay keeps its last committed transaction and the partial transaction is replayed after resumption. Connection timeouts can delay pauses. Size Kafka retention for the snapshot, cutover, planned pause and maximum outage. Size MySQL retention for the corresponding connector outage.

## Verification and route activation

The demo uses paired advisory locks acquired in PostgreSQL/MySQL order. Each workload transaction holds the lock while resolving the durable route and completing the write. The target lock protects the fence if the source connection drops, and the source lock protects a running MySQL write if its target control connection drops. The deployment must route all writers through the adapter. External writers that bypass the adapter are outside the consistency contract. The demo pauses application writes if PostgreSQL routing metadata is unreachable.

Cutover pauses the worker, verifies connector health, acquires the writer fence, commits a marker, and drains CDC through the marker's transaction END. The marker identifies a final boundary for the selected tables. Under the fence, streaming ordered scans compare primary-key coverage, normalized values and SHA-256 hashes. PostgreSQL FK validation and identity sequence readiness are checked. Cutover restarts identity sequences transactionally and commits the new route. It records how long it held the writer fence. Full verification extends the fence in proportion to the data size.

Adapters can implement the protocol in `migrato.cutover.Application` and be selected with `--adapter my_module:MyAdapter`. An adapter must fence every writer and implement route activation within the supplied PostgreSQL transaction. If verification or activation fails before commit, PostgreSQL rolls back activation and the application continues writing to MySQL. After commit, PostgreSQL is authoritative. Switching back requires reverse replication or explicit reconciliation.

## Schema scope

Supported types include signed and unsigned integer widths, numeric DECIMAL, VARCHAR and TEXT, DATE, DATETIME, TIMESTAMP, JSON and binary types. MySQL BOOLEAN/TINYINT(1) aliases map to small integers to retain values beyond 0 and 1. Reference and unique text keys require `utf8mb4_0900_bin`; other text columns use the PostgreSQL C collation and the plan reports the change. Timestamp instants use UTC and DATETIME remains timezone-naive. NUL in a text value, zero dates, JSON values unsupported by JSONB, or a row/transaction beyond the configured bound stop migration.

Supported keys include ordinary B-tree indexes, primary keys, unique secondary indexes, and noncascading foreign keys. Generated columns, expression and prefix indexes, views, triggers, routines, partitioned tables and MySQL CHECK constraints are explicitly blocked. Foreign key RESTRICT is represented by transaction-end NO ACTION. PostgreSQL enforces the resulting constraints. Review and adapt queries that depend on MySQL collation, implicit conversion, default evaluation timing, case sensitivity, or source-side SQL dialect.

## Resources and experiments

Benchmark trials share a deterministic seed, table definitions, batch configuration, write mix, offered transaction rate and warm-up duration. The offline baseline holds the fence from before snapshot through verification and activation. The live trial captures and replays while the workload runs. `--recovery` kills the live worker and records time until the resumed worker applies more events than the durable post-termination checkpoint. Process RSS and CPU describe the sampled Python processes. Docker services are excluded from those samples. Report rates, elapsed time, lag samples and interruption alongside verification outcomes and machine details.

Future work includes application router integrations, richer type and collation handling and further reduction of barrier capture latency.

## Protocol references

- [MySQL binary log coordinates](https://dev.mysql.com/doc/refman/8.4/en/replication-howto-masterstatus.html)
- [Debezium MySQL connector and transaction metadata](https://debezium.io/documentation/reference/3.3/connectors/mysql.html)
- [Kafka producer ordering configuration](https://kafka.apache.org/27/configuration/producer-configs/)

## Online verification and comparison

Run `migrato verify --online` before final cutover. It briefly fences the application to establish matching MySQL and PostgreSQL views and releases writers for the full scan. A previously running replay worker is restarted after the view boundary. The command reports the boundary, scan progress and whether a verified baseline exists. The final marker still has to drain before the incremental comparison can run.

Use `migrato cutover --full` to run the original full-comparison path. Incremental cutover requires exclusive migration ownership of the target data before the switch. The independent audit reports comparison of the frozen final state after releasing writers. An error in that audit requires investigating an already activated route. See the [V2 correctness protocol](../V2_CORRECTNESS_PROTOCOL.md).

Use `migrato benchmark --rows 1m --trials 5` for repeated comparisons. The default modes are offline, live with full cutover verification, and online with incremental cutover verification. `--modes online --sustain-seconds 25 --writes-per-second 250` also measures a sustained workload window after replay warms up. It reads durable PostgreSQL checkpoints and Kafka high watermarks at both ends of the window. Raw JSON and CSV include sampled infrastructure usage when Docker stats are accessible.

The observability profile serves Grafana on port 3000 by default. Set `MIGRATO_GRAFANA_PORT` when that host port is occupied. Prometheus scrapes the CLI exporter on port 9467. The benchmark records the combined resource samples for the four core Compose services.
