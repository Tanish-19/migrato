# Implementation plan

The project directory was empty. The enclosing Projects Git repository contains unrelated work. Migrato will stay inside this directory.

1. Package the CLI and Compose environment. Validate CLI discovery and Compose expansion.
2. Inspect and compile supported InnoDB schemas. Test type, constraint and capability handling.
3. Implement a coordinated snapshot and streamed COPY. Test value conversion and snapshot recovery.
4. Provision Debezium and a single-partition Kafka topic. Test transaction framing, ordering and replay.
5. Persist PostgreSQL checkpoints and supervise the local worker. Test retries and restart semantics.
6. Verify at a writer fence and integrate demo cutover. Test abort and route activation.
7. Run real-transport fault injection and matched offline and live workloads. Publish observed evidence.
8. Document support and audit the results.

Dependencies include Python 3.12, Docker Compose, MySQL 8.4 with ROW/FULL binlogging, PostgreSQL, Kafka and a pinned Debezium release. Risks include Kafka retention, connector replay, MySQL collation and time semantics, snapshot loss, and routing outside the supported writer fence. The host is arm64 and has about 23 GiB available disk. The Docker client is installed. Docker daemon startup and Python 3.12 availability need validation.

Execution evidence is recorded in TEST_REPORT.md and BENCHMARK_REPORT.md.

## Implementation log

| Phase | Decision and validation |
| --- | --- |
| CLI and infrastructure | Package the example configuration and schema. Keep the demo dependency limits within an 8 GiB machine's operating budget. Validated Compose profiles and built the wheel. |
| Inspection and planning | Block unsupported constraints and key collations. Confirmed the six e-commerce tables and unsupported feature findings in MySQL. |
| Snapshot | Confine each reader session to its own thread. Open all read views under one lock and publish the snapshot and checkpoint together. Validated with real MySQL and PostgreSQL. |
| CDC and replay | Precreate one append-only topic, disable Connect automatic topic creation at worker level, and route all selected events and transaction metadata into that partition. Confirmed real writes on both sides of the snapshot boundary, including a primary-key change. |
| Durable state and recovery | Keep sink changes, event identities and progress in one PostgreSQL transaction. Confirmed rollback of all changes and progress after a deferred constraint failure. |
| Verification and cutover | Use a paired demo writer fence and a cutover barrier before comparing both datasets and activating the route. Validated offline route activation. |
| Experiments and audit | Run the fault-injection suite and benchmark pairs against the real four-service stack. Preserve the observed evidence in the reports. |
