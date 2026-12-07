# Final engineering audit

## V1 baseline

| Area | Status | Evidence |
| --- | --- | --- |
| CLI and configuration | Implemented and tested | Typer/Rich entry points, installable wheel, YAML and environment configuration, detached Python 3.12 worker, local SQLite progress |
| Schema conversion | Implemented and tested for the documented scope | Real MySQL introspection and schema findings, PostgreSQL DDL and validated constraints |
| Snapshot | Implemented and tested | Two MySQL read views at one locked binlog position, live source changes, bounded PostgreSQL COPY, atomic restart after interruption |
| CDC ordering and idempotency | Implemented and tested against the real transport | Single-partition Debezium routing, transaction framing, primary-key changes, durable ledger, repeated delivery and broker restart |
| Recoverability | Implemented and tested for the documented faults | Worker SIGKILL and real PostgreSQL, Kafka and Debezium restarts with verified final data |
| Verification and cutover | Implemented and tested | Streamed comparison, primary-key coverage, column discrepancies, FK validation, identity restart, failed activation and successful writer switch |
| Benchmarks | Implemented and run on the real Compose stack | Matched offline/live trials, CPU and RSS samples, CDC latency, writer-fence timings and a worker recovery trial |
| Observability | Partially verified | Rich CLI and metrics endpoint implemented. Prometheus and Grafana configuration validated with Compose. Grafana UI operation is unverified |

## Supported deployment boundary

Migrato targets a single GTID-enabled MySQL 8.4 primary, supported InnoDB tables and a dedicated PostgreSQL schema. At-least-once replay assumes stable Kafka topic identity, retained Kafka records, durable Kafka Connect source offsets, Debezium schema history and sufficient MySQL binlog retention. Incomplete or conflicting transaction frames stop replay. The engine uses PostgreSQL to commit source row changes, event identities and the next replay offset together.

The demo application holds the writer fence while final verification scans the selected data. Larger datasets can extend the write interruption. The benchmark reports observed fence durations and includes an offline baseline. Production Kafka authentication, Connect secret integration and arbitrary application routing require deployment-specific integration.

## Out of scope

Concurrent DDL, source failover and binlog rewrites, nontransactional table engines, cascading foreign keys, unsupported key collations, and rollback after the PostgreSQL route starts accepting application writes. See the [operating guide](docs/OPERATIONS.md) for the adapter contract and supported schema features.

## Evidence

[Architecture](ARCHITECTURE.md) · [Test report](TEST_REPORT.md) · [Benchmark report](BENCHMARK_REPORT.md)

## V2 audit

V2 adds an online verification generation and durable primary-key tracking in PostgreSQL. A paired read view supports the full online scan while application writes continue. The optimized cutover validates journal continuity and compares changed keys under the fence. The original full-comparison mode remains available as the fallback and as an explicit CLI option.

Optimized route activation pins independent audit views before releasing writers. The audit runs after release, so later PostgreSQL writes can proceed during the check. A pending or failed audit cannot certify the frozen cutover data. Route activation may already be committed by then.

The ordered single-partition replay path now checks the transaction ledger once for a new frame, combines checkpoint updates and batches Kafka acknowledgments. PostgreSQL remains the durable source for replay offsets. Conflicting duplicates and incomplete frames still stop replay. The release suite recorded 30 passes. A standalone CLI smoke test verified both write routes and a 12-key incremental cutover. Prometheus and Grafana were verified through a real scrape and data source query. See [V2 tests](V2_TEST_REPORT.md), [V2 measurements](V2_BENCHMARK_REPORT.md) and [V1 versus V2](V1_V2_COMPARISON.md).

Incremental equivalence relies on exclusive target ownership and integrated source writers. Stable source and stream identity, schemas and binlog retention remain required. The independent audit and benchmark report describe the scope of the demonstrated consistency and performance.

At one million seed rows, the optimized final fence had a 0.993-second median and a 0.874–1.008-second range. All five independent audits passed. The repeated full-verification control had a 10.809-second median final fence. The separate online view fence had a 0.732-second median.

Across the refreshed load windows, the highest observed sustainable workload was 124.20 committed MySQL transactions/s under the report's finite-window check. The optional five- and ten-million-row comparison matrices were deferred with the shared volume at 98% usage.
