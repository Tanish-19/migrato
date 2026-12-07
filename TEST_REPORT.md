# Test report

The final full suite passed on November 29, 2026 on an arm64 MacBook Air with 8 GiB RAM. It used Python 3.12.13, Docker Desktop, MySQL 8.4, PostgreSQL 17, Apache Kafka 4.0 and Debezium 3.3.1. The 23 tests took 105.90 seconds.

| Coverage | Result |
| --- | --- |
| Unit tests | 13 passed |
| Real MySQL read views, concurrent writes and unsupported schema detection | 2 passed |
| Real snapshot, PostgreSQL rollback, snapshot-to-CDC boundary and Kafka duplicate delivery | 4 passed |
| Real worker termination and restart, failed cutover and successful writer switch | 1 passed |
| Real PostgreSQL, Kafka and Debezium service interruptions | 3 passed |
| Python 3.12 wheel and installed CLI help | Passed |
| Standalone CLI and workload commands from seed through verification, resume and post-cutover writes | Passed |
| Compose configuration with workload and observability profiles | Passed |

The boundary test performed a committed update before the snapshot, a multi-row transaction after the read views opened, and an insert after COPY. Replay preserved the inserts, updates, deletes and primary-key change. The PostgreSQL rollback test confirmed that a deferred foreign-key failure rolled back the entire batch and its target checkpoint. The duplicate-delivery test republished an actual captured transaction through Kafka and confirmed that the target mutation count stayed unchanged.

The outage suite committed writes while each affected service was down, resumed the migration and checked consistency at cutover. The application-switch test exercised a forced activation failure, resumed writing to MySQL, and then verified a successful switch and PostgreSQL write. The worker termination test used SIGKILL.

The first Kafka outage run exposed a gap between publishing the startup marker and durably committing its Debezium source offset. A subsequent run exposed an empty transaction frame appended when Debezium restarted inside a previously applied GTID. The final implementation waits for the durably recorded marker GTID before copying and verifies any replayed row against its stored fingerprint. The full suite passed after both changes.

```sh
python -m pytest -q
python -m pytest -xq --tb=short --services --faults
```

The service tests require a dedicated Compose stack. CI installs Python 3.12, runs the suite with fault injection and uploads its JUnit report alongside the measured benchmark output.
