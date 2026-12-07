# Migrato

Migrato is a Python CLI for migrating a live MySQL 8.4 database to PostgreSQL. It streams a consistent InnoDB snapshot through PostgreSQL COPY while Debezium captures subsequent MySQL commits into Kafka. Migrato owns schema planning, the snapshot boundary, transaction replay, durable checkpoints, verification, and cutover.

```mermaid
flowchart LR
    App[Shop workload] --> MySQL
    MySQL -->|InnoDB snapshot| COPY[Migrato COPY]
    MySQL -->|Binary log| Debezium --> Kafka
    Kafka -->|Ordered transactions| Replay[Migrato CDC replay]
    COPY --> PostgreSQL
    Replay --> PostgreSQL
    MySQL --> Verification
    PostgreSQL --> Verification
    Verification --> Cutover[Activate PostgreSQL route]
```

## Quick start

Use Python 3.12 and Docker Compose v2. The default profiles run four services with memory limits totaling about 2.8 GiB. Docker Desktop also needs memory for its VM and filesystem cache.

```sh
cp .env.example .env
set -a
. ./.env
set +a
python3.12 -m venv .venv
. .venv/bin/activate
python -m pip install -e '.[test]'
migrato init
docker compose up -d --wait mysql postgres kafka connect
migrato doctor
python -m workloads.shop seed --rows 10000
migrato inspect
migrato plan > migration.sql
```

Run the workload in another terminal with the virtual environment activated.

```sh
python -m workloads.shop run --rate 25
```

Start the migration while the workload runs.

```sh
migrato start
migrato status --watch
```

When the worker reports `live`, exit the status view with Ctrl-C. The worker runs independently. Start the online comparison, then run the final cutover.

```sh
migrato verify --online --json
migrato cutover --json
migrato report --json
```

The same workload continues through the PostgreSQL route after cutover. Seed sizes of 100,000 and 1,000,000 use the same generator. Each run needs a fresh MySQL demo schema and an unused target schema and Kafka namespace. Dispose of demo volumes only when the data can be deleted.

## Command reference

| Command | Behavior |
| --- | --- |
| `init` | Write a sample YAML configuration without overwriting an existing file. |
| `inspect` | Inspect tables, estimated rows and bytes, schema features and target readiness. |
| `plan` | Render PostgreSQL DDL and flag unsupported or ambiguous conversions. |
| `start` | Start a detached worker. Use `--foreground` for process supervision. |
| `status` | Show stage, worker presence, per-table progress, throughput and CDC backlog. |
| `pause` | Request a stop at a safe point. Kafka Connect continues capturing. |
| `resume` | Restart the worker from the PostgreSQL checkpoint. |
| `verify` | Run a full comparison under the writer fence, or use `--online` to compare pinned views while writes continue. |
| `cutover` | Use the online baseline when available, synchronize sequences and activate the route. Use `--full` for full verification under the fence. |
| `report` and `logs` | Read local progress, discrepancies, failures and worker logs. |
| `doctor` | Check MySQL, PostgreSQL, Kafka and Kafka Connect. |
| `benchmark` | Compare offline, full-cutover and online-verification modes and export measurements. |
| `metrics` | Serve Prometheus metrics. |
| `--help` | Show available options and commands. |

The top-level `--config PATH` option precedes the command. Inspection, plan, status, verification, cutover, report and doctor accept `--json`. The example reads credentials from environment variables or a local `.env` beside the configuration. Kafka Connect stores the connector credentials in its configuration topic. Use a private Connect endpoint, restricted broker access and an appropriately privileged dedicated MySQL account outside the demo.

See [architecture](ARCHITECTURE.md), [operating guide](docs/OPERATIONS.md), [test report](TEST_REPORT.md), [benchmark report](BENCHMARK_REPORT.md), and [engineering audit](FINAL_ENGINEERING_AUDIT.md).

## Development

```sh
python -m pytest -q
python -m pytest -q --services
python -m pytest -q --services --faults
migrato benchmark --rows 10000 --recovery
```

Service tests and benchmarks create unique schemas and connector namespaces. Fault tests temporarily stop the selected services in this Compose project. Run them against a dedicated local stack.

Start `migrato metrics --host 0.0.0.0` on the demo host and run `docker compose --profile observability up -d prometheus grafana` to use the bundled Prometheus scrape configuration and Grafana data source. Limit access to the demo host.

Licensed under the [MIT License](LICENSE).

For online verification, run `migrato verify --online` while the migration is live. It compares matching read views while application writes continue. The next `migrato cutover` can then check the changed keys under the fence, followed by an independent full audit after releasing writers. Use `migrato cutover --full` for full verification before route activation. See [V2 architecture](V2_ARCHITECTURE.md), [correctness protocol](V2_CORRECTNESS_PROTOCOL.md) and [V2 benchmark results](V2_BENCHMARK_REPORT.md).
