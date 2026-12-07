# Migrato

[![Python 3.12+](https://img.shields.io/badge/Python-3.12%2B-3776AB?logo=python&logoColor=white)](#prerequisites-and-installation)
[![MySQL 8.4](https://img.shields.io/badge/MySQL-8.4-4479A1?logo=mysql&logoColor=white)](#connecting-your-own-databases)
[![PostgreSQL 17](https://img.shields.io/badge/PostgreSQL-tested%20on%2017-4169E1?logo=postgresql&logoColor=white)](#limitations-and-production-considerations)
[![Docker Compose v2](https://img.shields.io/badge/Docker%20Compose-v2-2496ED?logo=docker&logoColor=white)](#prerequisites-and-installation)
[![MIT License](https://img.shields.io/badge/License-MIT-green)](LICENSE)

**Near-zero-downtime MySQL-to-PostgreSQL migration with live change capture and a verified cutover.** Try it on a generated shop dataset with `migrato setup` and `migrato demo --rows 10k`.

## Contents

1. [Project overview](#project-overview)
2. [Key features](#key-features)
3. [System architecture](#system-architecture)
4. [Technology stack](#technology-stack)
5. [Prerequisites and installation](#prerequisites-and-installation)
6. [Quick start with sample data](#quick-start-with-sample-data)
7. [Performance benchmarking](#performance-benchmarking)
8. [Connecting your own databases](#connecting-your-own-databases)
9. [Manual migration](#manual-migration)
10. [Automatic and manual migration](#automatic-and-manual-migration)
11. [CLI command reference](#cli-command-reference)
    - [Live monitoring and migration reports](#live-monitoring-and-migration-reports)
12. [Failure handling and recovery](#failure-handling-and-recovery)
13. [Testing and validation](#testing-and-validation)
14. [Troubleshooting](#troubleshooting)
15. [Interview demonstration](#interview-demonstration)
16. [Project directory structure](#project-directory-structure)
17. [Limitations and production considerations](#limitations-and-production-considerations)
18. [Contributing and license](#contributing-and-license)

## Project overview

A one-time dump and import captures only the state visible to that export. To make the destination safe to switch to, a conventional offline migration blocks application writes through the final export, import, and validation. The interruption grows as the tables and indexes grow.

Migrato copies a consistent InnoDB snapshot with PostgreSQL `COPY` while Debezium captures ongoing MySQL commits. It replays those changes in order, checks source and target data, and briefly fences participating writers to drain the final changes and switch the application route. This makes near-zero-downtime migration possible for compatible workloads. Snapshot setup, online verification, and final cutover each have a write coordination boundary. Actual interruption depends on lock contention, CDC lag, and the verification path.

## Key features

| Feature | What you get |
| --- | --- |
| Schema conversion | Inspect supported MySQL tables and generate reviewable PostgreSQL DDL for columns, keys, and indexes. |
| Consistent snapshot | Bulk copy existing rows from aligned MySQL read views using bounded batches and PostgreSQL `COPY`. |
| Change data capture (CDC) | Debezium reads committed changes from the MySQL binary log. Kafka buffers row events and transaction boundaries in order. |
| Live synchronization | Replay inserts, updates, and deletes by source transaction while the application continues writing to MySQL. |
| Checkpointing and recovery | Save progress with the target data commit and resume from the durable PostgreSQL checkpoint. |
| Verification | Compare ordered primary keys and normalized row values. Establish a baseline online, or run a full comparison under a writer fence. |
| Safe cutover | Fence writers, drain through a committed marker, verify, synchronize identity sequences, and commit route activation. |
| Benchmarks and interview demo | Compare three migration modes on generated shop data or run one automated online trial through a real PostgreSQL write. |
| Configuration | Validate logins in a masked-password wizard, discover the YAML and `.env` automatically, or select a profile with `-c`. |
| Observability and reports | Follow a Rich dashboard, review run history, export HTML, PDF, JSON or Markdown, and scrape available worker metrics with Prometheus. |

## System architecture

```mermaid
flowchart LR
    APP["Application writers"] --> ROUTER["Application adapter and writer fence"]
    ROUTER -->|"Before cutover"| MYSQL[("MySQL source")]
    ROUTER -->|"After cutover"| PG[("PostgreSQL destination")]

    subgraph ENGINE["Migrato engine"]
        SNAP["Consistent snapshot and COPY"]
        REPLAY["Transaction replay"]
        VERIFY["Verification and cutover"]
    end

    MYSQL -->|"Pinned read views"| SNAP
    SNAP -->|"Schema and existing rows"| PG
    MYSQL -->|"ROW/FULL binary log"| DEB["Debezium on Kafka Connect"]
    DEB -->|"Rows and transaction boundaries"| KAFKA[("Kafka ordered topic")]
    KAFKA --> REPLAY
    REPLAY -->|"Replay and checkpoint in one commit"| PG
    MYSQL --> VERIFY
    PG --> VERIFY
    VERIFY -->|"Commit route activation"| ROUTER
```

```mermaid
flowchart TD
    A["Inspect the schema and check services"] --> B["Start Debezium and confirm a durable marker"]
    B --> C["Pin MySQL read views and record the binlog coordinate"]
    C --> D["Copy and commit the snapshot"]
    D --> E["Replay transactions after the snapshot boundary"]
    E -->|"Optional online verification"| F["Pin matching views, release writers, and compare"]
    E -->|"Full verification at cutover"| G["Fence writers and drain through the final marker"]
    F --> G
    G --> H{"Final comparison consistent?"}
    H -->|"No"| I["Keep the source route and investigate"]
    H -->|"Yes"| J["Synchronize sequences and commit the PostgreSQL route"]
    J --> K["Release writers, then audit the frozen views after incremental cutover"]
```

Migrato records the source binlog position while a brief MySQL global read lock aligns the snapshot readers. Existing data and commits visible in those views belong to the snapshot. Later commits belong to CDC. The replay worker checks event order and transaction completeness and rejects a transaction that straddles the recorded boundary. It acknowledges Kafka after PostgreSQL commits the transaction and checkpoint. Durable transaction and event identities let replay recognize duplicate deliveries.

Cutover drains CDC through a final committed MySQL marker while application writers are fenced. If the final comparison passes, Migrato synchronizes the target identity sequences and commits the adapter's route update. Incremental cutover also pins a final pair of audit views before releasing writers and checks them afterwards. See the [V2 architecture](V2_ARCHITECTURE.md) and [correctness protocol](V2_CORRECTNESS_PROTOCOL.md).

## Technology stack

| Technology | Role |
| --- | --- |
| Python 3.12+, Typer, Rich, ReportLab | Worker and CLI implementation, command parsing, terminal dashboards, and offline PDF export. |
| PyYAML, python-dotenv, SQLite, psutil | YAML settings, local secret lookup, local run status and failure history, and process monitoring. PostgreSQL holds the durable replay checkpoint. |
| MySQL 8.4 and MySQL Connector/Python | InnoDB snapshot views, metadata inspection, and binary-log source. |
| PostgreSQL 17 and Psycopg 3 | Bulk import, transactional replay, checkpoints, verification state, and route activation. |
| Apache Kafka 4.0 and confluent-kafka | Ordered CDC transport, topic management, and checkpoint-aware consumption. |
| Debezium 3.3.1 on Kafka Connect | Reads MySQL binlogs and publishes row changes with transaction metadata. |
| Docker Compose v2 | Bundles reproducible databases, broker, and connector for local experiments. |
| Prometheus and Grafana | Optional scraping and visualization of worker metrics. |
| pytest and GitHub Actions | Unit, integration, end-to-end, and fault-injection tests. |

## Prerequisites and installation

Install Git, Python 3.12 or newer, and Docker with the Compose v2 plugin. Start Docker Desktop on macOS or Windows, or start Docker Engine on Linux and ensure your user can access it. The core containers have combined memory limits of about 2.8 GiB. Allow room for Docker's overhead, database volumes, binlogs, and Kafka data.

Use a POSIX shell on macOS or Linux. On Windows, use a WSL2 Linux shell with Docker Desktop WSL integration enabled. The CLI uses POSIX file locks and worker process behavior.

```bash
git clone https://github.com/Tanish-19/migrato.git
cd migrato
python3 --version
docker compose version
python3 -m venv .venv
. .venv/bin/activate
python -m pip install -e '.[test]'
migrato setup
migrato doctor
```

Use `python3.12` in place of `python3` if your default interpreter is older. On Linux, install the venv package matching your Python interpreter if virtual environment creation fails. The `test` extra installs pytest.

`migrato setup` initializes missing local configuration, generates passwords for fresh storage when needed, and checks MySQL, PostgreSQL, Kafka, and Kafka Connect. It reuses existing containers, volumes, and credentials. `migrato doctor` tests the endpoints and credentials in the selected configuration. The default host endpoints are MySQL `127.0.0.1:3307`, PostgreSQL `127.0.0.1:5433`, Kafka `127.0.0.1:9092`, and Connect `http://127.0.0.1:8083`.

## Quick start with sample data

The demo supplies both databases and a dataset. Run these commands in your checkout after activating the virtual environment.

```bash
migrato setup
migrato doctor
migrato demo --rows 10k
```

1. **Seed a shop.** Migrato creates a unique MySQL database and generates customers, products, inventory, orders, items, and payments. Its workload starts committing inserts, updates, and deletes.
2. **Copy and catch up.** The snapshot copies the existing rows into a new PostgreSQL schema. Debezium and Kafka capture writes while the worker replays committed transactions.
3. **Verify and switch.** Migrato compares matched read views, validates later changes at cutover, and runs the independent audit after releasing the fence.
4. **Confirm a write.** The demo succeeds only if verification passes and the running workload commits to PostgreSQL. The terminal table shows the measured snapshot, CDC, and cutover results.

The demo prints a run name and artifact directory. The MySQL database, PostgreSQL schema, and Kafka namespace use the run name, typically `bench_<id>_0_online`. Tables are stored in the database volumes. The default artifact parent is `.migrato/demos/`, with one unique `demo-*` directory containing a generated YAML profile, benchmark JSON, CSV and Markdown, and `<run>-state/worker.log` alongside local SQLite state. A separate HTML migration report is saved under `reports/` in the invocation directory. Use `migrato history` to find the run ID.

With the stack running, inspect the five latest orders on each side. Enter the **run schema name** printed by the demo when prompted. These commands use the clients already installed in the Compose containers.

```bash
printf 'Run schema name: '
read -r DEMO_SCHEMA

docker compose exec -T mysql sh -c \
  'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -u root --database="$1" -e "SELECT id, status, created_at FROM orders ORDER BY id DESC LIMIT 5"' \
  migrato "$DEMO_SCHEMA"

docker compose exec -T postgres psql -X -U migrato -d migrato \
  -v ON_ERROR_STOP=1 -v schema="$DEMO_SCHEMA" <<'SQL'
SELECT id, status, created_at FROM :"schema".orders ORDER BY id DESC LIMIT 5;
SQL
```

The two current query results can diverge after cutover because the workload writes to PostgreSQL. The verification result compares the paired views taken at the migration boundary. Keep the stack running for the next examples, or stop it with `migrato stop`. It retains the containers, volumes, and reports.

## Performance benchmarking

Use the local configuration and allow extra disk space for repeated trials. Each trial creates fresh schemas, seeds deterministic data, and runs the same workload mix. Results include only measured values. A metric can be unavailable when its phase is absent, such as lag in the offline mode.

```bash
migrato benchmark --rows 10k
migrato benchmark --rows 100k
migrato benchmark --rows 1m
migrato benchmark --rows 10k --writes-per-second 40 --warmup-seconds 2
migrato benchmark --rows 100k --trials 3 --output reports/repeated
migrato benchmark --rows 10k --recovery --modes live,online
migrato benchmark --rows 100k --modes online --writes-per-second 250 --sustain-seconds 25
```

| Argument | Meaning |
| --- | --- |
| `--rows` | Seed rows across all shop tables per trial. Default `10k`, minimum 100. Integers and whole-number `k` / `m` suffixes work. |
| `--output` | Report destination, default `reports/`. Contains JSON, CSV, Markdown, per-run YAML, and worker state. |
| `--writes-per-second` | Offered transaction rate cap, default 25. Actual commit throughput is measured separately. |
| `--warmup-seconds` | Time the writer runs before migration timing starts, default 2. |
| `--trials` | Number of repetitions per selected mode, default 1. Mode order rotates between repetitions. |
| `--modes` | Comma-separated distinct modes, default `offline,live,online`. |
| `--recovery` | Kill and relaunch the replay worker in each selected live or online trial and measure advancement past the durable post-kill checkpoint. |
| `--sustain-seconds` | Add a steady-replay measurement window to selected live or online trials. Default 0. |

**Offline** holds the writer fence across snapshot, verification, and activation. **Live** copies and replays while writes continue, then fully compares data under the final fence. **Online** establishes a verified baseline with writers running during the scan, then verifies changed keys under the final fence and performs a full independent audit after release. The online benchmark requires incremental cutover. The manual cutover command can fall back to a full comparison when it cannot trust the online baseline.

| Metric | How to read it |
| --- | --- |
| Snapshot rows, seconds, and throughput | Rows copied divided by snapshot duration. Snapshot rows can exceed seed rows because writes start before the copy. |
| End-to-end time | From migration start after warm-up to final fence release. Return-after-audit time also includes the independent audit when applicable. |
| Writer interruption | Time the final writer fence was held. The online view fence and snapshot boundary are measured separately. Individual write latency also includes waiting and executing the transaction. |
| CDC events and lag | Applied row events, distinct from workload transactions or Kafka framing records. Sampled lag is the age of the most recently applied source event. Backlog is measured in Kafka records. |
| Consistency and failed writes | Whether the required comparison and audit passed, and the observed writer errors for a completed trial. Failed runs are recorded separately in the JSON report. |
| Post-cutover transactions | Number of observed workload commits routed to PostgreSQL after activation. |
| Recovery and resources | Time to advance after the forced restart, sampled Python process RSS and CPU, and Docker statistics when available. |

### Measured V2 results

The [V2 benchmark report](V2_BENCHMARK_REPORT.md) records five trials per mode and size on an arm64 MacBook Air with 8 GiB RAM and Python 3.13.5. The local Docker stack used the bundled services, two snapshot readers, batches of 2,000 rows, a two-second warm-up, and an offered cap of 25 transactions/s. These are medians from those runs.

| Seed rows | Mode | Snapshot rows/s | End to end (s) | Final writer fence (s) |
| ---: | --- | ---: | ---: | ---: |
| 10,000 | Offline | 64,405 | 0.369 | 0.325 |
| 10,000 | Live | 55,048 | 7.949 | 0.872 |
| 10,000 | Online | 58,969 | 9.778 | 0.792 |
| 100,000 | Offline | 181,539 | 1.702 | 1.572 |
| 100,000 | Live | 186,223 | 10.525 | 1.780 |
| 100,000 | Online | 188,901 | 11.145 | 0.899 |
| 1,000,000 | Offline | 105,882 | 20.623 | 20.309 |
| 1,000,000 | Live | 155,842 | 33.015 | 10.809 |
| 1,000,000 | Online | 200,469 | 30.622 | 0.993 |

The million-row online trial group had a median final writer fence of 0.993 s and a separate median online-view fence of 0.732 s. The worker SIGKILL experiment advanced beyond the durable checkpoint in 4.522 s and passed the independent audit. Treat these as near-zero-downtime observations on the reported workload. See the raw matrices for [10k](reports/v2/10000-42f7392451.json), [100k](reports/v2/100000-269b7c14da.json), and [1m](reports/v2/1000000-1839a59f04.json), or the [recovery run](reports/v2/recovery-1f5566f722.json).

### Dashboard overhead check

Six local Docker trials used `--rows 10k --modes online` and the default 25 transactions/s cap on macOS arm64 with Python 3.13.5. Three rendered the live dashboard in a pseudo-terminal and three used `--no-progress`. All six verified successfully, recorded zero workload write failures and confirmed PostgreSQL commits after cutover.

| Median | `--no-progress` | Live dashboard |
| --- | ---: | ---: |
| Time to cutover | 10.243 s | 10.374 s |
| Snapshot throughput | 58,911 rows/s | 64,017 rows/s |
| Final writer fence | 1.314 s | 1.253 s |
| Sampled Python CPU | 1.753 s | 1.945 s |

Both groups collected the same telemetry. This small comparison measures the observed cost of terminal rendering under those conditions. Database and connector startup timings also varied between trials.

## Connecting your own databases

Start with a staging copy. Arrange a compatible application adapter and a maintenance window for the brief write fences. The target PostgreSQL **database** must already exist. Choose a new **schema name** within it and let Migrato create that schema during the snapshot. Use a different schema and Kafka namespace for each new migration.

### Option A — Run the wizard

Run this from the checkout after bringing up the bundled services if you use them for Kafka and Connect.

```bash
migrato -c profiles/company.yml init
migrato -c profiles/company.yml doctor
```

The wizard asks for each database's host, port, user, database name, and masked password, then asks for the target schema. It tests both logins before writing the profile. Press Enter at the password prompt to reuse an available value. New passwords go in `profiles/.env`, and the wizard records their environment variable names in the YAML. It also chooses a fresh Kafka namespace and replication client ID. Review the Kafka endpoint fields before starting. The wizard validates database login, while `doctor` checks binlog settings, PostgreSQL connectivity, and Kafka and Connect reachability.

Use a new profile path. For a script, `init --example` skips prompts. Plain `init` also writes an example when stdin is noninteractive. When no YAML or checkout is discovered, `migrato init` creates `migrato.yml` in the working directory.

### Option B — Create the profile from YAML

```bash
migrato -c profiles/company.yml init --example
```

Replace the generated content with settings for your environment. This complete example assumes the CLI runs on your host, Kafka and Connect use the bundled Compose network, and the example MySQL hostname is reachable from both.

```yaml
source:
  host: mysql.example.com
  port: 3306
  user: migrato_source
  database: inventory
  password_env: MIGRATO_SOURCE_PASSWORD

target:
  host: postgres.example.com
  port: 5432
  user: migrato_target
  database: application
  password_env: MIGRATO_TARGET_PASSWORD

target_schema: inventory_migrated
kafka:
  bootstrap: 127.0.0.1:9092
  connector_bootstrap: kafka:29092
  connect_url: http://127.0.0.1:8083
  connector_source_host: mysql.example.com
  connector_source_port: 3306
  namespace: inventory-migration-01
  server_id: 5402
  retention_ms: 604800000

include: []
exclude: []
batch_size: 2000
snapshot_batch_bytes: 8388608
workers: 2
max_transaction_events: 50000
max_transaction_bytes: 33554432
state_dir: .migrato
retry:
  attempts: 12
  initial_delay: 0.5
  max_delay: 15
verification:
  max_discrepancies: 100
  timeout_seconds: 120
  fence_timeout_seconds: 30
logging:
  level: INFO
```

In a new `profiles/.env`, replace these example values with your actual database passwords and restrict the file to its owner, for example with `chmod 600 profiles/.env`.

```dotenv
MIGRATO_SOURCE_PASSWORD='replace-with-your-mysql-password'
MIGRATO_TARGET_PASSWORD='replace-with-your-postgresql-password'
```

Process environment overrides the profile's sibling `.env`, which overrides the checkout's `.env`. Migrato reads dotenv as text. Keep secret values out of YAML, Git and shared reports. A bare command selects the nearest `migrato.yml` when walking up to the checkout root and falls back to `configs/example.yml` within the checkout. Use the same explicit `-c` profile throughout a run. Local state lives relative to that YAML. Give separate runs in the same profile directory distinct `state_dir` values.

### Networking and configuration choices

| Setting | What to change |
| --- | --- |
| `source` and `target` | Use the CLI-reachable host, port, account and existing database, and point `password_env` to the correct secret names. |
| `target_schema` | Choose an unused, dedicated name within the existing PostgreSQL database. |
| `kafka.bootstrap` and `connect_url` | Use endpoints reachable by the CLI. The broker's advertised addresses must also resolve from the CLI. |
| `connector_source_host` and `connector_source_port` | Use the address as seen **from Connect**. With bundled MySQL use `mysql:3306` from Docker and `127.0.0.1:3307` from the host CLI. Container loopback points to the container itself. |
| `connector_bootstrap` | Use the broker address as seen from Connect, such as `kafka:29092` on the bundled Docker network. The Kafka Connect worker also needs working Kafka bootstrap and internal topics. |
| `namespace` and `server_id` | Use a fresh namespace and a MySQL replication client ID distinct from the server and every other connected replication client. Reuse the same values for recovery. |
| `include` and `exclude` | Empty lists select all eligible tables. If you narrow the scope, include related tables required by foreign keys. |
| `state_dir`, retention, and tuning | Keep the built-in settings for an initial staging run, with a unique state directory per profile. Size Kafka and MySQL retention for the longest snapshot, pause, or outage you intend to recover from. |

For remote or cloud-hosted databases, allow network access from the CLI to both databases and from Connect to MySQL. Check private DNS, firewall rules and the provider's permissions for binlog access and global read locks. Some managed services restrict the required global lock or enforce connection options that the current YAML cannot express. The built-in Kafka client uses bootstrap addresses without SASL/TLS settings, and the CLI has no Connect authentication fields. Validate compatibility in staging and keep these endpoints on a restricted network.

### Database and broker requirements

- **MySQL:** Use a single MySQL 8.4 primary with stable server identity, InnoDB tables, GTID mode `ON`, commit-ordered unfiltered row binlogs, `binlog_row_image=FULL`, no partial JSON row images, and unit auto-increment increment/offset. Keep binary logs available throughout capture and recovery. Use strict date settings.
- **MySQL account:** One configured account serves both Migrato and Debezium. It needs `SELECT` and metadata access, `REPLICATION CLIENT` for binlog status, `REPLICATION SLAVE` for streaming, permission to acquire the global `FLUSH TABLES WITH READ LOCK` (`FLUSH_TABLES` or `RELOAD`), plus permission to create and insert into the reserved `_migrato_barrier` table. Review Debezium's additional metadata and locking grants for your deployment. [MySQL lock privileges](https://dev.mysql.com/doc/refman/8.4/en/flush.html) · [Debezium MySQL account requirements](https://debezium.io/documentation/reference/3.3/connectors/mysql.html#creating-a-user)
- **PostgreSQL account:** Grant `CONNECT` and permission to create schemas in the destination database. Use a role that can create and manage the generated tables, indexes, constraints, identity sequences, and `_migrato` metadata. If metadata is already shared, verify its ownership and access with your DBA. The application role needs its own permissions to use the new schema and write after activation.
- **Kafka and Connect:** Migrato needs to create and inspect its topics, consume CDC, and manage its Connect connector. The Connect worker needs to publish CDC and use its offsets, config, status, and schema history topics. Preserve these across recovery. Because Connect stores the source credentials in connector configuration, restrict access to its API and Kafka configuration topic.

## Manual migration

Use the selected profile for every step. For a real application, make your adapter importable by the installed CLI before verification or cutover. Implement `fence(source, pg, timeout)` as a context manager covering **every** writer, then implement `activate(pg, cfg, report, interruption)` so the route update participates in the supplied PostgreSQL transaction. The built-in adapter coordinates the included shop workload via advisory locks and a durable route row. A real service must participate in its own compatible routing and fencing protocol. See the [adapter interface](src/migrato/cutover.py) and [operating guide](docs/OPERATIONS.md).

### Prepare and start

Run `init` only when creating the profile. Start after the read-only checks succeed and you have reviewed the DDL.

```bash
PROFILE=profiles/company.yml
migrato -c "$PROFILE" doctor && migrato -c "$PROFILE" inspect && \
migrato -c "$PROFILE" plan > migration.sql
```

After reviewing `migration.sql`, launch the worker and follow its progress.

```bash
migrato -c "$PROFILE" start
migrato -c "$PROFILE" status --watch
```

| Step | What happens and when to proceed | Database effects |
| --- | --- | --- |
| `init` | Prompts and tests both logins. A successful wizard creates local YAML and stores new passwords beside it. Review Kafka settings before proceeding. | Opens connections. Writes local files. |
| `doctor` | Checks MySQL identity and binlog position, PostgreSQL connectivity and schema existence, Kafka metadata, and the Connect REST endpoint. Expect all services to report OK. | Reads only. |
| `inspect` | Reports selected tables, estimates, keys, conversion findings and whether the target schema already exists. Resolve blocking issues before starting. | Reads only. |
| `plan` | Renders generated PostgreSQL DDL to stdout and findings to stderr. Review the SQL. The worker applies the DDL as part of snapshot. | Reads only. Redirection writes a local file. |
| `start` | Returns a detached worker PID. The worker provisions CDC, proves capture with a marker, copies the snapshot, and starts ordered replay. | Creates the MySQL barrier table if needed and writes marker rows. Creates the target schema, rows, and checkpoint metadata. Provisions Kafka/Connect resources. |
| `status --watch` | Shows worker state, progress, CDC events, and lag when present. Wait for `live` and review lag before verification. Ctrl-C exits the display while the detached worker continues. | Reads local status. |

### Verify and cut over

Keep the same shell or set `PROFILE` again. Enter the Python import name of your installed application adapter, in the form `module:Class`.

```bash
PROFILE=profiles/company.yml
printf 'Application adapter (module:Class): '
read -r MIGRATO_ADAPTER

migrato -c "$PROFILE" verify --online --adapter "$MIGRATO_ADAPTER"
```

Run cutover only after verification succeeds and the application's owners are ready to switch.

```bash
migrato -c "$PROFILE" cutover --adapter "$MIGRATO_ADAPTER"
migrato -c "$PROFILE" report --json
```

| Step | What happens and when to proceed | Database effects |
| --- | --- | --- |
| `verify --online` | Briefly fences writers for a marker and matching read views. Scans those views with writers released and restarts the replay worker if it was running. Expect `consistent: true` and a verified baseline. | Writes a MySQL marker, drains replay into PostgreSQL, and records verification state. The route stays on MySQL. |
| `verify` without `--online` | Performs a full comparison while writers are fenced, then releases the fence and leaves replay paused. If you select this path, run `cutover` directly after a successful result. Cutover drains new commits itself. Use `resume` if you need continuous replay while waiting. | Writes a marker and applies pending CDC. The route stays on MySQL. |
| `cutover` | Requests a safe pause if replay is running, fences writers, drains through its own final marker and checks the data again. It uses a trusted online baseline when available, or runs a full comparison. Use `--full` to force the latter. Review `consistent`, mode, interruption, and the independent audit result when applicable. | Writes the marker and final CDC changes, synchronizes identities, and commits route activation only after the fenced comparison passes. |
| `report` | Saves a self-contained HTML report. Use `report --json` for live state on stdout. Check for `complete` and an applicable audit result, then confirm real application traffic on PostgreSQL. | Reads local state and writes an export. |

To pause, run `migrato -c "$PROFILE" pause` and wait for `status` to show the worker stopped. The connector continues capturing while the services are running. Use `migrato -c "$PROFILE" resume` to continue from the target checkpoint, or repeat the snapshot if it never committed. Use `logs --lines 100` for recent worker output and `metrics` to serve available measurements for Prometheus. The optional observability profile uses the scrape target documented in [infrastructure/prometheus.yml](infrastructure/prometheus.yml).

## Automatic and manual migration

| Command | Data | Cutover |
| --- | --- | --- |
| `migrato demo` | Generates a shop dataset in fresh schemas and runs one online trial. | Automatically switches the integrated shop route and requires a confirmed PostgreSQL commit. |
| `migrato benchmark` | Generates fresh shop schemas for each measured mode and trial. | Automatically switches the integrated shop route in successful trials and records results. |
| `migrato start` | Uses the existing database and scope in the selected YAML. | Starts snapshot and replay. An operator runs `migrato cutover` with the application's routing and fencing integration when ready. |

The generated demo and benchmark workloads participate in the built-in writer fence. Business applications need an adapter and a reviewed route-switch procedure.

## CLI command reference

Put `-c PATH` or `--config PATH` before the command. `migrato --help` lists public commands and `migrato COMMAND --help` shows command options. Remote migration examples assume a ready profile and, when needed, an importable adapter.

| Command | Purpose and options | Example |
| --- | --- | --- |
| `setup` | Initialize and start the bundled stack. `--wait-timeout SECONDS` sets readiness waits. | `migrato setup --wait-timeout 180` |
| `init` | Create a new profile with `--interactive` or `--example`. | `migrato -c profiles/company.yml init` |
| `doctor` | Check service connections. Accepts `--json`. | `migrato doctor --json` |
| `inspect` | Examine source and target readiness. Accepts `--json`. | `migrato inspect` |
| `plan` | Preview generated DDL and conversion findings. Accepts `--json`. | `migrato plan > migration.sql` |
| `start` | Launch snapshot and replay. `--watch` follows a detached run and `--foreground` keeps the worker attached. Accepts `--no-progress`. | `migrato start --watch` |
| `status` | View progress. `--watch` follows the run, `--no-progress` takes one reading, and `--json` prints a single JSON reading. | `migrato status --watch` |
| `pause` | Request a pause at a safe point. | `migrato pause` |
| `resume` | Continue from the durable checkpoint. Accepts `--foreground`, `--watch`, and `--no-progress`. | `migrato resume --watch` |
| `verify` | Compare under the fence, or use `--online`. Accepts `--adapter MODULE:CLASS`, `--json`, and `--no-progress`. | `migrato verify --online --adapter "$MIGRATO_ADAPTER"` |
| `cutover` | Verify and activate the target route. Accepts `--full`, `--adapter`, `--json`, and `--no-progress`. | `migrato cutover --full --adapter "$MIGRATO_ADAPTER"` |
| `report` | Export HTML, PDF, JSON or Markdown with `--format`, `--run-id`, or `--output`. `--json` keeps the original state on stdout. | `migrato report --format pdf` |
| `history` | List recorded migration runs and their latest observed statuses. Accepts `--json`. | `migrato history` |
| `logs` | Read the detached worker's log. `--lines N` defaults to 50. | `migrato logs --lines 100` |
| `metrics` | Serve Prometheus text at `/metrics`. Options are `--host` and `--port`. | `migrato metrics --host 127.0.0.1 --port 9467` |
| `benchmark` | Run measured trials with the [benchmark options](#performance-benchmarking) and optional `--no-progress`. | `migrato benchmark --rows 100k --modes online` |
| `demo` | Run one isolated online trial. Accepts `--rows`, `--writes-per-second`, `--output`, `--json`, and `--no-progress`. | `migrato demo --rows 10k` |
| `stop` | Stop the bundled project after checking for active migrations. Preserves data and volumes. | `migrato stop` |

### Live monitoring and migration reports

Use `migrato start --watch` or `migrato status --watch` to follow a detached run. Press Ctrl-C to close the dashboard. The worker continues independently. `start --foreground`, `resume --foreground`, `verify`, `cutover`, `demo`, and `benchmark` show live telemetry in a terminal. Use `--no-progress` or redirect output for automation. Add `--no-progress` to any benchmark command to compare results with the renderer disabled.

The dashboard reads local SQLite state about twice per second. It shows the databases, stage status, per-table progress, COPY payload volume, rates, elapsed time and estimated snapshot time remaining. Before the snapshot commits, percentage and ETA depend on MySQL's estimates and can become unavailable when actual rows meet or exceed a stale estimate. A snapshot reaches 100% when its target transaction commits.

```text
Migrato live monitor
Capture           Active
Snapshot          In Progress
CDC replay        Pending
Snapshot ~<estimate>%  |  Copied <rows>  |  Committed N/A
CDC captured row events N/A  |  Kafka records since anchor N/A  |  Applied row events N/A
```

CDC is continuous and uses no completion percentage. The Kafka watermark measures records, including transaction frames and markers. The source's exact captured row count is unavailable. Applied events come from the PostgreSQL checkpoint. Insert, update and delete counts are shown when the local observations cover that checkpoint. An abrupt worker death can leave a gap in those counts. The dashboard shows `N/A` when coverage is incomplete or a value has yet to be measured. COPY volume measures serialized PostgreSQL payload bytes. It excludes CDC, protocol overhead, and disk usage.

```bash
migrato history
migrato report
migrato report --format pdf
migrato report --format json --output reports/exports
migrato report --format markdown --output reports/review.md
printf 'Run ID from history: '
read -r RUN_ID
migrato report --run-id "$RUN_ID"
```

History follows the checkout's local state. `report` defaults to the latest registered run and writes a timestamped HTML file under the current directory's `reports/`. Use `--run-id` for another run or `-c PATH report` for the state of a specified profile. An output directory gets a timestamped filename. An explicit filename must be unused. The original `report --json` still prints live state on stdout. Use `report --format json` to export the same report dataset as HTML, PDF and Markdown.

Cutover and completed demo or benchmark attempts save HTML automatically after measured work finishes. A detached worker with recorded history also saves an HTML report upon failure. You can generate reports for paused, interrupted and incomplete runs from history. Keep the run's state directory to retain report detail. Older profiles with local state can be registered with `migrato -c PATH report`.

Reports label verified row counts and checksums by the comparison that produced them. They show snapshot time, time to cutover, final marker drain, verification and audit times, and the measured writer fence separately. Total manual run time can include operator waiting or pauses. Reports omit password fields, connection usernames, raw row differences, and raw error messages. Use `migrato logs` for sanitized worker diagnostics.

## Failure handling and recovery

| Situation | Implemented behavior and operator action |
| --- | --- |
| Network or PostgreSQL interruption | Transient connection errors retry with bounded exponential backoff. On retry, the worker reopens the PostgreSQL checkpoint and replays from its durable offset. |
| Kafka unreachable | Replay retries while the broker recovers. Preserve topic identity and retention. Expired offsets and topic replacement fail the safety checks and require a reviewed new migration. |
| Debezium unavailable | The worker waits or retries while capture is unavailable. For a permanently failed task, inspect Kafka Connect logs, fix the cause, restart the task in Connect, then use `resume` if the worker exited. A missing durable source offset blocks recovery. |
| Snapshot or worker interrupted | PostgreSQL rolls back an uncommitted snapshot. An interruption after the snapshot commit resumes from the last committed target transaction. Partial CDC transactions are replayed from the checkpoint. |
| Duplicate CDC delivery | Stored transaction and row fingerprints recognize duplicates. Replay checks transaction order and framing and stops on unsafe inconsistencies. |
| Verification mismatch | Inspect `report --json` and `logs`. A discrepancy in the final fenced comparison blocks route activation. An unusable online baseline can trigger full verification. An independent audit problem after a committed switch requires investigating the active PostgreSQL route. |
| Uncertain cutover or planned shutdown | Resolve `cutover_pending` against the durable route before redirecting traffic. For a planned stop, wait for verification or cutover to finish, or pause replay and wait for the worker to exit. `stop` checks local migration processes and PostgreSQL advisory locks. |

Use the same YAML, target schema, namespace, and source on resume. Keep enough MySQL binlog and Kafka retention for the outage and backlog. After activation, PostgreSQL is authoritative. Returning to MySQL requires a reverse migration or explicit reconciliation. See the [operating guide](docs/OPERATIONS.md).

## Testing and validation

Run these from an activated virtual environment. Use a dedicated local Compose project for service tests. Fault tests temporarily stop and restart PostgreSQL, Kafka, and Connect.

```bash
python -m pytest -q
migrato setup
python -m pytest -q --services
python -m pytest -q --services --faults
```

| Validation | Recorded result |
| --- | --- |
| Current unit and CLI suite | 48 passed. The 18 service-dependent tests are skipped by default. |
| Current full suite on Docker | 66 passed with `--services --faults`, including measured COPY and CDC report checks, real-service integration and end-to-end tests, and service restart cases. |
| V2 release regression and fault-injection suite | 30 passed on the full Compose stack, including rollback and replay recovery, duplicate delivery, failed activation, and interruption of PostgreSQL, Kafka, and Debezium. [V2 test report](V2_TEST_REPORT.md) |
| Earlier real-service integration suite | 23 passed, including two MySQL integration tests and four snapshot/replay tests. [Integration and recovery evidence](TEST_REPORT.md) |
| CLI smoke tests on Compose | Wizard logins, discovery and explicit config, inspection and DDL, start/pause/resume, verification and cutover, logs and HTTP metrics were exercised on isolated data. A real demo verified data and confirmed PostgreSQL writes. The stop guard rejected active replay, and the stop/restart check preserved both configuration files, the MySQL identity, containers and volumes. |

[GitHub Actions](.github/workflows/ci.yml) runs unit tests, validates the Compose configuration, exercises the real-service fault suite and collects JUnit and benchmark artifacts.

## Troubleshooting

| Symptom | What to check |
| --- | --- |
| Access denied or password authentication failed | Run `migrato doctor --json`. Check the YAML's `password_env` names, quoting, and process environment precedence. For an existing Docker volume, use the original password through the proper secret channel. Changing `.env` does not update passwords stored inside the database. |
| Docker unavailable or permission denied | Start Docker and run `docker compose version` and `docker compose ps`. Check daemon access or WSL integration. |
| Port already in use | Free the conflicting local port or coordinate changes to both Compose mappings and the YAML. The bundled core ports are 3307, 5433, 9092, and 8083. For the optional Grafana service set `MIGRATO_GRAFANA_PORT` before starting the profile. |
| Database connection fails | Check host, port, database name, username, network access, and TLS policy. Test both the CLI-to-MySQL and Connect-to-MySQL paths. |
| Target schema missing or already exists | An absent target schema is expected for a fresh run. Ensure the target **database** exists and the role has schema creation rights. If the schema already exists, choose a fresh one for a new migration or resume the original checkpointed run with its original profile. |
| Kafka or Connect unhealthy | Check `migrato doctor` and `docker compose logs --tail 100 kafka connect`. Confirm reachable advertised listeners, the configured MySQL address from Connect, and connector task status. |
| CDC backlog or lag grows | Check `migrato status --watch` and `migrato logs`. Inspect writer load, replay progress, task health, destination capacity and retention. A stale last-event latency sample and a growing record backlog describe different conditions. |
| Insufficient permissions | Check the requirements for source reads, replication, global read lock and marker creation, plus target schema creation and Kafka/Connect administration. `doctor` covers connectivity and selected server checks. `inspect` and a staging run exercise more of the permission set. |
| Config unavailable or unexpected state | Check the working directory and the selected YAML. Use `migrato -c profiles/company.yml status --json` to select the intended profile explicitly. Credentials and state are resolved relative to the profile and checkout as described above. |

## Interview demonstration

From the activated virtual environment, run the following commands. Keep the stack up for the record queries.

```bash
migrato setup
migrato doctor
migrato demo --rows 10k
migrato history
migrato report
migrato report --format pdf
```

Point out the stage changes, measured COPY volume, applied CDC events, final writer interruption, and post-cutover transaction count. Open the HTML or PDF export to show the table counts, checksums, and measured durations. Use the [sample-data queries](#quick-start-with-sample-data) with the printed schema name to show real rows in PostgreSQL. To display the committed route row for this run as well, keep `DEMO_SCHEMA` set from those queries.

```bash
docker compose exec -T postgres psql -X -U migrato -d migrato \
  -v run="$DEMO_SCHEMA" <<'SQL'
SELECT run, activated_at FROM _migrato.routes WHERE run = :'run';
SQL
migrato stop
```

The reported post-cutover commits show that the route was exercised. The route query and direct row query give independent visibility into what is stored in PostgreSQL.

## Project directory structure

```text
.
├── .github/workflows/ci.yml      # Compose validation, tests, and benchmark artifacts
├── configs/example.yml          # Documented local connection defaults
├── docker-compose.yml            # Databases, Kafka, Connect, and optional profiles
├── infrastructure/             # Prometheus scrape and Grafana provisioning
├── src/migrato/
│   ├── cli.py, config.py, local.py
│   ├── schema.py, snapshot.py, stream.py, replay.py
│   ├── worker.py, state.py, target.py
│   ├── verify.py, incremental.py, cutover.py
│   └── bench.py, demo.py, shop.sql
├── workloads/shop.py            # Standalone shop writer and seeding CLI
├── tests/{unit,integration,e2e}
├── reports/{measured,v2}         # Historical benchmark artifacts
├── docs/                        # CLI reference and operating guide
├── V2_ARCHITECTURE.md
├── V2_CORRECTNESS_PROTOCOL.md
├── V2_BENCHMARK_REPORT.md
├── V2_TEST_REPORT.md
├── pyproject.toml
└── LICENSE
```

The CLI modules handle command parsing, settings and stack lifecycle. The schema, snapshot, stream and replay modules handle data movement. Worker, state and target modules manage orchestration and progress. Verification and cutover modules validate data and coordinate the route switch. See the [CLI reference](docs/CLI.md) and [operating guide](docs/OPERATIONS.md).

## Limitations and production considerations

- **Database and schema scope.** The tested stack uses a single MySQL 8.4 primary and PostgreSQL 17. Tables need InnoDB and an eligible primary key. Supported types include signed and unsigned integers, DECIMAL, CHAR/VARCHAR/TEXT, DATE/DATETIME/TIMESTAMP, JSON, and binary/BLOB types. Review type mappings, defaults, time zones, and PostgreSQL collation behavior with `plan`.
- **Unsupported features.** Views, triggers, stored routines, scheduled events, generated columns, partitioning, CHECK constraints, expression and prefix indexes, and unsupported foreign-key actions require separate migration work. Unsupported values such as zero dates and text containing NUL stop migration.
- **Consistent cutover.** Keep DDL frozen and give Migrato exclusive ownership of the target data before activation. Every application writer must participate in the configured fence. Test your queries, target permissions and route recovery in staging. Near-zero-downtime measurements depend on the workload and can include more than one short write fence.
- **Transport and retention.** Single-partition ordering and a single connector task preserve the replay order. Size the CDC topic and source binlogs for the expected outage and migration interval. Source failover, binlog rewrites, Kafka topic replacement and active/active writes are outside the verified scope.
- **Security and deployment.** The bundled root login, single-broker Compose stack, and loopback endpoints are built for local testing. Use dedicated accounts and restricted networks, and protect Connect configuration, Kafka data, state files, and reports. Review your provider's requirements for TLS, authentication, and availability before a production rollout. Managed-service compatibility and high-availability failover need environment-specific validation.

## Contributing and license

Open an issue with a reproducible example, or submit a focused pull request. Run the unit suite for CLI or conversion changes, then run the applicable real-service and fault tests for changes to snapshot, replay, or cutover. Include the schema, configuration shape, and sanitized logs where relevant. Keep passwords and generated database artifacts out of commits.

Migrato is distributed under the [MIT License](LICENSE).
