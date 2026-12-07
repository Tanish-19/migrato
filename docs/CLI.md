# Migrato CLI

Install the CLI with `python -m pip install -e '.[test]'` from the checkout. The local commands expect Docker Compose v2 and use the checkout's bundled Compose project.

## Configuration and credentials

- `migrato -c PATH COMMAND` or `migrato --config PATH COMMAND` selects a YAML file explicitly. Put the option before the command.
- With no override, Migrato looks for the nearest `migrato.yml` from the current directory upward, stopping at the Migrato checkout root. Inside the checkout it falls back to `configs/example.yml`. State paths remain relative to the selected YAML file. Use the same configuration for every stage of a migration.
- The process environment takes precedence over `.env` beside the selected YAML, which takes precedence over the checkout's `.env`. Migrato parses dotenv values as text without executing shell syntax or expanding variables. Use single quotes for values containing spaces, `#`, or dollar signs. YAML stores password variable names. Do not commit `.env` or export it alongside reports.
- `migrato init` starts the wizard on a terminal. It prompts for both databases, masks password entry, validates both logins and asks for a dedicated PostgreSQL schema. Enter reuses an available password. New passwords get unique variable names in the YAML and are written to an owner-only `.env` beside it. The wizard chooses a fresh Kafka namespace and replication client ID. Check that Kafka Connect can reach the configured MySQL address before migration. The bundled source address uses the Compose service name inside Connect.
- `migrato init --example` writes the example for scripts or manual editing. Plain `init` also writes the example when stdin is noninteractive. Use `--interactive` to require the wizard. Both modes require a new YAML path. For a separate profile, use `migrato -c profiles/custom.yml init`. Run `migrato -c profiles/custom.yml doctor` and `inspect` before launching it.

## Local infrastructure

`migrato setup` creates the missing default YAML, generates passwords for fresh local database storage when needed, starts the four core services, and checks MySQL, PostgreSQL, Kafka and Kafka Connect. It keeps existing settings and containers. If storage already exists and a password is missing, supply the password used by that database in the process environment or checkout `.env` and rerun setup. `--wait-timeout` controls the Compose readiness wait and the subsequent Connect health-check retry window in seconds. Setup checks the bundled local endpoints. Use `doctor` to check a custom config.

`migrato stop` checks for active local CLI migrations and PostgreSQL advisory locks, then stops the Compose project's services, including any enabled optional profiles. It preserves containers and volumes. Wait for verification or cutover to finish before stopping. For running replay, use `migrato pause`, then wait for `migrato status` to show the worker stopped. Restart with `migrato setup`. Resume an unfinished run with `migrato resume` using the same configuration.

## Migration commands

| Command | Behavior |
| --- | --- |
| `doctor` | Check configured MySQL, PostgreSQL, Kafka and Kafka Connect services. |
| `inspect` | Review source tables, row estimates, schema issues and target readiness. |
| `plan` | Print PostgreSQL DDL to stdout and conversion findings to stderr. |
| `start` | Launch the worker in the background. Add `--watch` to follow it or use `--foreground` for supervision. Both accept `--no-progress`. |
| `status --watch` | Follow stage, table progress, measured COPY bytes, rates, and CDC. Ctrl-C exits the display. `--no-progress` shows one reading. |
| `pause` | Request a safe pause. Kafka Connect continues capturing committed writes while the stack runs. |
| `resume` | Continue from the durable PostgreSQL checkpoint. Accepts `--foreground`, `--watch` and `--no-progress`. |
| `verify --online` | Compare matching read views while writers continue. Plain `verify` fences writers and leaves replay paused. |
| `cutover` | Drain through the final CDC marker, verify, and activate the target route. Use `--full` to compare all selected rows under the writer fence. |
| `report` | Export `--format html`, `pdf`, `json` or `markdown`. Use `--run-id ID` or `--output PATH` to select the run and destination. |
| `history` | List recorded runs and statuses. Accepts `--json`. |
| `logs --lines 50` | Read recent detached worker logs. |
| `metrics` | Serve measured Prometheus samples on `127.0.0.1:9467/metrics`. Measurements that are unavailable are omitted. |

`doctor`, `inspect`, `plan`, `status`, `verify`, `cutover`, `report` and `demo` accept `--json`. `report --json` preserves the original state on stdout. `report --format json` writes a file. `verify`, `cutover`, `demo` and `benchmark` accept `--no-progress`. Non-terminal output omits live rendering. Use `migrato COMMAND --help` for options.

## Report storage and metric definitions

The history index is local to the checkout and references the SQLite state for each run. `migrato report` reads the latest registered run and saves a timestamped HTML file under `reports/` in the invocation directory. `-c PATH report` selects a profile's state, including older runs with existing local state. `--output` can name an output directory or an unused filename with the format's extension. Cutover and each demo or benchmark attempt automatically save HTML outside the measured operation. A failed detached worker with recorded history also saves an HTML report. Paused and interrupted runs can be exported on demand.

Snapshot bytes are the serialized payload accepted by the PostgreSQL COPY writer. Percent and ETA use source estimates until the target snapshot commits. Kafka records since the anchor include framing and marker records. Migrato reports the durable applied row count separately. Per-operation totals become unavailable if an abrupt stop leaves a gap between the durable checkpoint and the last telemetry sample. Final CDC catch-up measures marker capture and drain. The held writer fence measures application write interruption. Verification, snapshot and elapsed timings are separate measurements and can overlap.

## Benchmarks and the interview demo

`migrato benchmark --rows 10k` accepts integer row counts and whole-number `k` and `m` suffixes. For example, `10k`, `100k` and `1m` mean 10,000, 100,000 and 1,000,000. The minimum is 100 rows. Existing options include `--output`, `--writes-per-second`, `--warmup-seconds`, `--recovery`, `--trials`, `--modes` and `--sustain-seconds`. The default benchmark compares offline, live and online runs using the existing matched-trial methodology.

`migrato demo --rows 10k` runs one real online trial. It generates a shop dataset, starts continuous writes, copies a consistent snapshot, applies CDC, verifies matching read views, cuts over and confirms writes reach PostgreSQL. The final table reports actual measurements. Snapshot rows can exceed seed rows because the workload starts before the snapshot. The source account needs permission to create a MySQL database. Every invocation uses unique source and target names and a unique Kafka namespace. It retains the schemas, topics, local state and reports for review. The demo uses the benchmark's existing writer and verification path.

By default each demo writes benchmark JSON, CSV, Markdown, generated YAML and worker logs under a unique directory in `.migrato/demos`. Use `--output PATH` to choose another parent directory. The automatic HTML report is saved separately under the current directory's `reports/`. Use `history` to select another format by run ID, or use the generated YAML with `-c` for `status`, `report` or `logs`. When the generated file is outside the checkout, supply the credential variables from the environment or a sibling `.env`.

See the [operating guide](OPERATIONS.md) for the consistency contract, writer adapter requirements and production migration constraints.
