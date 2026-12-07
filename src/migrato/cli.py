from contextlib import contextmanager
from dataclasses import replace
from importlib import import_module
import json
import os
from pathlib import Path
from tempfile import mkdtemp
import time
from uuid import uuid4

from rich.console import Console
from rich.live import Live
from rich.table import Table
from rich.text import Text
import typer
import yaml

from .config import (DEFAULT_CONFIG, META, Config, Unsafe, config_env, discover, example_text,
                     load, project_root, read_env)
from .cutover import authoritative, online_verify
from .history import History, endpoints
from .monitor import active, dashboard, live_monitor, outcome
from .redact import redact, safe_data
from .reporting import ReportFormat, timestamp, write_report
from .db import mysql, postgres
from .schema import inspect as inspect_source, target_info
from .snapshot import binlog_position, source_identity
from .state import State
from .stream import rest
from .worker import entry, launch, running
from . import local

app = typer.Typer(no_args_is_help=True, help="Orchestrate live MySQL to PostgreSQL migrations.")
console = Console()
error = Console(stderr=True)


@app.callback()
def main(ctx: typer.Context, config: Path | None = typer.Option(
    None, "--config", "-c", help="Use this YAML configuration instead of automatic discovery."
)):
    command = ctx.invoked_subcommand
    ctx.obj = config or discover(Path.cwd(), create=command in {"init", "setup"})
    root = project_root(ctx.obj.absolute().parent) or project_root(Path.cwd())
    ctx.meta["project_root"] = root
    ctx.meta["explicit_config"] = config is not None
    if root and command in local.ACTIVE_COMMANDS | {"setup", "stop", "init"}:
        try:
            ctx.with_resource(local.lifecycle_lock(root, exclusive=command in {"setup", "stop"}))
        except (Unsafe, OSError) as exc:
            fail(exc)


def emit(data, as_json):
    if as_json:
        typer.echo(json.dumps(data, indent=2, default=str))
    else:
        console.print_json(data=json.loads(json.dumps(data, default=str)))


def fail(exc, cfg=None):
    error.print(f"Error: {redact(exc, cfg)}", style="bold red", markup=False)
    raise typer.Exit(1) from None


@app.command()
def init(ctx: typer.Context, interactive: bool | None = typer.Option(
    None, "--interactive/--example", help="Prompt for database settings or write the example directly."
)):
    """Configure and validate database connections, or write an example."""
    try:
        path = ctx.obj.absolute()
        if os.path.lexists(path):
            raise Unsafe(f"Configuration already exists at {path}. Select a new path with --config.")
        template = example_text()
        if interactive is None:
            interactive = typer.get_text_stream("stdin").isatty()
        if interactive:
            template = configure_databases(path, template)
        local.write_new(path, template)
    except (typer.Abort, KeyboardInterrupt):
        raise
    except Exception as exc:
        fail(exc)
    console.print(Text.assemble(("Created ", "green"), str(path)))
    hint = config_hint(path)
    console.print(f"Next, run {hint} doctor.", markup=False)


def config_hint(path):
    import shlex

    if path == discover(Path.cwd()):
        return "migrato"
    return f"migrato -c {shlex.quote(str(path))}"


def configure_databases(path, template):
    data = yaml.safe_load(template)
    cfg = Config(path, data, config_env(path))
    credentials = {}
    for side, label, connect in (("source", "MySQL source", mysql), ("target", "PostgreSQL target", postgres)):
        console.rule(label)
        settings = data[side]
        for field in ("host", "port", "user", "database"):
            field_type = int if field == "port" else str
            settings[field] = typer.prompt(field.capitalize(), default=settings[field], type=field_type)
        if not 1 <= settings["port"] <= 65535:
            raise Unsafe(f"{label} port must be between 1 and 65535")
        variable = settings["password_env"]
        current = os.environ.get(variable, cfg.env.get(variable))
        prompt = "Password (Enter to reuse the configured value)" if current is not None else "Password"
        password = typer.prompt(prompt, hide_input=True, default="", show_default=False)
        if password or current is None:
            variable = f"MIGRATO_{side.upper()}_PASSWORD_{uuid4().hex.upper()}"
            settings["password_env"] = variable
            credentials[variable] = password
        try:
            with console.status(f"Connecting to {label}…"), connect(replace(cfg, env={**cfg.env, **credentials})):
                pass
        except Exception:
            raise Unsafe(f"Could not connect to {label}. Check the host, database, username and password.") from None
        console.print(f"[green]Connected[/green] to {label}")
    data["target_schema"] = typer.prompt("Dedicated PostgreSQL schema", default=data["target_schema"])
    schema = data["target_schema"]
    if not schema or schema in {"public", META, "information_schema"} or schema.startswith("pg_"):
        raise Unsafe("Use a dedicated target schema")
    source = data["source"]
    if (source["host"], source["port"]) != ("127.0.0.1", 3307):
        data["kafka"]["connector_source_host"] = source["host"]
        data["kafka"]["connector_source_port"] = source["port"]
    data["kafka"]["namespace"] = f"migrato-{uuid4().hex[:16]}"
    data["kafka"]["server_id"] = 100000 + int(uuid4().hex[:6], 16)
    path.parent.mkdir(parents=True, exist_ok=True)
    local.append_credentials(path.parent / ".env", credentials)
    return yaml.safe_dump(data, sort_keys=False)


def planning(ctx):
    cfg = load(ctx.obj)
    with mysql(cfg) as source, postgres(cfg) as pg:
        plan = inspect_source(cfg, source)
        target = target_info(cfg, pg)
        try:
            identity = source_identity(source)
            boundary = binlog_position(source)
        except Unsafe as exc:
            identity = boundary = None
            plan.issues.append(str(exc))
        if target["schema_exists"]:
            plan.issues.append("Target schema already exists. A new migration needs an unused schema")
    return plan, target, identity, boundary


@app.command()
def inspect(ctx: typer.Context, as_json: bool = typer.Option(False, "--json")):
    """Inspect source capabilities and target readiness."""
    try:
        plan, target, identity, boundary = planning(ctx)
        if as_json:
            emit({"ready": not plan.issues, "source_uuid": identity, "binlog": boundary,
                  "target": target, **plan.json()}, True)
        else:
            table = Table("Table", "Estimated rows", "Bytes", "Primary key")
            for info in plan.tables.values():
                table.add_row(info.name, f"{info.estimates:,}", f"{info.size:,}", ", ".join(info.pk))
            console.print(table)
            emit({"target": target, "issues": plan.issues, "notes": plan.notes}, False)
        if plan.issues:
            raise typer.Exit(1)
    except Exception as exc:
        if isinstance(exc, typer.Exit):
            raise
        fail(exc)


@app.command()
def plan(ctx: typer.Context, as_json: bool = typer.Option(False, "--json")):
    """Generate reviewable DDL and conversion findings."""
    try:
        result, _target, _identity, _boundary = planning(ctx)
        if as_json:
            emit(result.json(), True)
        else:
            for statement in result.ddl + result.after_copy:
                typer.echo(statement + ";")
            for issue in result.issues + result.notes:
                error.print(issue, markup=False)
        if result.issues:
            raise typer.Exit(1)
    except Exception as exc:
        if isinstance(exc, typer.Exit):
            raise
        fail(exc)


def remember(cfg, **metadata):
    try:
        return History(Path.cwd()).register(cfg, **metadata)
    except Exception:
        error.print("Could not record migration history. Migration execution can continue.", markup=False)
        return None


def automatic_report(run, *, output=None, quiet=False):
    if run is None:
        return
    try:
        path = write_report(run, output=output)
        if not quiet:
            console.print(f"Saved migration report to {path}", markup=False)
    except Exception:
        error.print("Could not save the automatic report. Run migrato report to retry.", markup=False)


def follow(state, databases):
    data = state.read()
    if not console.is_terminal or not active(data):
        console.print(dashboard(data, databases))
        return
    with Live(dashboard(data, databases), console=console, auto_refresh=False) as live:
        while active(data):
            time.sleep(0.4)
            data = state.read()
            live.update(dashboard(data, databases), refresh=True)


def launch_command(ctx, foreground, watch, no_progress):
    cfg = None
    try:
        cfg = load(ctx.obj)
        state = State(cfg)
        run = remember(cfg)
        if run:
            state.observe(report_root=str(Path.cwd()))
        databases = endpoints(cfg)
        with live_monitor(console, lambda: dashboard(state.read(), databases),
                          enabled=foreground and not no_progress):
            pid = launch(cfg, foreground)
        if pid:
            console.print(f"[green]Migration worker started[/green] (PID {pid}).")
            console.print(f"Follow progress with {config_hint(ctx.obj.absolute())} status --watch.", markup=False)
            if watch and not no_progress:
                follow(state, databases)
        elif state.read().get("phase") == "failed":
            automatic_report(run)
            raise Unsafe(state.read().get("last_error") or "Worker failed")
    except Exception as exc:
        fail(exc, cfg)


@app.command()
def start(ctx: typer.Context, foreground: bool = False, watch: bool = False, no_progress: bool = typer.Option(False, "--no-progress", help="Disable live progress rendering.")):
    """Start the migration worker, detached by default."""
    launch_command(ctx, foreground, watch, no_progress)


@app.command(name="_worker", hidden=True)
def worker(ctx: typer.Context):
    cfg = load(ctx.obj)
    entry(cfg)
    data = State(cfg).read()
    if data.get("phase") == "failed" and data.get("report_root"):
        directory = Path(data["report_root"])
        try:
            run = History(directory).register(cfg)
        except Exception:
            return
        automatic_report(run, output=directory / "reports", quiet=True)


@app.command()
def pause(ctx: typer.Context):
    """Request a pause at the next safe point."""
    try:
        cfg = load(ctx.obj)
        State(cfg).update(pause_requested=True)
        hint = config_hint(ctx.obj.absolute())
        console.print(f"Pause requested. Use {hint} status to check when the worker exits.", markup=False)
    except Exception as exc:
        fail(exc)


@app.command()
def resume(ctx: typer.Context, foreground: bool = False, watch: bool = False, no_progress: bool = typer.Option(False, "--no-progress", help="Disable live progress rendering.")):
    """Resume from the durable PostgreSQL checkpoint."""
    launch_command(ctx, foreground, watch, no_progress)


def status_data(state):
    data = state.read()
    from psutil import Error, Process

    data["worker_running"] = running(data.get("pid"))
    if data["worker_running"]:
        try:
            data["worker_rss_bytes"] = Process(data["pid"]).memory_info().rss
        except Error:
            data["worker_rss_bytes"] = None
    if data.get("online_verification_running"):
        data["online_verification_running"] = running(data.get("online_verification_pid"))
    now = time.time()
    data["elapsed_seconds"] = max(0, (data.get("finished_at") or now) - (data.get("started") or now))
    done = data.get("rows", 0)
    estimate = sum(data.get("estimates", {}).values())
    rate = data.get("rows_per_second", 0)
    data["eta_seconds"] = (estimate - done) / rate if rate and estimate > done and data.get("phase") == "snapshot" else None
    return data


def measure(value, spec, unit=""):
    return "—" if value is None else format(value, spec) + unit


@app.command()
def status(ctx: typer.Context, as_json: bool = typer.Option(False, "--json"), watch: bool = False,
           no_progress: bool = typer.Option(False, "--no-progress", help="Disable live progress rendering.")):
    """Show migration progress, estimates and CDC lag."""
    cfg = None
    try:
        cfg = load(ctx.obj)
        state = State(cfg)
        if as_json:
            emit(safe_data(status_data(state), cfg), True)
        elif watch and not no_progress:
            follow(state, endpoints(cfg))
        else:
            console.print(dashboard(state.read(), endpoints(cfg)))
    except Exception as exc:
        fail(exc, cfg)


def verification_command(ctx, activate, as_json, adapter, *, online=False, full=False, no_progress=False):
    cfg = None
    run = None
    state = None
    try:
        plugin = None
        if adapter:
            module, separator, name = adapter.partition(":")
            if not separator:
                raise Unsafe("Use module:class for --adapter")
            plugin = getattr(import_module(module), name)()
        cfg = load(ctx.obj)
        state = State(cfg)
        if state.read().get("started"):
            run = remember(cfg)
        databases = endpoints(cfg)
        state.observe(operation_pid=os.getpid())
        with live_monitor(console, lambda: dashboard(state.read(), databases, "Cutover" if activate else "Verification"),
                          enabled=not (as_json or no_progress)):
            report = online_verify(cfg, plugin) if online else authoritative(cfg, activate, plugin, incremental=not full)
        result = {"phase": state.read().get("phase"), **report}
        if activate:
            result["interruption_seconds"] = state.read().get("interruption_seconds")
        emit(safe_data(result, cfg), as_json)
        if not report["consistent"]:
            raise typer.Exit(1)
        if not as_json:
            message = ("Cutover and verification passed." if activate else
                       "Online verification passed. Review status before cutover." if online else
                       "Verification passed. Replay is paused.")
            console.print(f"[green]{message}[/green]")
    except typer.Exit:
        raise
    except Exception as exc:
        fail(exc, cfg)
    finally:
        if state is not None:
            state.observe(operation_pid=None)
        if activate:
            automatic_report(run, quiet=as_json)


@app.command()
def verify(ctx: typer.Context, as_json: bool = typer.Option(False, "--json"), adapter: str = "",
           online: bool = typer.Option(False, help="Compare paired read views while writes continue."),
           no_progress: bool = typer.Option(False, "--no-progress", help="Disable live progress rendering.")):
    """Fence writes, drain CDC and verify. Leaves replay paused."""
    verification_command(ctx, False, as_json, adapter, online=online, no_progress=no_progress)


@app.command()
def cutover(ctx: typer.Context, as_json: bool = typer.Option(False, "--json"), adapter: str = "",
            full: bool = typer.Option(False, help="Force full verification inside the writer fence."),
            no_progress: bool = typer.Option(False, "--no-progress", help="Disable live progress rendering.")):
    """Fence writers, verify and activate the target route."""
    verification_command(ctx, True, as_json, adapter, full=full, no_progress=no_progress)


def discover_record(ctx, store):
    if not ctx.obj.is_file():
        return None
    cfg = load(ctx.obj)
    if (cfg.state / "state.sqlite").is_file():
        state = State(cfg)
        data = state.read()
        if data.get("started") or data.get("snapshot") or data.get("phase"):
            return store.register(cfg)
    return None


@app.command()
def report(ctx: typer.Context, as_json: bool = typer.Option(False, "--json", help="Print legacy live state JSON."),
           format: ReportFormat = typer.Option(ReportFormat.html, "--format"),
           run_id: str | None = typer.Option(None), output: Path | None = typer.Option(None)):
    """Export a recorded migration. Default to the latest run and HTML."""
    cfg = None
    try:
        if as_json:
            if output or run_id or ctx.get_parameter_source("format").name == "COMMANDLINE":
                raise Unsafe("Use --format json with --run-id or --output, or --json for live state on stdout.")
            cfg = load(ctx.obj)
            state = State(cfg)
            emit(safe_data({**status_data(state), "failures": state.failures()}, cfg), True)
            return
        store = History(Path.cwd())
        if run_id:
            run = store.select(run_id)
        elif ctx.meta["explicit_config"]:
            run = discover_record(ctx, store)
        else:
            run = store.select() or discover_record(ctx, store)
        if run is None:
            raise Unsafe("No recorded migration. Run migrato start, demo, or benchmark first.")
        console.print(f"Saved migration report to {write_report(run, format, output)}", markup=False)
    except Exception as exc:
        fail(exc, cfg)


@app.command()
def history(ctx: typer.Context, as_json: bool = typer.Option(False, "--json")):
    """List recorded migration runs and their latest observed statuses."""
    try:
        store = History(Path.cwd())
        runs = store.runs()
        if not runs or ctx.meta["explicit_config"]:
            discover_record(ctx, store)
            runs = store.runs()
        results = []
        for run in runs:
            data, _ = run.read()
            results.append({"run_id": run.id, "kind": run.metadata["kind"], "mode": run.metadata.get("mode"),
                            "status": outcome(data), "started_at": timestamp(data.get("started") or run.registered_at)})
        if as_json:
            emit(results, True)
        elif not results:
            console.print("No recorded migrations.")
        else:
            table = Table("Run ID", "Kind", "Mode", "Status", "Started (UTC)")
            for row in results:
                table.add_row(*(Text(str(value) if value is not None else "N/A") for value in row.values()))
            console.print(table)
    except Exception as exc:
        fail(exc)


@app.command()
def logs(ctx: typer.Context, lines: int = typer.Option(50, min=1)):
    """Print the most recent worker log lines."""
    from collections import deque

    try:
        cfg = load(ctx.obj)
        path = State(cfg).dir / "worker.log"
        if path.exists():
            with path.open() as handle:
                typer.echo(redact("".join(deque(handle, maxlen=lines)), cfg), nl=False)
        else:
            error.print("No worker log yet. Start a detached worker with migrato start.", markup=False)
    except Exception as exc:
        fail(exc)


@app.command()
def doctor(ctx: typer.Context, as_json: bool = typer.Option(False, "--json")):
    """Check MySQL, PostgreSQL, Kafka and Kafka Connect."""
    try:
        results = health_checks(load(ctx.obj))
        show_health(results, as_json)
        if not all(service["ok"] for service in results.values()):
            if not as_json:
                error.print("Check connection settings and credentials. For the local stack, run migrato setup.")
            raise typer.Exit(1)
    except typer.Exit:
        raise
    except Exception as exc:
        fail(exc)


def health_checks(cfg):
    from .stream import admin

    results = {}

    def check(name, fn):
        try:
            results[name] = {"ok": True, "details": fn()}
        except Exception as exc:
            results[name] = {"ok": False, "details": str(exc)}

    def source():
        with mysql(cfg) as db:
            return [source_identity(db), binlog_position(db)]

    def target():
        with postgres(cfg) as db:
            return target_info(cfg, db)

    check("mysql", source)
    check("postgresql", target)
    check("kafka", lambda: admin(cfg).list_topics(timeout=8).cluster_id)
    check("connect", lambda: rest(cfg, "/"))
    return results


def show_health(results, as_json=False):
    if as_json:
        emit(results, True)
        return
    table = Table("Service", "Status", "Details")
    for service, result in results.items():
        details = result["details"]
        table.add_row(service, "[green]OK[/green]" if result["ok"] else "[red]Failed[/red]",
                      Text(details if isinstance(details, str) else json.dumps(details, default=str)))
    console.print(table)


def checkout(ctx):
    root = ctx.meta["project_root"]
    if root is None:
        raise Unsafe("Run this command from the Migrato checkout containing docker-compose.yml.")
    return root


@app.command()
def setup(ctx: typer.Context, wait_timeout: int = typer.Option(180, min=1)):
    """Initialize missing local settings and start and check the Docker services."""
    try:
        root = checkout(ctx)
        local.bootstrap_credentials(root)
        path = ctx.obj.absolute()
        if not os.path.lexists(path):
            try:
                local.write_new(path, example_text())
            except FileExistsError:
                pass
        cfg = Config(root / DEFAULT_CONFIG, yaml.safe_load(example_text()), read_env(root / ".env"))
        local.compose(root, "up", "-d", "--no-recreate", "--wait", "--wait-timeout", str(wait_timeout), *local.SERVICES)
        deadline = time.monotonic() + wait_timeout
        with console.status("Checking the local databases, Kafka and Kafka Connect…"):
            while True:
                results = health_checks(cfg)
                other_services_ok = all(result["ok"] for name, result in results.items() if name != "connect")
                if results["connect"]["ok"] or not other_services_ok or time.monotonic() >= deadline:
                    break
                time.sleep(1)
        show_health(results)
        if not all(result["ok"] for result in results.values()):
            raise Unsafe("Local health checks failed. Check Docker Compose logs and the existing database credentials.")
        console.print("[green]Local infrastructure is ready.[/green] Run [bold]migrato demo[/bold] for an isolated demonstration.")
    except Exception as exc:
        fail(exc)


@app.command()
def stop(ctx: typer.Context):
    """Stop the local Compose services after checking for active migrations."""
    try:
        root = checkout(ctx)
        if any(local.active_processes()) or local.active_database_locks(root):
            raise Unsafe("A Migrato process or PostgreSQL advisory lock is active. Wait for verification or cutover to finish, or pause replay and wait for its worker to exit.")
        local.compose(root, "--profile", "*", "stop")
        console.print("[green]Local infrastructure stopped.[/green] Run [bold]migrato setup[/bold] to start it again.")
    except Exception as exc:
        fail(exc)


def parse_rows(value):
    try:
        suffix = value[-1:].lower()
        count = int(value[:-1]) * {"k": 1000, "m": 1000000}[suffix] if suffix in {"k", "m"} else int(value)
    except ValueError:
        raise typer.BadParameter("Use an integer or a count such as 10k, 100k or 1m.") from None
    if count < 100:
        raise typer.BadParameter("Use at least 100 rows.")
    return count


@contextmanager
def experiment(kind, cfg, *, no_progress, quiet=False):
    runs = []
    current = None
    base_databases = endpoints(cfg)

    def attach(trial_cfg, state, mode):
        nonlocal current
        if current:
            current[1].observe(experiment_pid=None)
        state.observe(phase="seeding", phase_at=time.time(), experiment_pid=os.getpid())
        current = remember(trial_cfg, kind=kind, mode=mode), state, endpoints(trial_cfg), mode
        runs.append(current)

    def render():
        if current is None:
            return dashboard({}, base_databases, kind.title())
        run, state, databases, mode = current
        data = state.read()
        return dashboard(data, databases, f"{kind.title()} · trial {len(runs)} · {mode}", mode)

    try:
        with live_monitor(console, render, enabled=not no_progress):
            yield attach
    except KeyboardInterrupt:
        if current:
            current[1].observe(experiment_interrupted=True)
        raise
    except Exception as exc:
        if current:
            state = current[1]
            data = state.read()
            state.observe(experiment_failed=True, finished_at=data.get("finished_at") or time.time())
            try:
                state.fail(data.get("phase", "preparing trial"), redact(exc, cfg))
            except Exception:
                pass
        raise
    finally:
        for run, state, _, _ in runs:
            state.observe(experiment_pid=None)
            automatic_report(run, quiet=True)
        if runs and not quiet:
            console.print(f"Recorded {len(runs)} migration run(s). Use migrato history to find their report IDs.",
                          markup=False)


@app.command()
def benchmark(ctx: typer.Context, rows: str = typer.Option("10k", callback=parse_rows), output: Path = Path("reports"),
              writes_per_second: float = typer.Option(25.0, min=0.1), warmup_seconds: float = typer.Option(2.0, min=0),
              recovery: bool = typer.Option(False, help="Terminate the live worker and measure recovery."),
              trials: int = typer.Option(1, min=1),
              modes: str = typer.Option("offline,live,online"),
              sustain_seconds: float = typer.Option(0, min=0), no_progress: bool = typer.Option(False, "--no-progress", help="Disable live progress rendering.")):
    """Run matched offline and live trials in fresh, dedicated schemas."""
    from .bench import benchmark as run_benchmark

    cfg = None
    try:
        selected = tuple(part.strip() for part in modes.split(","))
        if not set(selected) <= {"offline", "live", "online"} or len(set(selected)) != len(selected):
            raise Unsafe("Specify distinct modes from offline,live,online")
        cfg = load(ctx.obj)
        with experiment("benchmark", cfg, no_progress=no_progress) as attach:
            result = run_benchmark(cfg, rows, output, writes_per_second, warmup_seconds, recovery,
                                   trials, selected, sustain_seconds, on_trial=attach)
        emit(result, False)
    except Exception as exc:
        fail(exc, cfg)


@app.command()
def demo(ctx: typer.Context, rows: str = typer.Option("10k", callback=parse_rows),
         writes_per_second: float = typer.Option(25.0, min=0.1),
         output: Path = Path(".migrato/demos"),
         as_json: bool = typer.Option(False, "--json"), no_progress: bool = typer.Option(False, "--no-progress", help="Disable live progress rendering.")):
    """Run an isolated shop migration under live writes and report measured cutover results."""
    from .bench import benchmark as run_benchmark

    run_dir = cfg = None
    try:
        cfg = load(ctx.obj)
        output = output.resolve()
        output.mkdir(mode=0o700, parents=True, exist_ok=True)
        run_dir = Path(mkdtemp(prefix="demo-", dir=output))
        if not as_json:
            console.print(f"Seeding {rows:,} rows in an isolated shop schema. Results and logs go to {run_dir}", markup=False)
        with experiment("demo", cfg, no_progress=no_progress or as_json, quiet=as_json) as attach:
            result = run_benchmark(cfg, rows, run_dir, writes_per_second, 2.0, False,
                                   modes=("online",), on_trial=attach)
        result["output_dir"] = str(run_dir)
        if as_json:
            emit(result, True)
            return
        measured = result["trials"][0]
        table = Table("Measurement", "Result")
        for label, key, spec, unit in (
            ("Snapshot rows", "snapshot_rows", ",d", ""),
            ("Snapshot throughput", "snapshot_rows_per_second", ",.0f", " rows/s"),
            ("CDC events applied", "cdc_events", ",d", ""),
            ("Peak sampled CDC lag", "peak_sampled_cdc_lag_ms", ",g", " ms"),
            ("End-to-end", "end_to_end_seconds", ".3f", " s"),
            ("Writer interruption", "write_interruption_seconds", ".3f", " s"),
            ("MySQL transactions", "source_transactions", ",d", ""),
            ("Post-cutover PostgreSQL transactions", "target_transactions", ",d", ""),
        ):
            table.add_row(label, measure(measured.get(key), spec, unit))
        console.print(table)
        console.print("[green]Verification passed and writes reached PostgreSQL after cutover.[/green]")
        console.print(f"Run schema {measured['schema']}. JSON, CSV, Markdown and worker logs are in {run_dir}.", markup=False)
    except Exception as exc:
        if run_dir is not None:
            error.print(f"Demo files are in {run_dir}", markup=False)
        fail(exc, cfg)


@app.command()
def metrics(ctx: typer.Context, host: str = "127.0.0.1", port: int = 9467):
    """Expose local worker metrics in Prometheus text format."""
    from http.server import BaseHTTPRequestHandler, HTTPServer

    try:
        state = State(load(ctx.obj))
    except Exception as exc:
        fail(exc)

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/metrics":
                self.send_error(404)
                return
            data = status_data(state)
            body = "".join(f"migrato_{key} {float(data[key])}\n" for key in (
                "rows", "rows_per_second", "cdc_events", "cdc_lag_records", "cdc_lag_ms",
                "cdc_events_per_second", "retries", "elapsed_seconds", "interruption_seconds",
                "online_tables_done", "online_tables_total", "pending_changed_events", "pending_changed_keys", "cutover_ready", "worker_rss_bytes",
            ) if data.get(key) is not None and (key != "elapsed_seconds" or data.get("started"))).encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4")
            self.end_headers()
            self.wfile.write(body)

    try:
        with HTTPServer((host, port), Handler) as server:
            console.print(f"Serving Prometheus metrics on {host}:{server.server_port}/metrics", markup=False)
            server.serve_forever()
    except OSError as exc:
        fail(exc)
