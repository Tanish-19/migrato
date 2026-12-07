from importlib import import_module, resources
import json
from pathlib import Path
import time

from rich.console import Console
from rich.live import Live
from rich.progress import BarColumn, Progress, TextColumn
from rich.table import Table
import typer

from .config import Unsafe, load
from .cutover import authoritative, online_verify
from .db import mysql, postgres
from .schema import inspect as inspect_source, target_info
from .snapshot import binlog_position, source_identity
from .state import State
from .stream import rest
from .worker import entry, launch, running

app = typer.Typer(no_args_is_help=True, help="Orchestrate live MySQL to PostgreSQL migrations.")
console = Console()
error = Console(stderr=True)


@app.callback()
def main(ctx: typer.Context, config: Path = typer.Option(Path("migrato.yml"), "--config", "-c")):
    ctx.obj = config


def emit(data, as_json):
    if as_json:
        typer.echo(json.dumps(data, indent=2, default=str))
    else:
        console.print_json(data=json.loads(json.dumps(data, default=str)))


def fail(exc):
    error.print(f"Error: {exc}", style="bold red", markup=False)
    raise typer.Exit(1) from None


@app.command()
def init(ctx: typer.Context):
    """Write an example configuration."""
    try:
        ctx.obj.parent.mkdir(parents=True, exist_ok=True)
        with ctx.obj.open("x") as handle:
            handle.write(resources.files("migrato").joinpath("example.yml").read_text())
    except OSError as exc:
        fail(exc)
    console.print(f"Created {ctx.obj}", markup=False)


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


def launch_command(ctx, foreground):
    try:
        cfg = load(ctx.obj)
        pid = launch(cfg, foreground)
        if pid:
            console.print(f"Migration worker started (PID {pid}).")
        elif State(cfg).read().get("phase") == "failed":
            fail(Unsafe(State(cfg).read().get("last_error", "Worker failed")))
    except Exception as exc:
        if isinstance(exc, typer.Exit):
            raise
        fail(exc)


@app.command()
def start(ctx: typer.Context, foreground: bool = False):
    """Start the migration worker, detached by default."""
    launch_command(ctx, foreground)


@app.command(name="_worker", hidden=True)
def worker(ctx: typer.Context):
    entry(load(ctx.obj))


@app.command()
def pause(ctx: typer.Context):
    """Request a pause at the next safe point."""
    try:
        State(load(ctx.obj)).update(pause_requested=True)
        console.print("Pause requested.")
    except Exception as exc:
        fail(exc)


@app.command()
def resume(ctx: typer.Context, foreground: bool = False):
    """Resume from the durable PostgreSQL checkpoint."""
    launch_command(ctx, foreground)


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
    data["elapsed_seconds"] = max(0, data.get("finished_at", time.time()) - data.get("started", time.time()))
    done = data.get("rows", 0)
    estimate = sum(data.get("estimates", {}).values())
    rate = data.get("rows_per_second", 0)
    data["eta_seconds"] = (estimate - done) / rate if rate and estimate > done and data.get("phase") == "snapshot" else None
    return data


def render_status(data):
    heading = Table("Stage", "Worker", "Rows/s", "CDC events", "Lag records", "Last latency", "Errors", "Elapsed", "ETA")
    heading.add_row(data.get("phase", "idle"), "running" if data["worker_running"] else "stopped",
                    f"{data.get('rows_per_second', 0):,.0f}", str(data.get("cdc_events", 0)),
                    str(data.get("cdc_lag_records", "—")),
                    f"{data['cdc_lag_ms']} ms" if data.get("cdc_lag_ms") is not None else "—", str(data.get("errors", 0)), f"{data['elapsed_seconds']:.1f}s",
                    f"{data['eta_seconds']:.1f}s" if data["eta_seconds"] is not None else "—")
    progress = Progress(TextColumn("{task.description}"), BarColumn(), TextColumn("{task.completed:,.0f} rows"))
    for name, count in data.get("tables", {}).items():
        estimate = data.get("estimates", {}).get(name, 0)
        progress.add_task(name, total=max(estimate, count, 1), completed=count)
    from rich.console import Group

    verification = ""
    if data.get("verification_mode"):
        readiness = "ready" if data.get("cutover_ready") else "verification pending or full comparison required"
        if data.get("phase") == "complete":
            audit = (data.get("verification") or {}).get("independent_audit")
            readiness = f"independent audit {audit['status']}" if audit else "cutover complete"
        verification = (
            f"Verification {data['verification_mode']} · "
            f"{data.get('online_tables_done', 0)}/{data.get('online_tables_total', 0)} tables · "
            f"{data.get('pending_changed_keys') if data.get('pending_changed_keys') is not None else '—'} changed keys · "
            f"{readiness}"
        )
    return Group(heading, progress, verification, data.get("last_error") or "")


@app.command()
def status(ctx: typer.Context, as_json: bool = typer.Option(False, "--json"), watch: bool = False):
    """Show migration progress, estimates and CDC lag."""
    try:
        state = State(load(ctx.obj))
        data = status_data(state)
        if as_json:
            emit(data, True)
        elif watch and data["worker_running"]:
            with Live(render_status(data), console=console, refresh_per_second=2) as live:
                while data["worker_running"]:
                    time.sleep(0.5)
                    data = status_data(state)
                    live.update(render_status(data))
        else:
            console.print(render_status(data))
    except Exception as exc:
        fail(exc)


def verification_command(ctx, activate, as_json, adapter, *, online=False, full=False):
    try:
        plugin = None
        if adapter:
            module, separator, name = adapter.partition(":")
            if not separator:
                raise Unsafe("Use module:class for --adapter")
            plugin = getattr(import_module(module), name)()
        cfg = load(ctx.obj)
        report = online_verify(cfg, plugin) if online else authoritative(cfg, activate, plugin, incremental=not full)
        result = {"phase": State(cfg).read().get("phase"), **report}
        if activate:
            result["interruption_seconds"] = State(cfg).read().get("interruption_seconds")
        emit(result, as_json)
        if not report["consistent"]:
            raise typer.Exit(1)
    except Exception as exc:
        if isinstance(exc, typer.Exit):
            raise
        fail(exc)


@app.command()
def verify(ctx: typer.Context, as_json: bool = typer.Option(False, "--json"), adapter: str = "",
           online: bool = typer.Option(False, help="Compare paired read views while writes continue.")):
    """Fence writes, drain CDC and verify. Leaves replay paused."""
    verification_command(ctx, False, as_json, adapter, online=online)


@app.command()
def cutover(ctx: typer.Context, as_json: bool = typer.Option(False, "--json"), adapter: str = "",
            full: bool = typer.Option(False, help="Force full verification inside the writer fence.")):
    """Fence writers, verify and activate the target route."""
    verification_command(ctx, True, as_json, adapter, full=full)


@app.command()
def report(ctx: typer.Context, as_json: bool = typer.Option(False, "--json")):
    """Read migration timings, verification and failure history."""
    try:
        state = State(load(ctx.obj))
        emit({**status_data(state), "failures": state.failures()}, as_json)
    except Exception as exc:
        fail(exc)


@app.command()
def logs(ctx: typer.Context, lines: int = typer.Option(50, min=1)):
    """Print the most recent worker log lines."""
    from collections import deque

    try:
        path = State(load(ctx.obj)).dir / "worker.log"
        if path.exists():
            with path.open() as handle:
                typer.echo("".join(deque(handle, maxlen=lines)), nl=False)
    except Exception as exc:
        fail(exc)


@app.command()
def doctor(ctx: typer.Context, as_json: bool = typer.Option(False, "--json")):
    """Check MySQL, PostgreSQL, Kafka and Kafka Connect."""
    from .stream import admin

    try:
        cfg = load(ctx.obj)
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
        emit(results, as_json)
        if not all(service["ok"] for service in results.values()):
            raise typer.Exit(1)
    except Exception as exc:
        if isinstance(exc, typer.Exit):
            raise
        fail(exc)


@app.command()
def benchmark(ctx: typer.Context, rows: int = typer.Option(10000, min=100), output: Path = Path("reports"),
              writes_per_second: float = typer.Option(25.0, min=0.1), warmup_seconds: float = typer.Option(2.0, min=0),
              recovery: bool = typer.Option(False, help="Terminate the live worker and measure recovery."),
              trials: int = typer.Option(1, min=1),
              modes: str = typer.Option("offline,live,online"),
              sustain_seconds: float = typer.Option(0, min=0)):
    """Run matched offline and live trials in fresh, dedicated schemas."""
    from .bench import benchmark as run_benchmark

    try:
        selected = tuple(part.strip() for part in modes.split(","))
        if not set(selected) <= {"offline", "live", "online"} or len(set(selected)) != len(selected):
            raise Unsafe("Specify distinct modes from offline,live,online")
        emit(run_benchmark(load(ctx.obj), rows, output, writes_per_second, warmup_seconds, recovery,
                           trials, selected, sustain_seconds), False)
    except Exception as exc:
        fail(exc)


@app.command()
def metrics(ctx: typer.Context, host: str = "127.0.0.1", port: int = 9467):
    """Expose local worker metrics in Prometheus text format."""
    from http.server import BaseHTTPRequestHandler, HTTPServer

    state = State(load(ctx.obj))

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/metrics":
                self.send_error(404)
                return
            data = status_data(state)
            body = "".join(f"migrato_{key} {float(data.get(key) or 0)}\n" for key in (
                "rows", "rows_per_second", "cdc_events", "cdc_lag_records", "cdc_lag_ms",
                "cdc_events_per_second", "retries", "elapsed_seconds", "interruption_seconds",
                "online_tables_done", "online_tables_total", "pending_changed_events", "pending_changed_keys", "cutover_ready", "worker_rss_bytes",
            )).encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4")
            self.end_headers()
            self.wfile.write(body)

    with HTTPServer((host, port), Handler) as server:
        server.serve_forever()
