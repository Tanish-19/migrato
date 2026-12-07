from contextlib import contextmanager
from threading import Event, Thread
import time

from rich.console import Group
from rich.live import Live
from rich.panel import Panel
from rich.progress_bar import ProgressBar
from rich.table import Table
from rich.text import Text

from .worker import running

ACTIVE_PHASES = {"starting", "seeding", "capture", "snapshot", "constraints", "live", "retrying", "verifying", "cutover"}
STAGES = ("Prepare", "Capture", "Snapshot", "Constraints", "CDC replay", "Verify", "Cutover")
PHASE_STAGE = {"starting": "Prepare", "seeding": "Prepare", "capture": "Capture", "snapshot": "Snapshot",
               "constraints": "Constraints", "live": "CDC replay", "retrying": "CDC replay",
               "verifying": "Verify", "cutover": "Cutover", "cutover_pending": "Cutover",
               "online verification": "Verify", "verification": "Verify", "post-cutover audit": "Verify"}


def active(data):
    return any(running(data.get(key)) for key in ("pid", "operation_pid", "online_verification_pid", "experiment_pid"))


def outcome(data):
    phase = data.get("phase", "idle")
    if data.get("experiment_failed"):
        return "Failed"
    if data.get("experiment_interrupted"):
        return "Interrupted"
    if phase == "complete":
        audit = (data.get("verification") or {}).get("independent_audit", {})
        if audit.get("status") == "pending":
            return "In progress" if active(data) else "Incomplete"
        return "Completed" if (data.get("verification") or {}).get("consistent") is True else "Failed"
    if phase == "failed":
        return "Failed"
    if phase == "cutover_pending":
        return "Incomplete"
    if active(data):
        return "In progress"
    if data.get("cutover_failed") or data.get("verification_failed"):
        return "Failed"
    if phase == "paused":
        return "Paused"
    if phase in ACTIVE_PHASES and (data.get("started") or data.get("phase_at")):
        return "Interrupted"
    return "Incomplete"


def stage_statuses(data, mode=None):
    phase = data.get("phase", "idle")
    stage = PHASE_STAGE.get(data.get("failed_phase") if phase == "retrying" else phase)
    is_active = active(data)
    statuses = dict.fromkeys(STAGES, "Pending")
    if stage:
        statuses[stage] = "Active" if stage == "CDC replay" and phase == "live" else "In Progress"
    if data.get("schema_plan") or phase in {"capture", "snapshot", "constraints", "live", "complete"}:
        statuses["Prepare"] = "Completed"
    if mode != "offline" and (data.get("capture_ready") or (
            data.get("cdc_events") is not None and phase != "complete")):
        statuses["Capture"] = "Active" if is_active and phase != "complete" else "Completed"
    if data.get("snapshot_tables_copied") and phase == "constraints":
        statuses["Snapshot"] = "Completed"
    if data.get("snapshot"):
        statuses["Snapshot"] = statuses["Constraints"] = "Completed"
    if phase == "complete":
        statuses["Cutover"] = "Completed"
        if mode != "offline" and data.get("cdc_events") is not None:
            statuses["Capture"] = statuses["CDC replay"] = "Completed"
    if mode != "offline" and phase == "live" and not running(data.get("pid")):
        statuses["CDC replay"] = "Pending"
    if mode == "offline":
        statuses["Capture"] = statuses["CDC replay"] = "Pending"
    if data.get("online_verification_running") or phase in {"verifying", "cutover"}:
        statuses["Verify"] = "In Progress"
    verification = data.get("verification") or {}
    if verification.get("consistent") and phase not in {"verifying", "cutover"} and not data.get("online_verification_running"):
        statuses["Verify"] = "Completed"
    if (verification.get("independent_audit") or {}).get("status") == "pending" and is_active:
        statuses["Verify"] = "In Progress"
    if data.get("verification_failed") or (verification.get("consistent") is False and statuses["Verify"] != "In Progress"):
        statuses["Verify"] = "Failed"
    if data.get("cutover_failed"):
        statuses["Cutover"] = "Failed"
    if phase == "failed" or outcome(data) == "Interrupted":
        failed = PHASE_STAGE.get(data.get("failed_phase") if phase == "failed" else phase)
        if failed:
            statuses[failed] = "Failed"
    return statuses


def shown(value, spec="", unit=""):
    return "N/A" if value is None else format(value, spec) + unit


def volume(size):
    if size is None:
        return "N/A"
    return f"{size / 1e9:,.2f} GB" if size >= 1e9 else f"{size / 1e6:,.3f} MB"


def snapshot_metrics(data):
    durable = data.get("snapshot")
    rows = (durable or {}).get("rows", data.get("tables", {}))
    estimates = data.get("estimates", {})
    count = sum(rows.values()) if rows or data.get("rows") is not None else None
    counted_bytes = (durable or {}).get("copy_bytes_by_table", data.get("copy_bytes_by_table") if not durable else None)
    if data.get("phase") == "snapshot" and not rows and not counted_bytes:
        counted_bytes = None
    total = sum(rows.values()) if durable else sum(estimates.values()) or None
    seconds = durable.get("seconds") if durable else data.get("snapshot_seconds")
    return rows, estimates, count, total, seconds, counted_bytes, bool(durable)


def snapshot_bar(count, total, committed):
    if committed:
        return ProgressBar(total=1, completed=1), "100%"
    if total and count is not None and count < total:
        percent = min(99.9, 100 * count / total)
        label = f"{percent:.1f}".removesuffix(".0")
        return ProgressBar(total=total, completed=count), f"~{label}%"
    return ProgressBar(total=1, completed=0), "N/A"


def dashboard(data, databases, label="Migration", mode=None):
    stages = stage_statuses(data, mode)
    rows, estimates, count, total, seconds, byte_counts, committed = snapshot_metrics(data)
    progress, percent = snapshot_bar(count, total, committed)
    now = time.time()
    since_sample = now - (data.get("snapshot_sample_at") or 0)
    current = data.get("snapshot_rate") if data.get("phase") == "snapshot" and since_sample < 2 else None
    average = count / seconds if seconds and count is not None else None
    eta = (total - count) / current if current and total and count is not None and count < total else None
    end = data.get("finished_at") or (data.get("phase_at") if not active(data) else None) or now
    started = data.get("started")
    blocks = [Text(f"{label}  |  {outcome(data)}  |  {data.get('phase', 'pending')}", style="bold cyan")]
    for side in ("source", "target"):
        endpoint = databases[side]
        blocks.append(Text(f"{side.title()}  {endpoint['engine']}  {endpoint['host']}:{endpoint['port']} / {endpoint['database']}"
                           + (f" / {databases['target_schema']}" if side == "target" else "")))
    stages_table = Table.grid(padding=(0, 2), expand=True)
    stages_table.add_column(ratio=1)
    stages_table.add_column(ratio=1)
    styles = {"Pending": "dim", "In Progress": "yellow", "Active": "cyan",
              "Completed": "green", "Failed": "red"}
    stage_cells = []
    for stage, status in stages.items():
        value = "Pending (offline)" if mode == "offline" and stage in {"Capture", "CDC replay"} else status
        stage_cells.append(Text.assemble(f"{stage}  ", (value, styles[status])))
    for index in range(0, len(stage_cells), 2):
        stages_table.add_row(*stage_cells[index:index + 2])
    blocks.append(stages_table)

    table = Table("Snapshot table", "Copied", "Total", "COPY volume", "State", expand=True)
    for name in dict.fromkeys((*estimates, *rows)):
        done = rows.get(name)
        size = byte_counts.get(name) if byte_counts is not None else None
        target = shown(done, ",d") if committed else (
            f"~{estimates[name]:,}" if estimates.get(name) else "N/A")
        table.add_row(Text(name), shown(done, ",d"), target, volume(size),
                      "Committed" if committed else "Copied" if name in data.get("snapshot_tables_copied", [])
                      else "Copying" if done else "Pending")
    blocks.extend([Text(f"Snapshot {percent}  |  Copied {shown(count, ',d')}  |  "
                        f"Committed {shown(count if committed else None, ',d')}  |  "
                        f"Total {'~' if total and not committed else ''}{shown(total, ',d')}  |  "
                        f"{volume(sum(byte_counts.values()) if byte_counts else 0 if byte_counts == {} else None)}"),
                   progress])
    blocks.append(Text(f"Snapshot current {shown(current, ',.0f', ' rows/s')}  |  "
                       f"Average {shown(average, ',.0f', ' rows/s')}  |  "
                       f"Elapsed {shown(max(0, end - started) if started else None, '.1f', ' s')}  |  "
                       f"Estimated remaining {shown(eta, '.1f', ' s')}"))
    ops = data.get("cdc_observed_operations") if data.get("cdc_operations_complete") else None
    blocks.append(Text(f"CDC captured row events N/A  |  Kafka records since anchor {shown(data.get('cdc_captured_records'), ',d')}  |  "
                       f"Applied row events {shown(data.get('cdc_events'), ',d')}"))
    blocks.append(Text(f"Inserts {shown(ops.get('c', 0) if ops is not None else None, ',d')}  |  "
                       f"Updates {shown(ops.get('u', 0) if ops is not None else None, ',d')}  |  "
                       f"Deletes {shown(ops.get('d', 0) if ops is not None else None, ',d')}  |  "
                       f"Last row lag {shown(data.get('cdc_last_row_lag_ms'), ',d', ' ms')}  |  "
                       f"Pending Kafka records {shown(data.get('cdc_lag_records'), ',d')}"))
    blocks.append(Text(f"Failed records N/A  |  Retries {shown(data.get('retries'), ',d')}  |  "
                       f"Errors {shown(data.get('errors'), ',d')}  |  "
                       f"Writer interruption {shown(data.get('interruption_seconds'), '.3f', ' s')}"))
    if rows or estimates:
        blocks.append(table)
    return Panel(Group(*blocks), border_style="cyan", title="Migrato live monitor")


@contextmanager
def live_monitor(console, read, *, enabled=True, interval=0.4):
    if not enabled or not console.is_terminal:
        yield
        return

    stopped = Event()
    with Live(Text("Waiting for migration telemetry…"), console=console, auto_refresh=False,
              redirect_stdout=False, redirect_stderr=False, transient=True) as live:
        def refresh():
            while not stopped.is_set():
                try:
                    live.update(read(), refresh=True)
                except Exception:
                    # Read errors are observational only. The next sample can recover.
                    pass
                stopped.wait(interval)

        thread = Thread(target=refresh, name="migrato-monitor", daemon=True)
        thread.start()
        try:
            yield
        finally:
            stopped.set()
            thread.join()
