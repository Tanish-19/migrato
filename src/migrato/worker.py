import logging
import signal
import subprocess
import sys
import time

from .config import Unsafe
from .redact import SafeFormatter, redact
from .db import mysql, postgres
from .replay import replay
from .schema import Plan, inspect, target_info
from .snapshot import snapshot, source_identity
from .state import Paused, State
from .stream import Unavailable, anchor, provision
from .target import checkpoint, lease, setup

LOG = logging.getLogger("migrato")


def prepared(cfg, pg, source, saved, state=None):
    plan = Plan.restore(saved["plan"]) if saved else inspect(cfg, source)
    if state and not saved:
        state.observe(schema_plan={"tables": list(plan.tables), "ddl_statements": len(plan.ddl),
                                   "constraint_statements": len(plan.after_copy), "issues": len(plan.issues)})
    plan.require_supported()
    if not saved and target_info(cfg, pg)["schema_exists"]:
        raise Unsafe("Target schema already exists. Select a dedicated unused schema")
    identity = source_identity(source)
    if saved and identity != saved["source_uuid"]:
        raise Unsafe("MySQL source identity differs from the checkpoint")
    stream_id = provision(cfg, plan.tables, source, existing=saved is not None)
    if saved and stream_id != saved["stream_id"]:
        raise Unsafe("Kafka topic identity differs from the checkpoint")
    return plan, identity, stream_id


def one_attempt(cfg, state):
    with postgres(cfg) as pg:
        setup(pg)
        with lease(pg, cfg):
            saved = checkpoint(pg, cfg)
            if saved and saved["phase"] == "complete":
                state.update(phase="complete", verification=saved["report"],
                             interruption_seconds=saved["interruption"], finished_at=saved["completed_at"].timestamp())
                return
            with mysql(cfg) as source:
                plan, identity, stream_id = prepared(cfg, pg, source, saved, state)
                if not saved:
                    state.update(phase="capture")
                    offset = anchor(cfg, source, state)
                    state.observe(capture_ready=True)
            if not saved:
                snapshot(cfg, pg, state, plan, identity, stream_id, offset)
                saved = checkpoint(pg, cfg)
            state.update(phase="live", snapshot=saved["snapshot"], tables=saved["snapshot"]["rows"],
                         cdc_events=saved["applied"], cdc_offset=saved["next_offset"], last_error=None)
            replay(cfg, pg, plan, saved, state)


def run(cfg, state):
    from confluent_kafka import KafkaException
    from mysql.connector import Error as MySQLError
    from psycopg import OperationalError

    def terminate(_signal, _frame):
        raise Paused()

    old = signal.signal(signal.SIGTERM, terminate)
    try:
        attempt = 0
        while True:
            state.check()
            try:
                return one_attempt(cfg, state)
            except (Unavailable, KafkaException, MySQLError, OperationalError) as exc:
                if state.read().get("phase") == "live":
                    offset = state.read().get("cdc_offset")
                    if offset != state.read().get("retry_offset"):
                        attempt = 0
                    state.update(retry_offset=offset)
                attempt += 1
                message = redact(exc, cfg)
                phase = state.read().get("phase", "starting")
                state.fail(phase, message)
                state.update(phase="retrying", retries=state.read().get("retries", 0) + 1, last_error=message)
                LOG.warning("Attempt %d failed during %s: %s", attempt, phase, message)
                if attempt >= cfg.retry["attempts"]:
                    state.update(phase="failed", finished_at=time.time())
                    return
                delay = min(cfg.retry["initial_delay"] * 2 ** (attempt - 1), cfg.retry["max_delay"])
                until = time.monotonic() + delay
                while time.monotonic() < until:
                    state.check()
                    time.sleep(0.2)
    except Paused:
        state.update(phase="paused")
    except Exception as exc:
        phase = state.read().get("phase", "starting")
        message = redact(exc, cfg)
        state.fail(phase, message)
        state.update(phase="failed", last_error=message, finished_at=time.time())
        LOG.exception("Migration stopped")
    finally:
        signal.signal(signal.SIGTERM, old)


def launch(cfg, foreground=False):
    state = State(cfg)
    with state.lease():
        previous = state.read()
        if previous.get("phase") == "complete":
            raise Unsafe("Migration already completed")
        pid = previous.get("pid")
        if running(pid) and previous.get("phase") == "starting":
            raise Unsafe("Worker is already starting")
        state.update(id=cfg.name, phase="starting", pause_requested=False,
                     started=previous.get("started", time.time()), last_error=None, finished_at=None,
                     launches=previous.get("launches", 0) + 1)
        if not foreground:
            with (state.dir / "worker.log").open("ab") as log:
                process = subprocess.Popen(
                    [sys.executable, "-m", "migrato", "--config", str(cfg.path), "_worker"],
                    stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True,
                    cwd=cfg.path.parent, env=cfg.worker_env(),
                )
            state.update(pid=process.pid)
            return process.pid
    entry(cfg)


def entry(cfg):
    import os

    state = State(cfg)
    with state.lease(timeout=10):
        if state.read().get("phase") == "complete":
            state.update(pid=None)
            return
        handler = logging.StreamHandler()
        handler.setFormatter(SafeFormatter(cfg))
        logging.basicConfig(level=cfg.logging["level"], handlers=[handler])
        state.update(pid=os.getpid())
        try:
            run(cfg, state)
        finally:
            state.update(pid=None)


def running(pid):
    if not pid:
        return False
    from psutil import NoSuchProcess, Process, STATUS_ZOMBIE

    try:
        process = Process(pid)
        return process.is_running() and process.status() != STATUS_ZOMBIE
    except NoSuchProcess:
        return False
