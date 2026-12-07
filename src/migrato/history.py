from contextlib import closing
from dataclasses import dataclass
import json
import os
from pathlib import Path
import platform
import sqlite3
import time
from uuid import uuid4

from .config import project_root, Unsafe
from .redact import redact


def environment(cfg):
    return {"platform": platform.platform(), "python": platform.python_version(),
            "logical_cpus": os.cpu_count(), "snapshot_workers": cfg.workers,
            "snapshot_batch_rows": cfg.batch_size}


def endpoints(cfg):
    return {
        side: {"engine": engine,
               **{key: redact(settings[key], cfg) if isinstance(settings[key], str) else settings[key]
                  for key in ("host", "port", "database")}}
        for side, engine, settings in (("source", "MySQL", cfg.source), ("target", "PostgreSQL", cfg.target))
    } | {"target_schema": redact(cfg.target_schema, cfg)}


@dataclass(frozen=True)
class Run:
    id: str
    state_file: Path
    metadata: dict
    registered_at: float

    def read(self):
        uri = self.state_file.resolve().as_uri() + "?mode=ro"
        try:
            with closing(sqlite3.connect(uri, uri=True, timeout=0.2)) as db:
                db.execute("BEGIN")
                values = {key: json.loads(value) for key, value in db.execute("SELECT key,value FROM state")}
                failures = list(db.execute(
                    "SELECT time,phase FROM failures ORDER BY time DESC LIMIT 100"))
        except sqlite3.OperationalError:
            if self.state_file.exists():
                raise
            return {}, []
        identity = values.get("id")
        if identity and identity != self.metadata["namespace"]:
            return {}, []
        return values, failures


class History:
    def __init__(self, directory):
        root = project_root(directory) or directory
        self.file = root / ".migrato" / "history.sqlite"

    def register(self, cfg, *, kind="manual", mode=None):
        self.file.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        path = str((cfg.state / "state.sqlite").resolve())
        metadata = {"namespace": cfg.name, "kind": kind, "mode": mode,
                    "databases": endpoints(cfg), "environment": environment(cfg)}
        with closing(sqlite3.connect(self.file, timeout=2)) as db, db:
            db.execute("""CREATE TABLE IF NOT EXISTS runs (
                id TEXT PRIMARY KEY, state_file TEXT NOT NULL, namespace TEXT NOT NULL,
                metadata TEXT NOT NULL, registered_at REAL NOT NULL, UNIQUE (state_file, namespace))""")
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT id,state_file,metadata,registered_at FROM runs WHERE state_file=? AND namespace=?",
                (path, cfg.name)).fetchone()
            if row:
                return self._run(row)
            run_id = cfg.name
            if db.execute("SELECT 1 FROM runs WHERE id=?", (run_id,)).fetchone():
                run_id += "-" + uuid4().hex[:10]
            registered = time.time()
            db.execute("INSERT INTO runs VALUES (?,?,?,?,?)",
                       (run_id, path, cfg.name, json.dumps(metadata), registered))
        return Run(run_id, Path(path), metadata, registered)

    @staticmethod
    def _run(row):
        return Run(row[0], Path(row[1]), json.loads(row[2]), row[3])

    def runs(self):
        if not self.file.is_file():
            return []
        with closing(sqlite3.connect(self.file.resolve().as_uri() + "?mode=ro", uri=True, timeout=2)) as db:
            return [self._run(row) for row in db.execute(
                "SELECT id,state_file,metadata,registered_at FROM runs ORDER BY registered_at DESC, rowid DESC")]

    def select(self, run_id=None):
        for run in self.runs():
            if run_id is None or run.id == run_id:
                return run
        if run_id:
            raise Unsafe(f"No recorded migration with run ID {run_id}")
        return None
