from contextlib import closing, contextmanager
import fcntl
import json
import sqlite3
import time

from .config import Unsafe


class Paused(Exception):
    pass


class State:
    def __init__(self, cfg):
        self.dir = cfg.state
        self.dir.mkdir(mode=0o700, exist_ok=True, parents=True)
        self.file = self.dir / "state.sqlite"
        with self.db() as db:
            db.execute("CREATE TABLE IF NOT EXISTS state (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
            db.execute("CREATE TABLE IF NOT EXISTS failures (time REAL, phase TEXT, message TEXT)")

    @contextmanager
    def db(self):
        with closing(sqlite3.connect(self.file, timeout=10)) as db, db:
            yield db

    def update(self, **values):
        with self.db() as db:
            db.executemany("INSERT INTO state VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                           [(key, json.dumps(value)) for key, value in values.items()])

    def read(self):
        with self.db() as db:
            return {key: json.loads(value) for key, value in db.execute("SELECT key,value FROM state")}

    def check(self):
        with self.db() as db:
            row = db.execute("SELECT value FROM state WHERE key='pause_requested'").fetchone()
        if row and json.loads(row[0]):
            raise Paused()

    def fail(self, phase, message):
        with self.db() as db:
            db.execute("INSERT INTO failures VALUES (?,?,?)", (time.time(), phase, message))
            db.execute("INSERT INTO state VALUES ('errors','1') ON CONFLICT(key) "
                       "DO UPDATE SET value=CAST(value AS integer)+1")

    def failures(self, limit=50):
        with self.db() as db:
            return list(db.execute("SELECT time,phase,message FROM failures ORDER BY time DESC LIMIT ?", (limit,)))

    @contextmanager
    def lease(self, timeout=0):
        deadline = time.monotonic() + timeout
        with (self.dir / "worker.lock").open("a") as handle:
            while True:
                try:
                    fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise Unsafe("Another Migrato operation holds the workspace lease") from None
                    time.sleep(0.2)
            yield
