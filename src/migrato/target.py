from contextlib import contextmanager
import json

from .config import Unsafe


def setup(pg):
    pg.execute("SELECT pg_advisory_lock(72931841)")
    try:
        with pg.transaction():
            pg.execute("CREATE SCHEMA IF NOT EXISTS _migrato")
            pg.execute("""
                CREATE TABLE IF NOT EXISTS _migrato.runs (
                    id text PRIMARY KEY, target_schema text UNIQUE NOT NULL,
                    source_uuid text NOT NULL, stream_id text NOT NULL,
                    plan jsonb NOT NULL, file text NOT NULL, position bigint NOT NULL,
                    next_offset bigint NOT NULL, last_file text, last_position bigint,
                    applied bigint NOT NULL DEFAULT 0, phase text NOT NULL DEFAULT 'live',
                    snapshot jsonb NOT NULL, completed_at timestamptz, interruption double precision,
                    report jsonb, started_at timestamptz NOT NULL DEFAULT clock_timestamp()
                )
                """)
            pg.execute("""
                CREATE TABLE IF NOT EXISTS _migrato.routes (
                    run text PRIMARY KEY REFERENCES _migrato.runs(id),
                    activated_at timestamptz NOT NULL DEFAULT clock_timestamp()
                )
                """)
            pg.execute("""
                CREATE TABLE IF NOT EXISTS _migrato.transactions (
                    run text REFERENCES _migrato.runs(id), id text, event_count integer NOT NULL,
                    file text, position bigint, PRIMARY KEY(run,id)
                )
                """)
            pg.execute("""
                CREATE TABLE IF NOT EXISTS _migrato.events (
                    run text, tx text, ordinal integer, fingerprint text NOT NULL,
                    PRIMARY KEY(run,tx,ordinal),
                    FOREIGN KEY(run,tx) REFERENCES _migrato.transactions(run,id)
                )
                """)
            pg.execute("""
                CREATE TABLE IF NOT EXISTS _migrato.verification (
                    run text PRIMARY KEY REFERENCES _migrato.runs(id),
                    generation text NOT NULL UNIQUE, boundary jsonb NOT NULL,
                    applied bigint NOT NULL, binding text NOT NULL, proof text NOT NULL,
                    report jsonb, report_hash text
                )
                """)
            pg.execute("""
                CREATE TABLE IF NOT EXISTS _migrato.changed_keys (
                    generation text REFERENCES _migrato.verification(generation) ON DELETE CASCADE,
                    applied_end bigint NOT NULL, events integer NOT NULL CHECK (events > 0),
                    keys jsonb NOT NULL, checksum text NOT NULL,
                    PRIMARY KEY (generation, applied_end)
                )
                """)
    finally:
        pg.execute("SELECT pg_advisory_unlock(72931841)")


@contextmanager
def lease(pg, cfg):
    if not pg.execute("SELECT pg_try_advisory_lock(hashtextextended(%s, 721))",
                      (cfg.target_schema,)).fetchone()[0]:
        raise Unsafe("Another migration holds the target schema lease")
    try:
        yield
    finally:
        if not pg.closed and not pg.broken:
            pg.execute("SELECT pg_advisory_unlock(hashtextextended(%s, 721))", (cfg.target_schema,))


def checkpoint(pg, cfg):
    from psycopg.rows import dict_row

    with pg.cursor(row_factory=dict_row) as cur:
        cur.execute("SELECT * FROM _migrato.runs WHERE id=%s", (cfg.name,))
        row = cur.fetchone()
    if row and row["target_schema"] != cfg.target_schema:
        raise Unsafe("Namespace is already bound to another target schema")
    return row


def route(pg, cfg):
    if not pg.execute("SELECT to_regclass('_migrato.routes')").fetchone()[0]:
        return "mysql"
    row = pg.execute("""
        SELECT target_schema FROM _migrato.routes JOIN _migrato.runs ON run=id WHERE id=%s
        """, (cfg.name,)).fetchone()
    if row and row[0] != cfg.target_schema:
        raise Unsafe("Demonstration route is bound to a different schema")
    return "postgres" if row else "mysql"


def install_checkpoint(pg, cfg, source_uuid, stream_id, plan, boundary, offset, stats):
    pg.execute("""
        INSERT INTO _migrato.runs (id,target_schema,source_uuid,stream_id,plan,file,position,next_offset,snapshot)
        VALUES (%s,%s,%s,%s,%s::jsonb,%s,%s,%s,%s::jsonb)
        """, (cfg.name, plan.schema, source_uuid, stream_id, json.dumps(plan.json()),
              *boundary, offset, json.dumps(stats)))
