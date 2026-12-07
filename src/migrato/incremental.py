"""Durable verification generations and changed primary keys."""
from collections import defaultdict
from hashlib import sha256
import json
from time import monotonic
from uuid import uuid4

from psycopg.types.json import Jsonb

from .db import mq, pq, relation
from .values import canonical, convert, source_columns
from .verify import compare_rows, foreign_keys, pg_columns


class UntrustedVerification(ValueError):
    pass


def digest(value):
    return sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def binding(saved):
    return digest([saved[key] for key in ("id", "source_uuid", "stream_id", "target_schema", "plan")])


def open_views(source, pg):
    source.start_transaction(consistent_snapshot=True, isolation_level="REPEATABLE READ", readonly=True)
    pg.execute("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
    pg.execute("SELECT pg_current_snapshot()")


def begin(pg, cfg, saved, boundary):
    generation = uuid4().hex
    identity = binding(saved)
    baseline = saved["applied"]
    pg.execute("INSERT INTO _migrato.verification VALUES (%s,%s,%s,%s,%s,%s,NULL,NULL)",
               (cfg.name, generation, Jsonb(boundary), baseline, identity,
                digest([generation, boundary, baseline, identity])))
    return generation


def finish(pg, cfg, generation, report):
    result = pg.execute("""
        UPDATE _migrato.verification SET report=%s,report_hash=%s
        WHERE run=%s AND generation=%s
          AND EXISTS (SELECT 1 FROM _migrato.runs WHERE id=%s AND phase='live')
        """, (Jsonb(report), digest([generation, report]), cfg.name, generation, cfg.name))
    if result.rowcount != 1:
        raise UntrustedVerification("Verification generation was replaced or migration completed")


def changed_keys(table, event):
    return [[table.name, [image[key] for key in table.pk]]
            for side in ("before", "after") if (image := event[side]) is not None]


def record_changes(pg, cfg, applied_end, events, keys):
    pg.execute("""
        INSERT INTO _migrato.changed_keys
        SELECT generation,%s,%s,%s,%s FROM _migrato.verification WHERE run=%s
        """, (applied_end, events, Jsonb(keys), digest([applied_end, events, keys]), cfg.name))


def load_keys(pg, cfg, saved, plan):
    generation = pg.execute("""
        SELECT generation,boundary,applied,binding,proof,report,report_hash
        FROM _migrato.verification WHERE run=%s
        """, (cfg.name,)).fetchone()
    if not generation:
        raise UntrustedVerification("No online verification generation")
    gid, boundary, baseline, identity, proof, report, report_hash = generation
    if (not isinstance(report, dict) or report.get("consistent") is not True
            or report.get("boundary") != boundary or report_hash != digest([gid, report])
            or proof != digest([gid, boundary, baseline, identity]) or identity != binding(saved)
            or not isinstance(boundary, dict)
            or not isinstance(boundary.get("offset"), int)
            or not 0 <= boundary["offset"] <= saved["next_offset"]
            or not 0 <= baseline <= saved["applied"]):
        raise UntrustedVerification("Online verification is incomplete, inconsistent or stale")
    # Bound both memory and the amount of work allowed inside the final fence.
    if saved["applied"] - baseline > 20000:
        raise UntrustedVerification("Too many changes for incremental verification")
    keys = defaultdict(set)
    columns = {name: {c.name: c for c in table.columns} for name, table in plan.tables.items()}
    for end, count, payload, checksum in pg.execute("""
        SELECT applied_end,events,keys,checksum FROM _migrato.changed_keys
        WHERE generation=%s ORDER BY applied_end
        """, (gid,)):
        if (end != baseline + count or not isinstance(payload, list)
                or not count <= len(payload) <= 2 * count or digest([end, count, payload]) != checksum):
            raise UntrustedVerification("Changed-key journal failed its continuity check")
        baseline = end
        for name, values in payload:
            if name not in plan.tables or len(values) != len(plan.tables[name].pk):
                raise UntrustedVerification("Changed key does not match the verified schema")
            keys[name].add(tuple(convert(columns[name][key], value, cdc=True)
                                 for key, value in zip(plan.tables[name].pk, values, strict=True)))
    if baseline != saved["applied"]:
        raise UntrustedVerification("Changed-key journal does not cover the final checkpoint")
    return boundary, keys


def compare_changed(cfg, source, pg, plan, saved):
    started = monotonic()
    baseline, keys = load_keys(pg, cfg, saved, plan)
    deadline = started + cfg.verification["timeout_seconds"]
    differences, tables = [], {}
    for name, values in keys.items():
        table = plan.tables[name]
        ordered = sorted(values)
        counts = dict.fromkeys(("missing", "extra", "changed"), 0)
        for start in range(0, len(ordered), min(cfg.batch_size, 250)):
            batch = ordered[start:start + min(cfg.batch_size, 250)]
            params = [value for key in batch for value in key]
            placeholders = ",".join(["(" + ",".join(["%s"] * len(table.pk)) + ")"] * len(batch))
            def query(columns, table_name, quote):
                pk = ",".join(map(quote, table.pk))
                return f"SELECT {columns} FROM {table_name} WHERE ({pk}) IN ({placeholders}) ORDER BY {pk}"

            with source.cursor(buffered=True) as cursor:
                cursor.execute(query(source_columns(table), mq(name), mq), params)
                left = [tuple(convert(c, value) for c, value in zip(table.columns, row, strict=True))
                        for row in cursor]
            right = pg.execute(query(pg_columns(table), relation(plan.schema, name), pq), params)
            summary = compare_rows(table, iter(left), iter(right), differences,
                                   cfg.verification["max_discrepancies"], deadline)
            for key in counts:
                counts[key] += summary[key]
        tables[name] = {**counts, "keys_checked": len(ordered)}
    constraints, valid = foreign_keys(pg, plan)
    return {"consistent": valid and all(not any(t[k] for k in ("missing", "extra", "changed"))
                                       for t in tables.values()),
            "mode": "incremental", "online_boundary": baseline, "changed_keys": sum(map(len, keys.values())),
            "tables": tables, "foreign_keys": constraints, "discrepancies": differences,
            "seconds": monotonic() - started}
