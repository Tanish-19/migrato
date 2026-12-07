from hashlib import sha256
import json
from time import monotonic

from .config import Unsafe
from .db import execute, mq, pq, relation, select
from .values import canonical, convert, source_columns


def pg_columns(table):
    return ", ".join(pq(c.name) + ("::text" if c.mysql == "json" else "") for c in table.columns)


def compare_rows(table, left, right, discrepancies, limit, deadline):
    positions = [next(i for i, c in enumerate(table.columns) if c.name == key) for key in table.pk]

    def key(row):
        return tuple(row[i] for i in positions)

    def normalize(row):
        return [canonical(col, value) for col, value in zip(table.columns, row, strict=True)]

    def observe(row, side):
        h, count = summaries[side]
        tree = normalize(row)
        h.update(json.dumps(tree, ensure_ascii=True, separators=(",", ":")).encode() + b"\n")
        summaries[side] = h, count + 1
        return tree

    def record(detail):
        if len(discrepancies) < limit:
            discrepancies.append({"table": table.name, **detail})

    summaries = [(sha256(), 0), (sha256(), 0)]
    a, b = next(left, None), next(right, None)
    missing = extra = different = 0
    while a is not None or b is not None:
        if monotonic() >= deadline:
            raise Unsafe("Verification exceeded its configured deadline")
        if b is None or (a is not None and key(a) < key(b)):
            values = observe(a, 0)
            record({"type": "missing", "key": [values[i] for i in positions]})
            missing += 1
            a = next(left, None)
        elif a is None or key(b) < key(a):
            values = observe(b, 1)
            record({"type": "extra", "key": [values[i] for i in positions]})
            extra += 1
            b = next(right, None)
        else:
            av, bv = observe(a, 0), observe(b, 1)
            changes = {col.name: {"source": av[i], "target": bv[i]}
                       for i, col in enumerate(table.columns) if av[i] != bv[i]}
            if changes:
                different += 1
                record({"type": "changed", "key": [av[i] for i in positions], "columns": changes})
            a, b = next(left, None), next(right, None)
    return {
        "source_rows": summaries[0][1], "target_rows": summaries[1][1],
        "source_sha256": summaries[0][0].hexdigest(), "target_sha256": summaries[1][0].hexdigest(),
        "missing": missing, "extra": extra, "changed": different,
    }


def verify_tables(cfg, source, pg, plan, progress=None):
    started = monotonic()
    deadline = started + cfg.verification["timeout_seconds"]
    discrepancies, summaries = [], {}
    for i, table in enumerate(plan.tables.values()):
        source_order = ", ".join(map(mq, table.pk))
        target_order = ", ".join(map(pq, table.pk))
        # On error, closing an unbuffered MySQL cursor with unread results would
        # mask the original exception. The enclosing fence owns the connection.
        left = source.cursor(buffered=False)
        left.execute(f"SELECT {source_columns(table)} FROM {mq(table.name)} ORDER BY {source_order}")
        with pg.cursor(name=f"migrato_verify_{i}") as right:
            right.itersize = cfg.batch_size
            right.execute(f"SELECT {pg_columns(table)} FROM {relation(plan.schema, table.name)} ORDER BY {target_order}")
            converted = (tuple(convert(col, value) for col, value in zip(table.columns, row, strict=True))
                         for row in left)
            summaries[table.name] = compare_rows(table, converted, iter(right), discrepancies,
                                                  cfg.verification["max_discrepancies"], deadline)
        left.close()
        if progress:
            progress(i + 1, len(plan.tables))
    constraints, constraints_ok = foreign_keys(pg, plan)
    return {
        "consistent": constraints_ok and all(not (v["missing"] or v["extra"] or v["changed"])
                                              for v in summaries.values()),
        "tables": summaries, "discrepancies": discrepancies,
        "foreign_keys": constraints,
        "seconds": monotonic() - started,
    }


def foreign_keys(pg, plan):
    constraints = pg.execute("""
        SELECT count(*), count(*) FILTER (WHERE convalidated)
          FROM pg_constraint c JOIN pg_class t ON c.conrelid=t.oid
          JOIN pg_namespace n ON t.relnamespace=n.oid
          WHERE n.nspname=%s AND c.contype='f'
        """, (plan.schema,)).fetchone()
    expected = sum(" FOREIGN KEY " in stmt for stmt in plan.after_copy)
    constraints_ok = constraints == (expected, expected)
    return {"expected": expected, "present": constraints[0], "validated": constraints[1]}, constraints_ok


def sequences(source, pg, plan, synchronize):
    from psycopg import sql

    execute(source, "SET SESSION information_schema_stats_expiry = 0")
    next_ids = {row["TABLE_NAME"]: row["AUTO_INCREMENT"] for row in select(source, """
        SELECT TABLE_NAME, AUTO_INCREMENT FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE()
        """)}
    results = []
    for table in plan.tables.values():
        for column in table.columns:
            if not column.identity:
                continue
            qualified = relation(plan.schema, table.name)
            seq = pg.execute("""
                SELECT n.nspname,c.relname,s.seqmax
                FROM pg_class c JOIN pg_namespace n ON c.relnamespace=n.oid
                JOIN pg_sequence s ON s.seqrelid=c.oid
                WHERE c.oid=pg_get_serial_sequence(%s,%s)::regclass
                """, (qualified, column.name)).fetchone()
            if seq is None:
                raise Unsafe(f"Missing identity sequence for {table.name}.{column.name}")
            schema, name, max_value = seq
            maximum = pg.execute(f"SELECT max({pq(column.name)}) FROM {qualified}").fetchone()[0]
            last, called = pg.execute(sql.SQL("SELECT last_value,is_called FROM {}").format(
                sql.Identifier(schema, name))).fetchone()
            current = last + int(called)
            minimum = max(1, (maximum or 0) + 1, next_ids[table.name] or 1)
            if synchronize:
                desired = max(current, minimum)
                if desired > max_value:
                    raise Unsafe(f"Identity sequence exhausted for {table.name}.{column.name}")
                # RESTART, unlike setval(), is transactional.
                pg.execute(sql.SQL("ALTER SEQUENCE {} RESTART WITH {}").format(
                    sql.Identifier(schema, name), sql.Literal(desired)))
                current = desired
            results.append({"table": table.name, "column": column.name, "next": current,
                            "minimum": minimum, "ready": minimum <= current <= max_value})
    return results
