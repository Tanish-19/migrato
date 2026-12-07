from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import ExitStack, contextmanager
from sys import getsizeof
from time import monotonic

from .config import Unsafe
from .db import mq, relation, read_lock, select, mysql
from .schema import names
from .target import install_checkpoint
from .values import convert, source_columns


def source_identity(source):
    row = select(source, """
        SELECT @@server_uuid AS uuid, @@log_bin AS logging, @@binlog_format AS format,
               @@binlog_row_image AS image, @@gtid_mode AS gtid,
               @@binlog_row_value_options AS row_options,
               @@binlog_order_commits AS ordered, @@auto_increment_increment AS increment,
               @@auto_increment_offset AS increment_offset
        """)[0]
    if not row["logging"] or row["format"] != "ROW" or row["image"] != "FULL" or row["row_options"]:
        raise Unsafe("The MySQL source needs ROW/FULL binlogging without partial JSON images")
    if row["gtid"] != "ON":
        raise Unsafe("MySQL GTID mode must be ON for stable transaction identities")
    if not row["ordered"] or (row["increment"], row["increment_offset"]) != (1, 1):
        raise Unsafe("Require binlog commit ordering and unit MySQL auto-increment settings")
    return row["uuid"]


def binlog_position(source):
    row = select(source, "SHOW BINARY LOG STATUS")[0]
    if row["Binlog_Do_DB"] or row["Binlog_Ignore_DB"]:
        raise Unsafe("Source-level binlog database filters are unsupported")
    return row["File"], row["Position"]


def read_batch(cursor, table, count, byte_limit):
    rows, size = [], 0
    for _ in range(count):
        row = cursor.fetchone()
        if row is None:
            break
        converted = tuple(convert(col, value) for col, value in zip(table.columns, row, strict=True))
        row_size = getsizeof(converted) + sum(map(getsizeof, converted))
        if row_size > byte_limit:
            raise Unsafe(f"One row in {table.name} exceeds snapshot_batch_bytes")
        rows.append(converted)
        size += row_size
        if size >= byte_limit:
            break
    return rows


@contextmanager
def snapshot_reader(cfg):
    with ThreadPoolExecutor(max_workers=1) as pool:
        conn = pool.submit(mysql, cfg).result()
        try:
            yield pool, conn
        finally:
            pool.submit(conn.close).result()


def open_scan(conn, table):
    cur = conn.cursor(buffered=False)
    cur.execute(f"SELECT {source_columns(table)} FROM {mq(table.name)}")
    return cur


def copy_tables(pg, readers, tables, state, cfg, started):
    rows = {table.name: 0 for table in tables}
    pending_tables = iter(tables)

    def start(pool, conn, table):
        cursor = pool.submit(open_scan, conn, table).result()
        future = pool.submit(read_batch, cursor, table, cfg.batch_size, cfg.snapshot_batch_bytes)
        return pool, conn, table, cursor, future

    # Reader sessions are confined to separate threads and prefetch one batch
    # each. A single PostgreSQL transaction owns all COPY operations.
    active = [start(pool, conn, table) for (pool, conn), table in zip(readers, pending_tables)]
    while active:
        pool, conn, table, cursor, future = active.pop(0)
        query = f"COPY {relation(cfg.target_schema, table.name)} ({names(c.name for c in table.columns)}) FROM STDIN"
        with pg.cursor() as output, output.copy(query) as copy:
            while batch := future.result():
                state.check()
                future = pool.submit(read_batch, cursor, table, cfg.batch_size, cfg.snapshot_batch_bytes)
                for row in batch:
                    copy.write_row(row)
                rows[table.name] += len(batch)
                elapsed = max(monotonic() - started, 0.001)
                state.update(tables=rows, rows=sum(rows.values()), snapshot_seconds=elapsed,
                             rows_per_second=sum(rows.values()) / elapsed)
        pool.submit(cursor.close).result()
        if next_table := next(pending_tables, None):
            active.append(start(pool, conn, next_table))
    return rows


def snapshot(cfg, pg, state, plan, source_uuid, stream_id, offset):
    plan.require_supported()
    started = monotonic()
    state.update(phase="snapshot", tables={}, rows=0,
                 estimates={name: table.estimates for name, table in plan.tables.items()})
    with ExitStack() as stack:
        control = stack.enter_context(mysql(cfg))
        readers = [stack.enter_context(snapshot_reader(cfg)) for _ in range(min(len(plan.tables), cfg.workers))]
        if source_identity(control) != source_uuid:
            raise Unsafe("MySQL source identity changed before snapshot")
        lock_requested = monotonic()
        with read_lock(control):
            lock_acquired = monotonic()
            views = [pool.submit(conn.start_transaction, consistent_snapshot=True,
                                 isolation_level="REPEATABLE READ", readonly=True) for pool, conn in readers]
            wait(views)
            for view in views:
                view.result()
            boundary = binlog_position(control)
        lock_released = monotonic()
        boundary_timing = {"acquisition_seconds": lock_acquired - lock_requested,
                           "held_and_release_seconds": lock_released - lock_acquired,
                           "request_to_release_seconds": lock_released - lock_requested,
                           "requested_monotonic": lock_requested, "released_monotonic": lock_released}
        state.update(snapshot_boundary_timing=boundary_timing)
        state.check()
        with pg.transaction():
            for sql in plan.ddl:
                pg.execute(sql)
            rows = copy_tables(pg, readers, list(plan.tables.values()), state, cfg, started)
            state.update(phase="constraints")
            for sql in plan.after_copy:
                state.check()
                pg.execute(sql)
            state.check()
            stats = {"rows": rows, "seconds": monotonic() - started, "boundary": boundary,
                     "boundary_timing": boundary_timing}
            install_checkpoint(pg, cfg, source_uuid, stream_id, plan, boundary, offset, stats)
    state.update(phase="live", snapshot=stats, tables=rows)
