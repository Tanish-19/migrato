from collections import Counter
from contextlib import contextmanager
import time

from .config import MARKER, Unsafe
from .db import pq, relation
from .schema import names
from .incremental import changed_keys, record_changes
from .stream import Framer, Unavailable, coordinate, fingerprint, is_marker, location, messages, reader, require_healthy
from .values import convert


def apply_event(pg, table, event, schema):
    where = " AND ".join(f"{pq(name)}=%s" for name in table.pk)
    qualified = relation(schema, table.name)
    columns = {col.name: col for col in table.columns}
    operation = event["op"]

    def values(image, selected):
        return [convert(columns[name], image[name], cdc=True) for name in selected]

    if operation == "c":
        placeholders = ", ".join("%s::jsonb" if col.mysql == "json" else "%s" for col in table.columns)
        sql = f"INSERT INTO {qualified} ({names(columns)}) VALUES ({placeholders})"
        params = values(event["after"], columns)
    elif operation == "d":
        sql = f"DELETE FROM {qualified} WHERE {where}"
        params = values(event["before"], table.pk)
    else:
        assignments = ", ".join(f"{pq(col.name)}=%s" + ("::jsonb" if col.mysql == "json" else "")
                                for col in table.columns)
        sql = f"UPDATE {qualified} SET {assignments} WHERE {where}"
        params = values(event["after"], columns) + values(event["before"], table.pk)
    if pg.execute(sql, params).rowcount != 1:
        raise Unsafe(f"{operation} in {table.name} did not affect exactly one target row")


def known_record(pg, cfg, record):
    if record.get("status") in {"BEGIN", "END"}:
        row = pg.execute("SELECT event_count FROM _migrato.transactions WHERE run=%s AND id=%s",
                         (cfg.name, record["id"])).fetchone()
        if row and record["status"] == "END":
            # Debezium can re-emit an empty BEGIN/END frame when it resumes
            # from within this already committed GTID. Verify every replayed
            # row independently against the durable fingerprint ledger.
            if int(record["event_count"]) not in {0, row[0]}:
                raise Unsafe("Stored transaction size differs from replayed END")
        return row is not None
    if not record.get("transaction"):
        return False
    tx = record["transaction"]
    ordinal = int(tx["total_order"])
    row = pg.execute("""
        SELECT e.fingerprint FROM _migrato.transactions t
        LEFT JOIN _migrato.events e ON (e.run,e.tx,e.ordinal)=(t.run,t.id,%s)
        WHERE t.run=%s AND t.id=%s
        """, (ordinal, cfg.name, tx["id"])).fetchone()
    if row and row[0] != fingerprint(record):
        raise Unsafe("Stored event identity differs from replayed event")
    return row is not None


def apply_transaction(pg, cfg, plan, tx, boundary, watermark, applied, track_changes=False):
    events = tx.events
    locations = [location(event) for event in events]
    if locations and (any(point[0] != boundary[0] for point in locations) or locations != sorted(locations)):
        raise Unsafe("CDC binlog lineage changed or events are out of source order")
    use = bool(locations and locations[0] >= boundary)
    if locations and locations[0] < boundary <= locations[-1]:
        raise Unsafe("A source transaction crossed the snapshot boundary")
    if use and watermark and locations[0] <= watermark:
        raise Unsafe("Unseen source transaction precedes the last committed CDC transaction")
    last = events[-1]["source"] if events else {}
    changes = 0
    keys = []
    with pg.transaction():
        pg.execute("INSERT INTO _migrato.transactions VALUES (%s,%s,%s,%s,%s)",
                   (cfg.name, tx.id, len(events), last.get("file"), last.get("pos")))
        with pg.cursor() as cur:
            cur.executemany("INSERT INTO _migrato.events VALUES (%s,%s,%s,%s)",
                            [(cfg.name, tx.id, i, fingerprint(e)) for i, e in enumerate(events, 1)])
        if use:
            for event in events:
                source = event["source"]
                if source["db"] != cfg.source["database"]:
                    raise Unsafe("CDC record belongs to another database")
                if source["table"] != MARKER:
                    if source["table"] not in plan.tables:
                        raise Unsafe(f"Unexpected CDC table {source['table']}")
                    apply_event(pg, plan.tables[source["table"]], event, plan.schema)
                    changes += 1
                    if track_changes:
                        keys.extend(changed_keys(plan.tables[source["table"]], event))
            watermark = locations[-1]
        if keys:
            record_changes(pg, cfg, applied + changes, changes, keys)
        if use:
            pg.execute("""
                UPDATE _migrato.runs SET next_offset=%s,applied=applied+%s,
                       last_file=%s,last_position=%s WHERE id=%s
                """, (tx.next_offset, changes, last["file"], last["pos"], cfg.name))
        else:
            pg.execute("UPDATE _migrato.runs SET next_offset=%s WHERE id=%s",
                       (tx.next_offset, cfg.name))
    return watermark, applied + changes


class ReplayStats:
    def __init__(self, previous, applied):
        self.applied = applied
        self.operations = Counter(previous.get("cdc_observed_operations", {}))
        self.complete = sum(self.operations.values()) == applied
        if sum(self.operations.values()) > applied:
            self.operations.clear()
        self.last_row_lag = previous.get("cdc_last_row_lag_ms")
        self.capture_start = previous.get("cdc_capture_start_offset")

    def committed(self, events, applied):
        if applied == self.applied:
            return
        self.applied = applied
        last_source = None
        for event in events:
            if event["source"]["table"] != MARKER:
                self.operations[event["op"]] += 1
                last_source = event["source"]
        if last_source and isinstance(last_source.get("ts_ms"), (int, float)):
            self.last_row_lag = max(0, int(time.time() * 1000) - int(last_source["ts_ms"]))

    def captured_records(self, high):
        return high - self.capture_start if self.capture_start is not None and high >= self.capture_start else None

    def data(self):
        return {"cdc_observed_operations": dict(self.operations),
                "cdc_operations_complete": self.complete,
                "cdc_last_row_lag_ms": self.last_row_lag}


@contextmanager
def replay_stats(state, applied):
    stats = ReplayStats(state.read(), applied)
    try:
        yield stats
    finally:
        state.observe(cdc_events=stats.applied, **stats.data())


def replay(cfg, pg, plan, saved, state, stop_token=None):
    from confluent_kafka import KafkaException, TopicPartition

    partition = TopicPartition(cfg.stream, 0)
    boundary = coordinate(saved["file"], saved["position"])
    watermark = coordinate(saved["last_file"], saved["last_position"]) if saved["last_file"] else None
    started = time.monotonic()
    status_at = pause_check_at = 0
    applied = saved["applied"]
    framer = Framer(cfg.max_transaction_events, cfg.max_transaction_bytes)
    lag_ms = None
    generation = pg.execute("SELECT applied,generation FROM _migrato.verification WHERE run=%s",
                            (cfg.name,)).fetchone()
    marker_seen = None
    drain_apply_seconds = 0
    kafka_ack_seconds = 0
    with replay_stats(state, applied) as stats, reader(cfg, saved["next_offset"]) as (consumer, start):
        durable = acknowledged = start
        acknowledge_at = 0

        def acknowledge(offset):
            nonlocal kafka_ack_seconds
            started_at = time.monotonic()
            offsets = consumer.commit(offsets=[TopicPartition(cfg.stream, 0, offset)], asynchronous=False)
            kafka_ack_seconds += time.monotonic() - started_at
            for committed in offsets:
                if committed.error is not None:
                    raise KafkaException(committed.error)

        for value, offset in messages(consumer, start):
            now = time.monotonic()
            if stop_token is None and now >= pause_check_at:
                state.check()
                pause_check_at = now + 0.05
            elif stop_token is not None and now - started > cfg.verification["timeout_seconds"]:
                raise Unavailable("Timed out draining CDC to the cutover marker")
            if now >= status_at:
                require_healthy(cfg)
                high = consumer.get_watermark_offsets(partition, timeout=8)[1]
                pending_events = applied - generation[0] if generation else 0
                if stop_token is None:
                    pending_keys = None
                    if generation and pending_events <= 20000:
                        pending_keys = pg.execute("""
                            SELECT count(DISTINCT entry.value) FROM _migrato.changed_keys,
                            LATERAL jsonb_array_elements(keys) AS entry(value) WHERE generation=%s
                            """, (generation[1],)).fetchone()[0]
                    state.update(pending_changed_keys=pending_keys)
                state.update(cdc_events=applied, cdc_offset=durable, cdc_lag_records=high - durable,
                             cdc_captured_records=stats.captured_records(high),
                             cdc_lag_ms=lag_ms, pending_changed_events=applied - generation[0] if generation else 0,
                             cdc_events_per_second=(applied - saved["applied"]) / max(now - started, 0.01),
                             **stats.data())
                status_at = now + 3
            if value is None:
                if durable > acknowledged:
                    acknowledge(durable)
                    acknowledged = durable
                continue
            if stop_token and is_marker(value, stop_token):
                marker_seen = now
            hit = False
            record_id = value.get("id") if "status" in value else (value.get("transaction") or {}).get("id")
            if (framer.id is None or record_id != framer.id) and known_record(pg, cfg, value):
                if framer.id is not None or value.get("status") != "END":
                    continue
                pg.execute("UPDATE _migrato.runs SET next_offset=%s WHERE id=%s", (offset, cfg.name))
                durable = offset
            else:
                tx = framer.accept(value, offset)
                if tx is None:
                    continue
                apply_started = time.monotonic()
                watermark, applied = apply_transaction(pg, cfg, plan, tx, boundary, watermark, applied, generation is not None)
                drain_apply_seconds += time.monotonic() - apply_started
                stats.committed(tx.events, applied)
                durable = offset
                if tx.events:
                    lag_ms = max(0, int(time.time() * 1000) - int(tx.events[-1]["source"]["ts_ms"]))
                hit = stop_token is not None and any(is_marker(event, stop_token) for event in tx.events)
            if hit or now >= acknowledge_at:
                acknowledge(durable)
                acknowledged = durable
                acknowledge_at = now + 0.25
            if hit:
                high = consumer.get_watermark_offsets(partition, timeout=8)[1]
                state.update(cdc_events=applied, cdc_offset=durable, cdc_lag_records=high - durable,
                             cdc_captured_records=stats.captured_records(high),
                             cdc_lag_ms=lag_ms, pending_changed_events=applied - generation[0] if generation else 0,
                             cdc_events_per_second=(applied - saved["applied"]) /
                             max(time.monotonic() - started, 0.01), **stats.data())
                final = tx.events[-1]["source"]
                return {"offset": durable, "marker": stop_token,
                        "binlog_file": final["file"], "binlog_position": final["pos"],
                        "marker_observed_seconds": (marker_seen or now) - started,
                        "marker_commit_seconds": time.monotonic() - (marker_seen or now),
                        "cdc_apply_seconds": drain_apply_seconds, "kafka_ack_seconds": kafka_ack_seconds}
