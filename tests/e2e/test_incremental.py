import pytest

from migrato import cutover
from migrato.bench import wait_until
from migrato.config import Unsafe
from migrato.db import execute, mysql, postgres, relation
from migrato.demo import writer
from migrato.state import State
from migrato.target import route
from migrato.worker import launch


pytestmark = pytest.mark.services


@pytest.fixture
def live(real_cfg):
    state = State(real_cfg)
    launch(real_cfg)
    try:
        wait_until(state, lambda data: data.get("phase") == "live", 160)
        yield real_cfg
    finally:
        state.update(pause_requested=True)


def test_online_views_then_incremental_cutover(live, monkeypatch):
    full_compare = cutover.verify_tables
    observed = []

    def compare(cfg, source_view, target_view, plan, progress=None):
        with mysql(cfg) as source, postgres(cfg) as pg:
            with writer(source, pg, cfg) as (connection, backend):
                observed.append(backend)
                if backend == "mysql":
                    execute(connection, "UPDATE inventory SET quantity=999 WHERE product_id=1")
                    execute(connection, "DELETE FROM inventory WHERE product_id=2")
                    execute(connection, "UPDATE inventory SET product_id=2 WHERE product_id=3")
                    execute(connection, "INSERT INTO inventory VALUES (3, 17)")
                else:
                    connection.execute(f"UPDATE {relation(cfg.target_schema, 'inventory')} SET quantity=777")
        return full_compare(cfg, source_view, target_view, plan, progress=progress)

    monkeypatch.setattr(cutover, "verify_tables", compare)
    assert cutover.online_verify(live)["consistent"]
    report = cutover.authoritative(live, True)
    assert report["consistent"]
    assert report["mode"] == "incremental"
    assert report["changed_keys"] == 3
    assert report["independent_audit"]["status"] == "passed"
    assert observed == ["mysql", "postgres"]


def test_corrupt_journal_falls_back_after_failed_activation(live):
    assert cutover.online_verify(live)["consistent"]
    with mysql(live) as source, postgres(live) as pg:
        with writer(source, pg, live) as (connection, backend):
            assert backend == "mysql"
            execute(connection, "UPDATE inventory SET quantity=919 WHERE product_id=1")

    class FailActivation(cutover.DemoApplication):
        def activate(self, pg, cfg, report, interruption):
            assert report["mode"] == "incremental"
            super().activate(pg, cfg, report, interruption)
            raise Unsafe("forced activation failure")

    with pytest.raises(Unsafe, match="forced activation failure"):
        cutover.authoritative(live, True, FailActivation())
    with postgres(live) as pg:
        assert route(pg, live) == "mysql"
        pg.execute("""
            DELETE FROM _migrato.changed_keys WHERE generation IN
              (SELECT generation FROM _migrato.verification WHERE run=%s)
            """, (live.name,))
    report = cutover.authoritative(live, True)
    assert report["consistent"]
    assert report["mode"] == "full"
    assert "journal" in report["fallback_reason"]


def test_missing_and_extra_target_rows_block_activation(live):
    with postgres(live) as pg:
        table = relation(live.target_schema, "inventory")
        pg.execute(f"DELETE FROM {table} WHERE product_id=1")
        # Replace another table's unconstrained key with a new key.
        products = relation(live.target_schema, "products")
        pg.execute(f"INSERT INTO {products} (id,name,price) VALUES (9001,'extra',1)")
    report = cutover.online_verify(live)
    assert not report["consistent"]
    assert any(row["type"] == "missing" for row in report["discrepancies"])
    assert any(row["type"] == "extra" for row in report["discrepancies"])
    assert not cutover.authoritative(live, True)["consistent"]
    with postgres(live) as pg:
        assert route(pg, live) == "mysql"


def test_killed_online_scan_cannot_publish_ready(live):
    import signal
    import subprocess
    import sys

    child = subprocess.run([sys.executable, "-c", """
import os, signal, sys
from migrato import cutover
from migrato.config import load

def interrupt(*args, **kwargs):
    os.kill(os.getpid(), signal.SIGKILL)

cutover.verify_tables = interrupt
cutover.online_verify(load(sys.argv[1]))
""", str(live.path)], timeout=90, env=live.worker_env())
    assert child.returncode == -signal.SIGKILL
    with postgres(live) as pg:
        assert pg.execute("SELECT report FROM _migrato.verification WHERE run=%s",
                          (live.name,)).fetchone() == (None,)
    result = cutover.authoritative(live, True)
    assert result["mode"] == "full" and result["consistent"]
    assert "incomplete" in result["fallback_reason"]


def test_postgres_disconnect_during_incremental_check(live, monkeypatch):
    from psycopg import OperationalError

    assert cutover.online_verify(live)["consistent"]
    compare = cutover.compare_changed

    def disconnect(cfg, source, connection, plan, saved):
        with postgres(cfg) as admin:
            assert admin.execute("SELECT pg_terminate_backend(%s)",
                                 (connection.info.backend_pid,)).fetchone()[0]
        return compare(cfg, source, connection, plan, saved)

    monkeypatch.setattr(cutover, "compare_changed", disconnect)
    with pytest.raises(OperationalError):
        cutover.authoritative(live, True)
    with postgres(live) as pg:
        assert route(pg, live) == "mysql"
    monkeypatch.setattr(cutover, "compare_changed", compare)
    result = cutover.authoritative(live, True)
    assert result["mode"] == "incremental" and result["consistent"]


def test_incomplete_frame_blocks_verified_route(live):
    import json
    from confluent_kafka import Producer

    assert cutover.online_verify(live)["consistent"]
    producer = Producer({"bootstrap.servers": live.kafka["bootstrap"]})
    for envelope in ({"status": "BEGIN", "id": "missing-payload"},
                     {"status": "END", "id": "missing-payload", "event_count": 1}):
        producer.produce(live.stream, json.dumps(envelope), partition=0)
    assert producer.flush(10) == 0
    with pytest.raises(Unsafe, match="Incomplete|Missing"):
        cutover.authoritative(live, True)
    with postgres(live) as pg:
        assert route(pg, live) == "mysql"


def test_replay_worker_killed_while_online_views_are_open(live, monkeypatch):
    import os
    import signal

    from migrato.worker import running

    state = State(live)
    full_compare = cutover.verify_tables

    def compare(cfg, source_view, target_view, plan, progress=None):
        with mysql(cfg) as source, postgres(cfg) as pg:
            with writer(source, pg, cfg) as (connection, backend):
                assert backend == "mysql"
                execute(connection, "UPDATE inventory SET quantity=456 WHERE product_id=1")
        current = wait_until(state, lambda data: data.get("phase") == "live" and data.get("cdc_events", 0) >= 1, 45)
        os.kill(current["pid"], signal.SIGKILL)
        wait_until(state, lambda data: not running(data.get("pid")), 15)
        return full_compare(cfg, source_view, target_view, plan, progress=progress)

    monkeypatch.setattr(cutover, "verify_tables", compare)
    assert cutover.online_verify(live)["consistent"]
    monkeypatch.setattr(cutover, "verify_tables", full_compare)
    with mysql(live) as source, postgres(live) as pg:
        with writer(source, pg, live) as (connection, backend):
            assert backend == "mysql"
            execute(connection, "UPDATE inventory SET quantity=654 WHERE product_id=2")
    launch(live)
    result = cutover.authoritative(live, True)
    assert result["consistent"] and result["mode"] == "incremental"
    assert result["changed_keys"] == 2
