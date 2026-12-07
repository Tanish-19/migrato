from importlib import import_module
from threading import Thread

import pytest

from migrato.db import execute, mysql, postgres
from migrato.schema import inspect
from migrato.snapshot import snapshot, source_identity
from migrato.state import Paused, State
from migrato.stream import anchor, marker, provision
from migrato.replay import replay
from migrato.target import checkpoint, setup
from migrato.verify import verify_tables

pytestmark = pytest.mark.services


def test_snapshot_failure_can_start_a_new_consistent_boundary(real_cfg, monkeypatch):
    cfg = real_cfg
    module = import_module("migrato.snapshot")
    real_copy = module.copy_tables
    state = State(cfg)
    with mysql(cfg) as source, postgres(cfg) as pg:
        setup(pg)
        plan = inspect(cfg, source)
        plan.require_supported()
        identity = source_identity(source)

        def interrupt(*args):
            real_copy(*args)
            raise Paused()

        monkeypatch.setattr(module, "copy_tables", interrupt)
        with pytest.raises(Paused):
            snapshot(cfg, pg, state, plan, identity, "test", 0)
        assert checkpoint(pg, cfg) is None
        assert pg.execute("SELECT to_regnamespace(%s)", (cfg.target_schema,)).fetchone()[0] is None
        execute(source, "UPDATE inventory SET quantity=35 WHERE product_id=1")
        monkeypatch.setattr(module, "copy_tables", real_copy)
        snapshot(cfg, pg, state, plan, identity, "test", 0)
        with pg.transaction():
            assert verify_tables(cfg, source, pg, plan)["consistent"]


def test_boundary_contains_copy_and_later_mutations_exactly_once(real_cfg, monkeypatch):
    cfg = real_cfg
    module = import_module("migrato.snapshot")
    real_copy = module.copy_tables
    state = State(cfg)
    with mysql(cfg) as source, postgres(cfg) as pg:
        setup(pg)
        plan = inspect(cfg, source)
        identity = source_identity(source)
        from migrato.stream import Unavailable
        from confluent_kafka import KafkaException
        from time import sleep

        for attempt in range(45):
            try:
                stream_id = provision(cfg, plan.tables, source)
                break
            except (Unavailable, KafkaException):
                if attempt == 44:
                    raise
                sleep(1)
        offset = anchor(cfg, source, state)
        execute(source, "UPDATE inventory SET quantity=101 WHERE product_id=1")

        def mutate():
            with mysql(cfg) as writer:
                writer.start_transaction()
                execute(writer, "UPDATE inventory SET quantity=102 WHERE product_id=1")
                execute(writer, "DELETE FROM inventory WHERE product_id=2")
                execute(writer, "UPDATE inventory SET product_id=3 WHERE product_id=4")
                writer.commit()

        def during_copy(*args):
            execute(source, "DELETE FROM inventory WHERE product_id=3")
            errors = []

            def drive():
                try:
                    mutate()
                except Exception as exc:
                    errors.append(exc)

            writer = Thread(target=drive)
            writer.start()
            writer.join(10)
            assert not writer.is_alive() and not errors
            copied = real_copy(*args)
            execute(source, "INSERT INTO inventory VALUES (4, 200)")
            return copied

        monkeypatch.setattr(module, "copy_tables", during_copy)
        snapshot(cfg, pg, state, plan, identity, stream_id, offset)
        saved = checkpoint(pg, cfg)
        assert pg.execute(f'SELECT quantity FROM "{cfg.target_schema}".inventory WHERE product_id=1').fetchone() == (101,)
        token = marker(source)
        replay(cfg, pg, plan, saved, state, stop_token=token)
        with pg.transaction():
            assert verify_tables(cfg, source, pg, plan)["consistent"]
        assert checkpoint(pg, cfg)["applied"] >= 5


def test_real_transport_republishes_identical_source_transaction(real_cfg):
    import json
    from time import sleep

    from confluent_kafka import KafkaException, Producer
    from migrato.stream import Unavailable, messages, reader
    from migrato.cutover import authoritative, online_verify

    cfg = real_cfg
    state = State(cfg)
    with mysql(cfg) as source, postgres(cfg) as pg:
        setup(pg)
        plan = inspect(cfg, source)
        identity = source_identity(source)
        for attempt in range(45):
            try:
                stream_id = provision(cfg, plan.tables, source)
                break
            except (Unavailable, KafkaException):
                if attempt == 44:
                    raise
                sleep(1)
        offset = anchor(cfg, source, state)
        snapshot(cfg, pg, state, plan, identity, stream_id, offset)
        execute(source, "UPDATE inventory SET quantity=101 WHERE product_id=1")
        execute(source, "DELETE FROM inventory WHERE product_id=2")
        first = replay(cfg, pg, plan, checkpoint(pg, cfg), state, marker(source))
        with reader(cfg, offset) as (consumer, start):
            frame = []
            captured = False
            for record, end in messages(consumer, start):
                if record is None:
                    continue
                if record.get("status") == "BEGIN":
                    frame = []
                    captured = False
                frame.append(record)
                if record.get("source", {}).get("table") == "inventory":
                    captured = True
                if record.get("status") == "END" and captured:
                    break
                assert end < first["offset"]
        assert online_verify(cfg)["consistent"]
        producer = Producer({"bootstrap.servers": cfg.kafka["bootstrap"]})
        errors = []
        for record in frame:
            producer.produce(cfg.stream, json.dumps(record), partition=0,
                             on_delivery=lambda err, _msg: errors.append(err) if err else None)
        assert producer.flush(10) == 0 and not errors
        before = checkpoint(pg, cfg)
        second = replay(cfg, pg, plan, before, state, marker(source))
        after = checkpoint(pg, cfg)
        assert second["offset"] > first["offset"]
        assert before["applied"] == after["applied"] == 2
        cutover = authoritative(cfg, True)
        assert cutover["consistent"] and cutover["changed_keys"] == 0
        with pg.transaction():
            assert verify_tables(cfg, source, pg, plan)["consistent"]


def test_postgres_rolls_back_entire_source_transaction_on_deferred_fk_error(real_cfg):
    from psycopg.errors import ForeignKeyViolation

    from migrato.db import relation
    from migrato.replay import apply_transaction
    from migrato.stream import Transaction, coordinate

    cfg = real_cfg
    state = State(cfg)
    with mysql(cfg) as source, postgres(cfg) as pg:
        setup(pg)
        plan = inspect(cfg, source)
        snapshot(cfg, pg, state, plan, source_identity(source), "test", 0)
        saved = checkpoint(pg, cfg)
        update = {
            "source": {"db": cfg.source["database"], "table": "inventory",
                       "file": saved["file"], "pos": saved["position"] + 1, "row": 0},
            "op": "u", "before": {"product_id": 1, "quantity": 250},
            "after": {"product_id": 1, "quantity": 45},
        }
        bad_insert = {
            "source": {**update["source"], "pos": saved["position"] + 2},
            "op": "c", "before": None, "after": {"product_id": 101, "quantity": 10},
        }
        tx = Transaction("unit-of-work", [update, bad_insert], 4)
        with pytest.raises(ForeignKeyViolation):
            apply_transaction(pg, cfg, plan, tx, coordinate(saved["file"], saved["position"]), None, 0)
        assert checkpoint(pg, cfg)["next_offset"] == 0
        assert pg.execute("SELECT count(*) FROM _migrato.events WHERE run=%s", (cfg.name,)).fetchone() == (0,)
        inventory = relation(cfg.target_schema, "inventory")
        assert pg.execute(f"SELECT quantity FROM {inventory} WHERE product_id=1").fetchone() == (250,)
