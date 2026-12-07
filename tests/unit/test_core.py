from datetime import datetime, timezone
from decimal import Decimal
from time import monotonic

import pytest
from typer.testing import CliRunner

from migrato import stream
from migrato.cli import app
from migrato.config import Unsafe, load
from migrato.schema import Column, Table, translate
from migrato.state import Paused, State
from migrato.stream import Framer, coordinate
from migrato.values import canonical, convert
from migrato.verify import compare_rows


def event(ordinal, identity="tx-a", before=None, after=None):
    return {
        "op": "c", "source": {"file": "mysql-bin.000001", "pos": ordinal, "row": 0,
                               "db": "shop", "table": "products"},
        "before": before, "after": after or {"id": ordinal},
        "transaction": {"id": identity, "total_order": ordinal},
    }


def test_checkpointed_connector_can_reappear_after_connect_restart(tmp_path, monkeypatch):
    path = tmp_path / "migrato.yml"
    path.write_text("{}")
    cfg = load(path)
    expected = {"topic.prefix": cfg.name}
    responses = iter((None, expected))
    monkeypatch.setattr(stream, "admin", lambda _cfg: None)
    monkeypatch.setattr(stream, "connector_config", lambda _cfg, _tables: expected)

    def get_config(_cfg, path, *, missing):
        assert missing and path == f"/connectors/{cfg.name}/config"
        return next(responses)

    monkeypatch.setattr(stream, "rest", get_config)
    with pytest.raises(stream.Unavailable, match="checkpointed connector is missing"):
        stream.provision(cfg, {}, None, existing=True)

    monkeypatch.setattr(stream, "select", lambda *_args: [
        {"ENGINE": "InnoDB", "TABLE_COMMENT": "Migrato managed barrier"}])
    monkeypatch.setattr(stream, "topic_identity", lambda *_args: "existing-topic")
    monkeypatch.setattr(stream, "require_healthy", lambda _cfg: None)
    monkeypatch.setattr(stream, "connector_offset", lambda _cfg: {"gtids": "durable-offset"})
    assert stream.provision(cfg, {}, None, existing=True) == "existing-topic"


def test_frames_complete_transaction_in_source_order_and_deduplicates():
    framer = Framer(10)
    assert framer.accept({"status": "BEGIN", "id": "tx-a"}, 1) is None
    for offset, ordinal in enumerate([2, 1, 1], 2):
        assert framer.accept(event(ordinal), offset) is None
    tx = framer.accept({"status": "END", "id": "tx-a", "event_count": 2}, 5)
    assert tx.id == "tx-a"
    assert tx.next_offset == 5
    assert tx.events == [event(1), event(2)]


@pytest.mark.parametrize("record,match", [
    (event(1, identity="tx-b"), "Interleaved"),
    (event(1, after={"id": 998}), "Conflicting"),
    ({"status": "END", "id": "tx-a", "event_count": 3}, "Missing events"),
    (event(99), "event bound"),
])
def test_rejects_invalid_stream(record, match):
    framer = Framer(10)
    framer.accept({"status": "BEGIN", "id": "tx-a"}, 1)
    framer.accept(event(1), 2)
    with pytest.raises(Unsafe, match=match):
        framer.accept(record, 3)


def test_binlog_rotation_is_ordered_numerically():
    assert coordinate("mysql-bin.9", 999) < coordinate("mysql-bin.10", 4)
    with pytest.raises(Unsafe):
        coordinate("mysql-bin.unexpected", 4)


def test_preserves_tinyint_unsigned_bounds_and_rejects_flagged_default():
    row = {"COLUMN_NAME": "rating", "DATA_TYPE": "tinyint", "COLUMN_TYPE": "tinyint(1) unsigned",
           "IS_NULLABLE": "NO", "EXTRA": "", "DATETIME_PRECISION": None, "NUMERIC_SCALE": 0,
           "COLUMN_DEFAULT": "1"}
    assert translate(row) == Column("rating", "tinyint", "smallint", False, "1",
                                    False, '"rating" BETWEEN 0 AND 255', 0)
    with pytest.raises(Unsafe, match="unsupported generated default"):
        translate({**row, "EXTRA": "DEFAULT_GENERATED", "COLUMN_DEFAULT": "(abs(rand()))"})


def test_cdc_and_snapshot_type_normalization():
    stamp = Column("created_at", "timestamp", "timestamp(6) with time zone", False)
    dt = Column("updated_at", "datetime", "timestamp(6)", False, precision=6)
    dec = Column("amount", "decimal", "numeric(40,10)", False)
    binary = Column("ref", "varbinary", "bytea", True)
    struct = Column("attrs", "json", "jsonb", True)
    assert convert(stamp, "2025-01-01T00:00:00.000001Z", cdc=True) == datetime(
        2025, 1, 1, 0, 0, 0, 1, tzinfo=timezone.utc)
    assert convert(dt, 1234567, cdc=True) == datetime(1970, 1, 1, 0, 0, 1, 234567)
    assert convert(binary, "AAE=", cdc=True) == b"\0\1"
    assert convert(binary, None) is None
    assert canonical(dec, Decimal("123456789012345678901234567890.01000")) == "123456789012345678901234567890.01"
    assert canonical(struct, '{"b":true,"a":2.000}') == canonical(struct, '{"a":2,"b":true}')
    assert canonical(struct, "true") != canonical(struct, "1")


def test_verifier_reports_column_changes_and_key_coverage():
    table = Table("inventory", [Column("product_id", "int", "integer", False),
                                Column("quantity", "int", "integer", True)], ["product_id"], 3, 0)
    findings = []
    result = compare_rows(table, iter([(1, 10), (2, None), (4, 5)]),
                          iter([(1, 10), (2, 0), (3, 2)]), findings, 20, monotonic() + 10)
    assert (result["missing"], result["extra"], result["changed"]) == (1, 1, 1)
    assert findings[0]["columns"] == {"quantity": {"source": None, "target": 0}}
    assert result["source_sha256"] != result["target_sha256"]


def test_cli_initialization_is_exclusive_and_pause_is_persisted(tmp_path):
    path = tmp_path / "migrato.yml"
    runner = CliRunner()
    assert runner.invoke(app, ["--config", str(path), "init"]).exit_code == 0
    assert runner.invoke(app, ["--config", str(path), "init"]).exit_code == 1
    assert runner.invoke(app, ["--config", str(path), "pause"]).exit_code == 0
    with pytest.raises(Paused):
        State(load(path)).check()


def test_transaction_payload_bound():
    framer = Framer(10, max_bytes=10)
    framer.accept({"status": "BEGIN", "id": "tx-a"}, 1)
    with pytest.raises(Unsafe, match="payload bound"):
        framer.accept(event(1), 2)


def test_connector_filter_order_survives_checkpoint_json_reordering(tmp_path, monkeypatch):
    from migrato.stream import connector_config

    path = tmp_path / "migrato.yml"
    path.write_text("{}")
    monkeypatch.setenv("MYSQL_ROOT_PASSWORD", "test-password")
    cfg = load(path)
    a = connector_config(cfg, ["customers", "inventory", "orders"])
    b = connector_config(cfg, ["orders", "customers", "inventory"])
    assert a == b
    assert a["transforms.ordered.replacement"] == cfg.stream
    assert a["tombstones.on.delete"] == "false"


def test_capture_anchor_requires_persisted_connector_position(monkeypatch):
    from contextlib import contextmanager
    from types import SimpleNamespace

    from migrato import stream

    @contextmanager
    def read(_cfg):
        yield object(), 0

    change = event(10, after={"token": "barrier"})
    change["source"].update(table="_migrato_barrier", gtid="a:7")
    outcomes = iter([None, {"file": "mysql-bin.000001", "pos": 11, "gtids": "a:1-7"}])
    checked = []
    monkeypatch.setattr(stream, "reader", read)
    monkeypatch.setattr(stream, "messages", lambda *_args: iter([
        (change, 1), ({"status": "END", "id": "tx-a"}, 2),
    ]))
    monkeypatch.setattr(stream, "marker", lambda _source: "barrier")
    monkeypatch.setattr(stream, "connector_offset", lambda _cfg: next(outcomes))

    def gtid_subset(_source, _sql, params):
        checked.append(params)
        return [{"included": 1}]

    monkeypatch.setattr(stream, "select", gtid_subset)
    monkeypatch.setattr(stream.time, "sleep", lambda _seconds: None)
    cfg = SimpleNamespace(verification={"timeout_seconds": 10})
    assert stream.anchor(cfg, object(), SimpleNamespace(check=lambda: None)) == 2
    assert checked == [("a:7", "a:1-7")]
