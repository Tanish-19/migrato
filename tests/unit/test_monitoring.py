from dataclasses import replace
from io import StringIO
import json
import os

import pytest
from rich.console import Console
from typer.testing import CliRunner
import yaml

from migrato.cli import app
from migrato.config import load
from migrato.history import History, endpoints
from migrato.monitor import dashboard, live_monitor, outcome, snapshot_bar, stage_statuses
from migrato.replay import ReplayStats
from migrato.reporting import ReportFormat, migration_report, write_report
from migrato.state import State


@pytest.fixture
def recorded(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("MYSQL_ROOT_PASSWORD", raising=False)
    monkeypatch.delenv("POSTGRES_PASSWORD", raising=False)
    path = tmp_path / "migrato.yml"
    path.write_text(yaml.safe_dump({"source": {"host": "user://login:topsecret@db.example"}}))
    (tmp_path / ".env").write_text("MYSQL_ROOT_PASSWORD=topsecret\n")
    cfg = load(path)
    state = State(cfg)
    run = History(tmp_path).register(cfg)
    return cfg, state, run


def test_monitor_distinguishes_capture_copy_and_cdc(recorded):
    cfg, _state, _run = recorded
    data = {"phase": "snapshot", "pid": os.getpid(), "capture_ready": True, "estimates": {"orders": 200},
            "tables": {"orders": 80}, "copy_bytes_by_table": {"orders": 2048}, "started": 1,
            "snapshot_seconds": 2}
    assert stage_statuses(data)["Capture"] == "Active"
    assert stage_statuses(data)["Snapshot"] == "In Progress"
    assert stage_statuses(data)["CDC replay"] == "Pending"
    stream = StringIO()
    Console(file=stream, color_system=None, width=120).print(dashboard(data, endpoints(cfg)))
    output = stream.getvalue()
    assert "Snapshot ~40%" in output
    assert "Committed N/A" in output and "0.002 MB" in output
    assert "CDC captured row events N/A" in output
    assert "topsecret" not in output and "Inserts N/A" in output


def test_overrun_and_empty_snapshot_progress():
    assert snapshot_bar(100, 100, False)[1] == "N/A"
    assert snapshot_bar(101, 100, False)[1] == "N/A"
    assert snapshot_bar(0, 0, True)[1] == "100%"
    assert snapshot_bar(None, None, False)[1] == "N/A"


def test_noninteractive_or_disabled_monitor_never_polls():
    calls = []

    def read():
        calls.append(True)
        return "sample"

    with live_monitor(Console(file=StringIO(), force_terminal=False), read):
        pass
    with live_monitor(Console(file=StringIO(), force_terminal=True), read, enabled=False):
        pass
    assert not calls


def test_replay_metrics_preserve_counts_or_flag_interrupted_coverage():
    previous = {"cdc_observed_operations": {"c": 1}, "cdc_capture_start_offset": 10}
    stats = ReplayStats(previous, 1)
    events = [{"op": "u", "source": {"table": "orders", "ts_ms": 0}},
              {"op": "c", "source": {"table": "_migrato_barrier", "ts_ms": 0}}]
    stats.committed(events, 2)
    stats.committed(events, 2)
    assert stats.data()["cdc_observed_operations"] == {"c": 1, "u": 1}
    assert stats.complete
    assert stats.captured_records(16) == 6
    interrupted = ReplayStats(stats.data(), 3)
    assert not interrupted.complete


@pytest.mark.parametrize(("data", "expected"), [
    ({}, "Incomplete"), ({"phase": "snapshot", "started": 1}, "Interrupted"),
    ({"phase": "paused"}, "Paused"), ({"phase": "failed"}, "Failed"),
    ({"phase": "cutover_pending"}, "Incomplete"),
    ({"phase": "complete", "verification": {"consistent": True}}, "Completed"),
    ({"phase": "complete", "verification": {"consistent": False}}, "Failed"),
    ({"phase": "complete", "verification": {"independent_audit": {"status": "pending"}}}, "Incomplete"),
])
def test_run_outcomes(data, expected):
    assert outcome(data) == expected


def test_history_preserves_profiles_and_disambiguates_namespace(recorded, tmp_path):
    cfg, state, first = recorded
    state.update(id=cfg.name, phase="paused", started=100)
    alternate = replace(cfg, data={**cfg.data, "state_dir": "other-state"})
    store = History(tmp_path)
    assert store.register(cfg).id == first.id
    second = store.register(alternate)
    assert second.id != first.id
    assert [run.id for run in store.runs()] == [second.id, first.id]
    assert store.select(first.id).read()[0]["phase"] == "paused"


def completed_state(state):
    name = "<script>alert(1)</script>"
    summary = {"source_rows": 2, "target_rows": 2, "source_sha256": "a" * 64,
               "target_sha256": "a" * 64, "missing": 0, "extra": 0, "changed": 0}
    state.update(phase="complete", started=100, finished_at=110, interruption_seconds=0.5,
                 snapshot={"rows": {name: 1}, "seconds": 2, "copy_bytes_by_table": {name: 120}},
                 verification={"consistent": True, "mode": "incremental", "tables": {name: {"keys_checked": 1}},
                               "independent_audit": {"consistent": True, "status": "passed", "tables": {name: summary}},
                               "timings": {"barrier_capture_and_drain_seconds": 0.2},
                               "discrepancies": [{"actual_password": "topsecret"}]},
                 cdc_observed_operations={"c": 1}, cdc_operations_complete=True, cdc_events=1)
    state.fail("capture", "authentication error topsecret")


def test_report_formats_escape_and_use_audited_counts(recorded, tmp_path):
    _, state, run = recorded
    completed_state(state)
    report = migration_report(run)
    assert report["tables"][0]["source_rows"] == report["tables"][0]["target_rows"] == 2
    assert report["tables"][0]["count_basis"] == "Independent audit"
    assert report["snapshot"]["rows_committed"] == 1
    assert report["timing"]["cdc_final_catchup_seconds"] == 0.2
    assert report["timing"]["total_to_cutover_seconds"] == 10
    assert report["cdc"]["inserts"] == 1 and report["cdc"]["deletes"] == 0
    for format in ReportFormat:
        path = write_report(run, format, tmp_path / "output")
        contents = path.read_bytes()
        assert b"topsecret" not in contents
        assert stat_is_private(path)
        if format == ReportFormat.html:
            assert b"&lt;script&gt;" in contents and b"<meter" in contents and b'<script>' not in contents
        if format == ReportFormat.pdf:
            assert contents.startswith(b"%PDF-")
    first = write_report(run)
    assert write_report(run) != first
    with pytest.raises(RuntimeError, match="already exists"):
        write_report(run, output=first)


def stat_is_private(path):
    return path.stat().st_mode & 0o077 == 0


def test_missing_counts_and_partial_copy_are_not_invented(recorded):
    _, state, run = recorded
    state.update(phase="failed", started=100, finished_at=101, tables={"orders": 7},
                 estimates={"orders": 40}, copy_bytes_by_table={"orders": 123}, snapshot_seconds=0.5,
                 cdc_events=1, cdc_observed_operations={}, cdc_operations_complete=False)
    result = migration_report(run)
    assert result["snapshot"]["rows_copied"] == 7
    assert result["snapshot"]["rows_committed"] is None
    assert result["tables"][0]["target_rows"] is None
    assert result["cdc"]["inserts"] is None
    assert result["timing"]["total_to_cutover_seconds"] is None


def test_cli_history_export_and_backward_compatible_stdout(recorded, tmp_path):
    _, state, run = recorded
    completed_state(state)
    runner = CliRunner()
    result = runner.invoke(app, ["history", "--json"])
    assert result.exit_code == 0
    assert json.loads(result.output)[0]["run_id"] == run.id
    result = runner.invoke(app, ["report", "--format", "json", "--run-id", run.id, "--output", "one.json"])
    assert result.exit_code == 0, result.output
    assert json.loads((tmp_path / "one.json").read_text())["status"] == "Completed"
    legacy = runner.invoke(app, ["report", "--json"])
    assert legacy.exit_code == 0
    assert json.loads(legacy.output)["phase"] == "complete"
    assert "topsecret" not in legacy.output
    assert runner.invoke(app, ["report"]).exit_code == 0
