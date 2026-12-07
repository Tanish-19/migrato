from contextlib import nullcontext
import json
import os
from pathlib import Path

import pytest
from rich.text import Text
from typer.testing import CliRunner
import yaml

from migrato import cli, local
from migrato.config import load

runner = CliRunner()


@pytest.fixture
def checkout(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for key in local.PASSWORDS.values():
        monkeypatch.delenv(key, raising=False)
    (tmp_path / "docker-compose.yml").touch()
    example = tmp_path / "configs/example.yml"
    example.parent.mkdir()
    example.write_text("target_schema: sample\n")
    return tmp_path


def test_discovery_and_dotenv_precedence(checkout, monkeypatch):
    (checkout / ".env").write_text("MYSQL_ROOT_PASSWORD='literal ${UNSET} # value'\n")
    monkeypatch.chdir(checkout / "configs")
    fallback = load()
    assert fallback.path == checkout / "configs/example.yml"
    assert fallback.credentials("source")["password"] == "literal ${UNSET} # value"
    assert "MYSQL_ROOT_PASSWORD" not in os.environ
    assert fallback.worker_env()["MYSQL_ROOT_PASSWORD"] == "literal ${UNSET} # value"

    (checkout / "migrato.yml").write_text("target_schema: preferred\n")
    (checkout / "configs/.env").write_text('export MYSQL_ROOT_PASSWORD="sibling # value"\n')
    explicit = load("example.yml")
    assert load().target_schema == "preferred"
    assert explicit.target_schema == "sample"
    assert explicit.credentials("source")["password"] == "sibling # value"
    assert load().credentials("source")["password"] == "literal ${UNSET} # value"
    monkeypatch.setenv("MYSQL_ROOT_PASSWORD", "from-process")
    assert explicit.credentials("source")["password"] == "from-process"


def test_existing_short_commands_and_config_override(checkout):
    expected = {"doctor", "inspect", "plan", "start", "status", "pause", "resume",
                "verify", "cutover", "report", "logs", "metrics", "setup", "stop", "demo", "benchmark"}
    help_text = runner.invoke(cli.app, ["--help"]).output
    assert all(command in help_text for command in expected)
    assert runner.invoke(cli.app, ["status", "--json"]).exit_code == 0
    missing = runner.invoke(cli.app, ["-c", "missing.yml", "status"])
    assert missing.exit_code == 1
    assert "missing.yml" in missing.output


@pytest.mark.parametrize(("value", "expected"), [("100", 100), ("10k", 10000), ("100K", 100000), ("1m", 1000000)])
def test_benchmark_counts(checkout, monkeypatch, value, expected):
    from migrato import bench

    def run(cfg, rows, output, rate, warmup, recovery, trials, modes, sustain, *, on_trial):
        assert (rows, output, rate, warmup, recovery, trials, modes, sustain) == (
            expected, Path("results"), 40, 1, True, 2, ("online",), 3)
        return {"rows": rows}

    monkeypatch.setattr(bench, "benchmark", run)
    result = runner.invoke(cli.app, ["benchmark", "--rows", value, "--output", "results",
                                    "--writes-per-second", "40", "--warmup-seconds", "1",
                                    "--recovery", "--trials", "2", "--modes", "online", "--sustain-seconds", "3"])
    assert result.exit_code == 0, result.output


@pytest.mark.parametrize("command", ["benchmark", "demo"])
@pytest.mark.parametrize(("value", "message"), [
    ("99", "Use at least 100 rows."),
    ("0k", "Use at least 100 rows."),
    ("-1m", "Use at least 100 rows."),
    ("bogus", "Use an integer or a count"),
])
def test_bad_row_counts(checkout, command, value, message):
    result = runner.invoke(cli.app, [command, "--rows", value], color=True)
    assert result.exit_code == 2
    diagnostic = Text.from_ansi(result.output).plain
    assert "--rows" in diagnostic
    assert message in diagnostic


def test_init_example_and_existing_file(checkout):
    path = checkout / "migrato.yml"
    assert runner.invoke(cli.app, ["init", "--example"]).exit_code == 0
    original = path.read_bytes()
    assert runner.invoke(cli.app, ["init", "--example"]).exit_code == 1
    assert path.read_bytes() == original


def test_wizard_validates_and_masks_passwords(checkout, monkeypatch):
    env_file = checkout / ".env"
    env_file.write_text("MYSQL_ROOT_PASSWORD=keep-me\n")
    source_password = r"x '\ ${LITERAL} #"
    target_password = "target-secret"
    checked = []

    def connect(cfg, side):
        checked.append((side, cfg.credentials(side)["password"]))
        return nullcontext()

    monkeypatch.setattr(cli, "mysql", lambda cfg: connect(cfg, "source"))
    monkeypatch.setattr(cli, "postgres", lambda cfg: connect(cfg, "target"))
    entered = "\n".join(["", "", "", "", source_password, "", "", "", "", target_password, "isolated", ""])
    result = runner.invoke(cli.app, ["init", "--interactive"], input=entered)
    assert result.exit_code == 0, result.output
    assert checked == [("source", source_password), ("target", target_password)]
    assert all(password not in result.output for _, password in checked)
    assert env_file.stat().st_mode & 0o777 == 0o600
    assert env_file.read_text().startswith("MYSQL_ROOT_PASSWORD=keep-me\n")
    cfg = load()
    assert cfg.target_schema == "isolated"
    for side, password in checked:
        assert cfg.credentials(side)["password"] == password
        assert password not in cfg.path.read_text()


def test_wizard_connection_failure_writes_nothing(checkout, monkeypatch):
    def unreachable(_cfg):
        raise RuntimeError("secret-from-driver")

    monkeypatch.setattr(cli, "mysql", unreachable)
    result = runner.invoke(cli.app, ["init", "--interactive"], input="\n\n\n\nsecret\n")
    assert result.exit_code == 1
    assert "Could not connect to MySQL source" in result.output
    assert "secret" not in result.output
    assert not (checkout / "migrato.yml").exists()
    assert not (checkout / ".env").exists()


def test_setup_twice_preserves_existing_credentials_and_configuration(checkout, monkeypatch):
    calls = []
    monkeypatch.setattr(local, "docker", lambda *args, **kwargs: "")
    monkeypatch.setattr(local, "compose", lambda _root, *args: calls.append(args))
    monkeypatch.setattr(cli, "health_checks", lambda _cfg: {"connect": {"ok": True, "details": "ready"}})
    assert runner.invoke(cli.app, ["setup"]).exit_code == 0
    env_file = checkout / ".env"
    cfg_file = checkout / "migrato.yml"
    assert env_file.stat().st_mode & 0o777 == 0o600
    assert all(key in env_file.read_text() for key in local.PASSWORDS.values())
    credentials = env_file.read_bytes()
    cfg_file.write_text("target_schema: leave_this_alone\n")
    assert runner.invoke(cli.app, ["setup"]).exit_code == 0
    assert env_file.read_bytes() == credentials
    assert cfg_file.read_text() == "target_schema: leave_this_alone\n"
    assert calls == [("up", "-d", "--no-recreate", "--wait", "--wait-timeout", "180", *local.SERVICES)] * 2


def test_setup_refuses_to_generate_credentials_for_existing_storage(checkout, monkeypatch):
    monkeypatch.setattr(local, "docker", lambda *args, **kwargs: "migrato_mysql\n")
    result = runner.invoke(cli.app, ["setup"])
    assert result.exit_code == 1
    assert "Existing local mysql storage" in result.output
    assert not (checkout / ".env").exists()
    assert not (checkout / "migrato.yml").exists()


def test_stop_refuses_active_commands_and_database_locks(checkout, monkeypatch):
    calls = []
    monkeypatch.setattr(local, "active_processes", lambda: [42])
    monkeypatch.setattr(local, "compose", lambda _root, *args: calls.append(args))
    monkeypatch.setattr(local, "active_database_locks", lambda _root: True)
    assert runner.invoke(cli.app, ["stop"]).exit_code == 1
    monkeypatch.setattr(local, "active_processes", lambda: [])
    assert runner.invoke(cli.app, ["stop"]).exit_code == 1
    assert calls == []
    monkeypatch.setattr(local, "active_database_locks", lambda _root: False)
    assert runner.invoke(cli.app, ["stop"]).exit_code == 0
    assert calls == [("--profile", "*", "stop")]


def test_stop_cannot_overlap_a_cli_migration(checkout):
    with local.lifecycle_lock(checkout, exclusive=False):
        result = runner.invoke(cli.app, ["stop"])
    assert result.exit_code == 1
    assert "migration or local stack operation is active" in result.output


def test_demo_runs_one_online_trial_and_emits_measurements(checkout, monkeypatch):
    from migrato import bench

    def run(cfg, rows, output, rate, warmup, recovery, *, modes, on_trial):
        assert cfg.path == checkout / "configs/example.yml"
        assert output.parent == checkout / "demo-results"
        assert (rows, rate, warmup, recovery, modes) == (10000, 25.0, 2.0, False, ("online",))
        return {"trials": [{"schema": "isolated", "cdc_events": 42, "consistent": True}]}

    monkeypatch.setattr(bench, "benchmark", run)
    opts = ["demo", "--rows", "10k", "--output", "demo-results", "--json"]
    first = runner.invoke(cli.app, opts)
    second = runner.invoke(cli.app, opts)
    assert first.exit_code == second.exit_code == 0
    report = json.loads(first.output)
    assert report["trials"][0]["cdc_events"] == 42
    assert report["output_dir"] != json.loads(second.output)["output_dir"]


def test_absent_measurement_is_not_displayed_as_zero():
    assert cli.measure(None, ".3f", " s") == "—"
    assert cli.measure(0, ".3f", " s") == "0.000 s"
