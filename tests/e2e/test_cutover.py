import os
import signal
import subprocess
import time

import pytest

from migrato.bench import wait_until
from migrato.config import Unsafe
from migrato.cutover import DemoApplication, authoritative, online_verify
from migrato.db import mysql, postgres
from migrato.demo import Workload
from migrato.state import State
from migrato.target import checkpoint, route
from migrato.worker import launch, running

pytestmark = pytest.mark.services


def test_worker_crash_failed_cutover_and_final_writer_switch(real_cfg):
    cfg = real_cfg
    state = State(cfg)
    workload = Workload()
    pid = launch(cfg)
    try:
        with mysql(cfg) as source, postgres(cfg) as pg:
            wait_until(state, lambda d: d.get("phase") == "live" and d.get("snapshot"), 160)
            assert workload.transaction(source, pg, cfg) == "mysql"
            wait_until(state, lambda d: d.get("cdc_events", 0) >= 4, 45)
            before = checkpoint(pg, cfg)
            os.kill(pid, signal.SIGKILL)
            wait_until(state, lambda d: not running(d.get("pid")), 15)
            for _ in range(10):
                assert workload.transaction(source, pg, cfg) == "mysql"
            pid = launch(cfg)
            wait_until(state, lambda d: d.get("cdc_events", 0) > before["applied"], 65)

            class RejectActivation(DemoApplication):
                def activate(self, pg, cfg, report, interruption):
                    super().activate(pg, cfg, report, interruption)
                    raise Unsafe("Injected activation failure")

            with pytest.raises(Unsafe, match="Injected activation failure"):
                authoritative(cfg, True, RejectActivation())
            assert route(pg, cfg) == "mysql"
            assert workload.transaction(source, pg, cfg) == "mysql"
            report = authoritative(cfg, True)
            assert report["consistent"]
            assert all(sequence["ready"] for sequence in report["sequences"])
            assert route(pg, cfg) == "postgres"
            assert workload.transaction(source, pg, cfg) == "postgres"
            assert checkpoint(pg, cfg)["interruption"] > 0
    finally:
        state.update(pause_requested=True)


@pytest.mark.parametrize("service", ["postgres", "kafka", "connect"])
def test_transport_recovery(real_cfg, request, service):
    if not request.config.getoption("--faults"):
        pytest.skip("Pass --faults against an isolated Compose stack")
    cfg = real_cfg
    state = State(cfg)
    launch(cfg)
    try:
        wait_until(state, lambda d: d.get("phase") == "live" and d.get("snapshot"), 160)
        with mysql(cfg) as source, postgres(cfg) as pg:
            workload = Workload()
            workload.transaction(source, pg, cfg)
        wait_until(state, lambda d: d.get("cdc_events", 0) >= 4, 45)
        assert online_verify(cfg)["consistent"]
        subprocess.run(["docker", "compose", "stop", service], check=True)
        try:
            from migrato.db import execute

            with mysql(cfg) as source:
                execute(source, "UPDATE inventory SET quantity=quantity+13 WHERE product_id=1")
            wait_until(state, lambda d: d.get("retries", 0) > 0, 60)
        finally:
            subprocess.run(["docker", "compose", "start", service], check=True)
        wait_until(state, lambda d: d.get("phase") == "live" and d.get("cdc_events", 0) >= 5, 150)
        report = authoritative(cfg, True)
        assert report["consistent"] and report["mode"] == "incremental"
    finally:
        state.update(pause_requested=True)
