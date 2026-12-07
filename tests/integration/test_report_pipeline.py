import json

import pytest

from migrato.bench import wait_until
from migrato.cutover import authoritative
from migrato.db import mysql, postgres
from migrato.demo import Workload
from migrato.history import History
from migrato.reporting import ReportFormat, write_report
from migrato.state import State
from migrato.worker import launch


@pytest.mark.services
def test_report_uses_real_copy_cdc_and_fenced_comparison(real_cfg, tmp_path):
    state = State(real_cfg)
    run = History(tmp_path).register(real_cfg)
    launch(real_cfg)
    try:
        live = wait_until(state, lambda data: data.get("phase") == "live" and data.get("snapshot"), 160)
        assert sum(live["snapshot"]["rows"].values()) == 1000
        assert all(size > 0 for size in live["snapshot"]["copy_bytes_by_table"].values())
        workload = Workload()
        with mysql(real_cfg) as source, postgres(real_cfg) as target:
            for _ in range(4):
                assert workload.transaction(source, target, real_cfg) == "mysql"
        wait_until(state, lambda data: bool(data.get("cdc_observed_operations", {}).get("d")), 45)
        assert authoritative(real_cfg, True)["consistent"]
        report = json.loads(write_report(run, ReportFormat.json, tmp_path).read_text())
        assert report["status"] == "Completed"
        assert report["snapshot"]["rows_committed"] == 1000
        assert report["snapshot"]["copy_payload_bytes"] > 0
        assert report["cdc"]["applied_row_events"] == 15
        assert [report["cdc"][operation] for operation in ("inserts", "updates", "deletes")] == [9, 3, 3]
        assert report["cdc"]["synchronized_through_final_marker"]
        assert report["timing"]["cdc_final_catchup_seconds"] > 0
        assert report["cutover"]["measured_write_unavailability_seconds"] > 0
        assert all(table["source_rows"] == table["target_rows"] for table in report["tables"])
        assert all(table["source_sha256"] == table["target_sha256"] for table in report["tables"])
    finally:
        state.update(pause_requested=True)
