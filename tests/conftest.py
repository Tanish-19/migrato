from dataclasses import replace
import os
from uuid import uuid4

import pytest
import yaml

from migrato.config import load
from migrato.db import execute, mq, mysql
from migrato.demo import create_shop, seed
from migrato.stream import rest


def pytest_addoption(parser):
    parser.addoption("--services", action="store_true", help="Exercise the real Compose migration stack")
    parser.addoption("--faults", action="store_true", help="Also stop and restart local Compose services")


def pytest_collection_modifyitems(config, items):
    if not config.getoption("--services"):
        for item in items:
            if item.get_closest_marker("services"):
                item.add_marker(pytest.mark.skip(reason="Pass --services after starting Compose"))


@pytest.fixture
def real_cfg(tmp_path):
    from pathlib import Path

    cfg = load(Path(os.environ.get("MIGRATO_TEST_CONFIG", "configs/example.yml")))
    name = "test_" + uuid4().hex[:16]
    cfg = replace(cfg, path=tmp_path / "test.yml", data={
        **cfg.data, "source": {**cfg.source, "database": name},
        "target_schema": name, "kafka": {**cfg.kafka, "namespace": name,
                                       "server_id": 100000 + int(uuid4().hex[:6], 16)},
    })
    cfg.path.write_text(yaml.safe_dump(cfg.data))
    privileged = replace(cfg, data={**cfg.data, "source": {**cfg.source, "database": "mysql"}})
    with mysql(privileged) as source:
        execute(source, f"CREATE DATABASE {mq(name)} CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin")
    with mysql(cfg) as source:
        create_shop(source)
        seed(source, 1000)
    try:
        yield cfg
    finally:
        rest(cfg, f"/connectors/{cfg.name}/stop", method="PUT", missing=True)
