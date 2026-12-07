import pytest

from migrato.db import execute, mysql, read_lock, select
from migrato.schema import inspect
from migrato.snapshot import binlog_position, source_identity
from migrato.stream import coordinate

pytestmark = pytest.mark.services


def test_real_mysql_read_views_share_boundary(real_cfg):
    with mysql(real_cfg) as lock, mysql(real_cfg) as reader_one, mysql(real_cfg) as reader_two, mysql(real_cfg) as writer:
        assert source_identity(lock)
        plan = inspect(real_cfg, lock)
        plan.require_supported()
        assert len(plan.tables) == 6

        with read_lock(lock):
            for reader in (reader_one, reader_two):
                reader.start_transaction(consistent_snapshot=True, isolation_level="REPEATABLE READ", readonly=True)
            boundary = binlog_position(lock)
        execute(writer, "UPDATE inventory SET quantity=100 WHERE product_id=1")
        execute(writer, "DELETE FROM inventory WHERE product_id=2")
        execute(writer, "INSERT INTO products (name, price) VALUES ('Added after boundary', 3.75)")
        assert coordinate(*binlog_position(lock)) > coordinate(*boundary)
        query = "SELECT product_id,quantity FROM inventory WHERE product_id IN (1,2) ORDER BY product_id"
        assert select(reader_one, query) == select(reader_two, query) == [
            {"product_id": 1, "quantity": 250}, {"product_id": 2, "quantity": 250},
        ]
        assert select(writer, query) == [{"product_id": 1, "quantity": 100}]


def test_reports_unsupported_features_against_real_mysql(real_cfg):
    with mysql(real_cfg) as source:
        execute(source, "CREATE TABLE unsupported (id INT PRIMARY KEY, status ENUM('a','b')) ENGINE=InnoDB")
        execute(source, "CREATE VIEW order_view AS SELECT id FROM orders")
        plan = inspect(real_cfg, source)
        assert any("unsupported type enum" in issue for issue in plan.issues)
        assert any("order_view" in issue for issue in plan.issues)
