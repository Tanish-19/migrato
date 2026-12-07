from collections import deque
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal
from importlib.resources import files
from random import Random
import time

from .config import ROUTE_LOCK, Unsafe
from .db import execute, mq, pq, select
from .target import route

SHOP_TABLES = ("customers", "products", "inventory", "orders", "order_items", "payments")


def create_shop(source):
    for statement in files("migrato").joinpath("shop.sql").read_text().split(";"):
        if statement.strip():
            execute(source, statement)


def seed(source, rows, batch_size=2000):
    if rows < 100:
        raise Unsafe("Use at least 100 seed rows")
    for table in SHOP_TABLES:
        if select(source, f"SELECT EXISTS (SELECT 1 FROM {mq(table)}) AS populated")[0]["populated"]:
            raise Unsafe("Seed requires empty demonstration tables")
    base = rows // 10
    orders, remainder = divmod(rows - 3 * base, 3)
    moment = datetime(2025, 1, 1, 12, 0, 0, 123456)

    def write(cursor, table, columns, values, count):
        statement = (f"INSERT INTO {mq(table)} ({', '.join(map(mq, columns))}) VALUES "
                     f"({', '.join(['%s'] * len(columns))})")
        for start in range(1, count + 1, batch_size):
            cursor.executemany(statement, [values(i) for i in range(start, min(start + batch_size, count + 1))])

    source.start_transaction()
    try:
        with source.cursor() as cursor:
            write(cursor, "customers", ("id", "name", "email", "created_at"),
                  lambda i: (i, f"Customer {i}", f"user{i}@example.test", moment), base + remainder)
            write(cursor, "products", ("id", "name", "price", "attributes"),
                  lambda i: (i, f"Product {i}", Decimal("12.75"), '{"available":true}'), base)
            write(cursor, "inventory", ("product_id", "quantity"), lambda i: (i, 250), base)
            write(cursor, "orders", ("id", "customer_id", "status", "created_at"),
                  lambda i: (i, 1 + i % base, "paid", moment), orders)
            write(cursor, "order_items", ("order_id", "product_id", "quantity", "unit_price"),
                  lambda i: (i, 1 + i % base, 1, Decimal("12.75")), orders)
            write(cursor, "payments", ("id", "order_id", "amount", "reference"),
                  lambda i: (i, i, Decimal("12.75"), i.to_bytes(8, "big")), orders)
        source.commit()
    except Exception:
        source.rollback()
        raise
    return {"customers": base + remainder, "products": base, "inventory": base,
            "orders": orders, "order_items": orders, "payments": orders}


@contextmanager
def writer(source, pg, cfg):
    pg.execute("SELECT pg_advisory_lock(72931842)")
    try:
        backend = route(pg, cfg)
        if backend == "postgres":
            with pg.transaction():
                yield pg, backend
            return
        if select(source, "SELECT GET_LOCK(%s,5) AS acquired", (ROUTE_LOCK,))[0]["acquired"] != 1:
            raise Unsafe("Demonstration writer timed out waiting for MySQL")
        try:
            source.start_transaction()
            try:
                yield source, backend
                source.commit()
            except BaseException:
                source.rollback()
                raise
        finally:
            if source.is_connected():
                select(source, "SELECT RELEASE_LOCK(%s)", (ROUTE_LOCK,))
    finally:
        if not pg.closed and not pg.broken:
            pg.execute("SELECT pg_advisory_unlock(72931842)")


class Workload:
    def __init__(self, seed_value=6143):
        self.random = Random(seed_value)
        self.orders = deque()
        self.completed = 0
        self.targets = {"mysql": 0, "postgres": 0}

    def transaction(self, source, pg, cfg):
        with writer(source, pg, cfg) as (conn, backend):
            target = backend == "postgres"

            def table(name):
                return f"{pq(cfg.target_schema)}.{pq(name)}" if target else mq(name)

            with conn.cursor() as cur:
                if self.completed % 4 == 3 and self.orders:
                    order = self.orders[0]
                    for name in ("payments", "order_items"):
                        cur.execute(f"DELETE FROM {table(name)} WHERE order_id=%s", (order,))
                    cur.execute(f"DELETE FROM {table('orders')} WHERE id=%s", (order,))
                    mutate = self.orders.popleft
                else:
                    cur.execute(f"SELECT min(id),max(id) FROM {table('products')}")
                    low, high = cur.fetchone()
                    if low is None:
                        raise Unsafe("Seed the demonstration database before running workload")
                    product = self.random.randint(low, high)
                    cur.execute(f"SELECT min(id) FROM {table('customers')}")
                    customer = cur.fetchone()[0]
                    now = datetime.now(timezone.utc).replace(tzinfo=None)
                    returning = " RETURNING id" if target else ""
                    cur.execute(f"""
                        INSERT INTO {table('orders')} (customer_id,status,created_at)
                        VALUES (%s,'paid',%s){returning}
                        """, (customer, now))
                    order = cur.fetchone()[0] if target else cur.lastrowid
                    cur.execute(f"""
                        INSERT INTO {table('order_items')} (order_id,product_id,quantity,unit_price)
                        VALUES (%s,%s,1,%s)
                        """, (order, product, Decimal("12.75")))
                    cur.execute(f"""
                        INSERT INTO {table('payments')} (order_id,amount,reference) VALUES (%s,%s,%s)
                        """, (order, Decimal("12.75"), order.to_bytes(8, "big")))
                    cur.execute(f"UPDATE {table('inventory')} SET quantity=quantity-1 WHERE product_id=%s",
                                (product,))

                    def mutate():
                        self.orders.append(order)
        mutate()
        self.completed += 1
        self.targets[backend] += 1
        return backend
