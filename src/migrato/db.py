from contextlib import contextmanager


def mq(name):
    return "`" + name.replace("`", "``") + "`"


def pq(name):
    return '"' + name.replace('"', '""') + '"'


def relation(schema, table):
    return f"{pq(schema)}.{pq(table)}"


def mysql(cfg):
    import mysql.connector

    return mysql.connector.connect(
        **cfg.credentials("source"), autocommit=True, connection_timeout=8,
        read_timeout=60, write_timeout=60, time_zone="+00:00", charset="utf8mb4",
    )


def postgres(cfg):
    import psycopg

    params = cfg.credentials("target")
    params["dbname"] = params.pop("database")
    return psycopg.connect(**params, connect_timeout=8, autocommit=True, options="-c timezone=UTC")


def select(conn, query, params=()):
    with conn.cursor(dictionary=True, buffered=True) as cur:
        cur.execute(query, params)
        return cur.fetchall()


def execute(conn, query, params=()):
    with conn.cursor() as cur:
        cur.execute(query, params)


@contextmanager
def read_lock(conn):
    execute(conn, "SET SESSION lock_wait_timeout = 8")
    execute(conn, "FLUSH TABLES WITH READ LOCK")
    try:
        yield
    finally:
        execute(conn, "UNLOCK TABLES")
