from contextlib import contextmanager
from dataclasses import dataclass
from hashlib import sha256
import json
import re
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from uuid import uuid4

from .config import MARKER, Unsafe
from .db import execute, mq, select


class Unavailable(RuntimeError):
    """The transport can be retried from durable state."""


def rest(cfg, path, payload=None, method=None, missing=False):
    request = Request(
        cfg.kafka["connect_url"].rstrip("/") + path,
        data=None if payload is None else json.dumps(payload).encode(),
        headers={"Content-Type": "application/json"}, method=method,
    )
    try:
        with urlopen(request, timeout=10) as response:
            return None if response.status == 204 else json.load(response)
    except HTTPError as exc:
        if missing and exc.code == 404:
            return None
        # Connector error bodies can contain configuration secrets.
        if exc.code in (409, 429) or exc.code >= 500:
            raise Unavailable(f"Kafka Connect HTTP {exc.code}") from None
        raise Unsafe(f"Kafka Connect rejected {method or 'GET'} {path} (HTTP {exc.code})") from None
    except (URLError, TimeoutError, OSError):
        raise Unavailable("Kafka Connect is unavailable") from None


def admin(cfg):
    from confluent_kafka.admin import AdminClient

    return AdminClient({"bootstrap.servers": cfg.kafka["bootstrap"]})


def create_topic(client, name, retention):
    from confluent_kafka import KafkaError, KafkaException
    from confluent_kafka.admin import NewTopic

    options = {"cleanup.policy": "delete", "retention.ms": str(retention),
               "retention.bytes": "-1", "max.message.bytes": "10485760"}
    try:
        client.create_topics([NewTopic(name, 1, 1, config=options)], request_timeout=8)[name].result()
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise


def topic_identity(client, name):
    from confluent_kafka import TopicCollection
    from confluent_kafka.admin import ConfigResource

    description = client.describe_topics(TopicCollection([name]), request_timeout=8)[name].result()
    if len(description.partitions) != 1:
        raise Unsafe("Ordered CDC requires exactly one Kafka partition")
    resource = ConfigResource(ConfigResource.Type.TOPIC, name)
    policy = client.describe_configs([resource], request_timeout=8)[resource].result()
    if policy["cleanup.policy"].value != "delete":
        raise Unsafe("Ordered CDC requires a non-compacted append-only topic")
    return str(description.topic_id)


def connector_config(cfg, tables):
    database = cfg.source["database"]
    source = cfg.credentials("source")
    prefix = cfg.name
    qualified = [f"{database}.{table}" for table in sorted({*tables, MARKER})]
    if any("," in name for name in qualified):
        raise Unsafe("Debezium table inclusion does not support comma in identifiers")
    return {
        "connector.class": "io.debezium.connector.mysql.MySqlConnector",
        "tasks.max": "1",
        "database.hostname": str(cfg.kafka["connector_source_host"]),
        "database.port": str(cfg.kafka["connector_source_port"]),
        "database.user": source["user"],
        "database.password": source["password"],
        "database.server.id": str(cfg.kafka["server_id"]),
        "database.connectionTimeZone": "UTC",
        "database.include.list": re.escape(database),
        "table.include.list": ",".join(re.escape(name) for name in qualified),
        "topic.prefix": prefix,
        "snapshot.mode": "no_data",
        "include.schema.changes": "false",
        "provide.transaction.metadata": "true",
        "tombstones.on.delete": "false",
        "decimal.handling.mode": "string",
        "bigint.unsigned.handling.mode": "precise",
        "binary.handling.mode": "base64",
        "time.precision.mode": "adaptive_time_microseconds",
        "schema.history.internal.kafka.bootstrap.servers": cfg.kafka["connector_bootstrap"],
        "schema.history.internal.kafka.topic": f"{prefix}.history",
        "schema.history.internal.store.only.captured.databases.ddl": "true",
        "key.converter": "org.apache.kafka.connect.json.JsonConverter",
        "key.converter.schemas.enable": "false",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter.schemas.enable": "false",
        "value.converter.decimal.format": "NUMERIC",
        "transforms": "ordered",
        "transforms.ordered.type": "org.apache.kafka.connect.transforms.RegexRouter",
        "transforms.ordered.regex": f"^{re.escape(prefix)}[.].+$",
        "transforms.ordered.replacement": cfg.stream,
        "producer.override.max.in.flight.requests.per.connection": "1",
        "producer.override.enable.idempotence": "true",
        "producer.override.acks": "all",
        "producer.override.max.request.size": "10485760",
    }


def require_healthy(cfg):
    response = rest(cfg, f"/connectors/{cfg.name}/status", missing=True)
    if not response:
        raise Unavailable("Connector is starting")
    states = [response["connector"]["state"], *(task["state"] for task in response["tasks"])]
    if "FAILED" in states:
        raise Unavailable("Connector failed. Inspect Kafka Connect logs and restart the failed task")
    if states != ["RUNNING", "RUNNING"]:
        raise Unavailable(f"Expected one running connector task, got {states}")


def connector_offset(cfg):
    response = rest(cfg, f"/connectors/{cfg.name}/offsets")
    offsets = [item["offset"] for item in response["offsets"]
               if item["partition"] == {"server": cfg.name}]
    return offsets[0] if len(offsets) == 1 else None


def provision(cfg, tables, source, existing=False):
    client = admin(cfg)
    path = f"/connectors/{cfg.name}/config"
    expected = connector_config(cfg, tables)
    actual = rest(cfg, path, missing=True)
    if existing and actual is None:
        # Connect can serve REST requests before it reloads its stored connectors.
        # Let the worker retry from its checkpoint without recreating the connector.
        raise Unavailable("The checkpointed connector is missing or Kafka Connect is still starting")
    if actual is not None:
        differing = [key for key, value in expected.items() if str(actual.get(key)) != value]
        if differing:
            raise Unsafe("Connector configuration changed: " + ", ".join(differing))
    elif not existing:
        create_topic(client, cfg.stream, cfg.kafka["retention_ms"])
        create_topic(client, f"{cfg.name}.history", -1)
        execute(source, f"""
            CREATE TABLE IF NOT EXISTS {mq(MARKER)} (
                token varchar(32) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY
            ) ENGINE=InnoDB COMMENT='Migrato managed barrier'
            """)
    marker_table = select(source, """
        SELECT ENGINE, TABLE_COMMENT FROM information_schema.TABLES
        WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s
        """, (MARKER,))
    if marker_table != [{"ENGINE": "InnoDB", "TABLE_COMMENT": "Migrato managed barrier"}]:
        raise Unsafe(f"Missing or unmanaged reserved MySQL table {MARKER}")
    if actual is None:
        rest(cfg, path, expected, "PUT")
    identity = topic_identity(client, cfg.stream)
    require_healthy(cfg)
    if existing and not connector_offset(cfg):
        raise Unsafe("Debezium has lost its durable source offset")
    return identity


@contextmanager
def reader(cfg, offset=None):
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({
        "bootstrap.servers": cfg.kafka["bootstrap"],
        "group.id": f"{cfg.name}.migrato",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "error",
        "fetch.message.max.bytes": 10485760,
        "queued.max.messages.kbytes": 16384,
    })
    part = TopicPartition(cfg.stream, 0)
    try:
        low, high = consumer.get_watermark_offsets(part, timeout=8)
        start = high if offset is None else offset
        if not low <= start <= high:
            raise Unsafe(f"Checkpoint offset {start} outside retained Kafka range [{low}, {high}]")
        consumer.assign([TopicPartition(cfg.stream, 0, start)])
        yield consumer, start
    finally:
        consumer.close()


def messages(consumer, offset):
    from confluent_kafka import KafkaError, KafkaException

    while True:
        msg = consumer.poll(0.5)
        if msg is None:
            yield None, offset
            continue
        if msg.error():
            if msg.error().code() == KafkaError._AUTO_OFFSET_RESET:
                raise Unsafe("Kafka no longer retains the checkpoint position")
            raise KafkaException(msg.error())
        if msg.offset() != offset:
            raise Unsafe(f"Kafka offset discontinuity: expected {offset}, received {msg.offset()}")
        offset += 1
        if msg.value() is None:
            raise Unsafe("Unexpected tombstone in the ordered CDC stream")
        yield json.loads(msg.value()), offset


def marker(source):
    token = uuid4().hex
    execute(source, f"INSERT INTO {mq(MARKER)} (token) VALUES (%s)", (token,))
    return token


def is_marker(event, token):
    return (event.get("source", {}).get("table") == MARKER
            and event["op"] == "c" and event["after"]["token"] == token)


def anchor(cfg, source, state):
    started = time.monotonic()
    deadline = started + cfg.verification["timeout_seconds"]
    with reader(cfg) as (consumer, offset):
        tokens = set()
        capture = None
        next_marker = started
        for value, end in messages(consumer, offset):
            state.check()
            now = time.monotonic()
            if now >= deadline:
                raise Unavailable("No captured marker before the capture-readiness deadline")
            if capture is None and now >= next_marker:
                tokens.add(marker(source))
                next_marker = now + 1
            if value is None:
                continue
            if value.get("source", {}).get("table") == MARKER and value.get("op") == "c":
                if value["after"]["token"] in tokens:
                    capture = value
            if capture and value.get("status") == "END" and value["id"] == capture["transaction"]["id"]:
                break

    # A published marker is insufficient if Connect has not flushed its source
    # offset. A restart in that window could take a new no-data snapshot.
    captured_gtid = capture["source"]["gtid"]
    if not captured_gtid:
        raise Unsafe("Capture marker is missing its source GTID")
    next_probe = time.monotonic()
    while (now := time.monotonic()) < deadline:
        state.check()
        durable = connector_offset(cfg)
        if durable and durable.get("gtids") and durable.get("file"):
            durable_position = coordinate(durable["file"], durable["pos"])
            if durable_position > location(capture):
                included = select(source, "SELECT GTID_SUBSET(%s, %s) AS included",
                                  (captured_gtid, durable["gtids"]))[0]["included"]
                if included:
                    return end
        if now >= next_probe:
            marker(source)
            next_probe = now + 1
        time.sleep(0.25)
    raise Unavailable("Kafka Connect did not flush a source offset covering the capture marker")


def coordinate(file, position):
    name, sep, number = file.rpartition(".")
    if not sep or not number.isascii() or not number.isdecimal():
        raise Unsafe(f"Unrecognized MySQL binlog filename {file!r}")
    return name, int(number), int(position)


def location(event):
    return coordinate(event["source"]["file"], event["source"]["pos"])


def fingerprint(event):
    source = event["source"]
    fields = [source.get(key) for key in ("file", "pos", "row", "db", "table")]
    fields += [event[key] for key in ("op", "before", "after")]
    return sha256(json.dumps(fields, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


@dataclass
class Transaction:
    id: str
    events: list
    next_offset: int


class Framer:
    def __init__(self, max_events, max_bytes=32 * 1024 * 1024):
        self.id = None
        self.events = {}
        self.limit = max_events
        self.max_bytes = max_bytes
        self.bytes = 0

    def accept(self, value, offset):
        status = value.get("status")
        if status in {"BEGIN", "END"}:
            identity = value["id"]
        elif value.get("op") in {"c", "u", "d"} and value.get("transaction"):
            identity = value["transaction"]["id"]
        else:
            raise Unsafe("Unexpected CDC record or missing transaction metadata")
        if self.id not in {None, identity}:
            raise Unsafe("Interleaved or out-of-order source transactions")
        if status == "BEGIN":
            self.id = identity
            return None
        if status == "END":
            count = int(value["event_count"])
            if self.id is None or count != len(self.events) or any(i not in self.events for i in range(1, count + 1)):
                raise Unsafe(f"Missing events for source transaction {identity}")
            result = Transaction(identity, [self.events[i] for i in range(1, count + 1)], offset)
            self.id = None
            self.events.clear()
            self.bytes = 0
            return result
        if self.id is None:
            raise Unsafe(f"Missing BEGIN for source transaction {identity}")
        ordinal = int(value["transaction"]["total_order"])
        if not 1 <= ordinal <= self.limit:
            raise Unsafe("Source transaction exceeds the configured event bound")
        known = self.events.get(ordinal)
        if known is not None and fingerprint(known) != fingerprint(value):
            raise Unsafe(f"Conflicting CDC event identity {identity}/{ordinal}")
        if known is None:
            self.bytes += len(json.dumps(value, separators=(",", ":")).encode())
            if self.bytes > self.max_bytes:
                raise Unsafe("Source transaction exceeds the configured payload bound")
            self.events[ordinal] = value
        return None
