import base64
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import json

from .config import Unsafe
from .db import mq
from .schema import BINARY, INTS, TEXT

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)


def source_columns(table):
    return ", ".join(f"CAST({mq(c.name)} AS CHAR)" if c.mysql in {"date", "datetime", "timestamp"}
                     else mq(c.name) for c in table.columns)


def convert(column, value, cdc=False):
    if value is None:
        if not column.nullable:
            raise Unsafe(f"Unexpected NULL in {column.name}")
        return None
    kind = column.mysql
    if kind == "date":
        if cdc:
            return EPOCH.date() + timedelta(days=value)
        return date.fromisoformat(value) if isinstance(value, str) else value
    if kind in {"datetime", "timestamp"}:
        if cdc and kind == "datetime":
            unit = 1 if column.precision and column.precision > 3 else 1000
            return (EPOCH + timedelta(microseconds=value * unit)).replace(tzinfo=None)
        if isinstance(value, str):
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if kind == "timestamp" and value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        return value
    if kind == "decimal":
        if cdc:
            # Debezium is configured with decimal.handling.mode=string.
            return Decimal(value)
        return value
    if kind in BINARY:
        return base64.b64decode(value, validate=True) if cdc else bytes(value)
    if kind == "json":
        if not isinstance(value, str):
            raise Unsafe(f"Expected JSON text in {column.name}")
        return value
    if kind in TEXT and "\x00" in value:
        raise Unsafe(f"PostgreSQL text cannot represent NUL in {column.name}")
    return value


def decimal_text(value):
    if not value:
        return "0"
    text = format(value, "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


def json_tree(value):
    if isinstance(value, dict):
        return ["object", [[key, json_tree(item)] for key, item in sorted(value.items())]]
    if isinstance(value, list):
        return ["array", [json_tree(item) for item in value]]
    if isinstance(value, Decimal):
        return ["number", decimal_text(value)]
    return value


def canonical(column, value):
    if value is None:
        return None
    if column.mysql in INTS:
        return int(value)
    if column.mysql == "json":
        return json_tree(json.loads(value, parse_float=Decimal, parse_int=Decimal))
    if isinstance(value, Decimal):
        return decimal_text(value)
    if isinstance(value, bytes):
        return base64.b64encode(value).decode("ascii")
    if isinstance(value, datetime):
        if value.tzinfo:
            value = value.astimezone(timezone.utc)
        return value.isoformat(timespec="microseconds")
    if isinstance(value, date):
        return value.isoformat()
    return value
