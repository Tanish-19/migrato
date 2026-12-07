from dataclasses import dataclass
from pathlib import Path
import os
import re

import yaml

MARKER = "_migrato_barrier"
META = "_migrato"
ROUTE_LOCK = "migrato-demo-writers"


class Unsafe(RuntimeError):
    """An invariant failed and automatic retry would not resolve it."""


@dataclass(frozen=True)
class Config:
    path: Path
    data: dict

    def __getattr__(self, name):
        try:
            return self.data[name]
        except KeyError as exc:
            raise AttributeError(name) from exc

    @property
    def state(self):
        return self.path.parent / self.state_dir

    @property
    def stream(self):
        return f"{self.kafka['namespace']}.ordered"

    @property
    def name(self):
        return self.kafka["namespace"]

    def credentials(self, side):
        settings = dict(self.data[side])
        variable = settings.pop("password_env")
        if variable not in os.environ:
            raise Unsafe(f"Set the environment variable {variable}")
        return {**settings, "password": os.environ[variable]}


def load(path):
    from importlib.resources import files

    path = Path(path).resolve()
    if not path.exists():
        raise Unsafe(f"Configuration unavailable at {path}. Run migrato init.")
    env = path.parent / ".env"
    if env.is_file():
        for line in env.read_text().splitlines():
            key, equal, value = line.strip().partition("=")
            if equal and key.isidentifier():
                os.environ.setdefault(key, value.strip().strip("\"'"))
    defaults = yaml.safe_load(files("migrato").joinpath("example.yml").read_text())
    overrides = yaml.safe_load(path.read_text()) or {}
    if not isinstance(overrides, dict):
        raise Unsafe("Configuration must be a YAML mapping")

    def merge(base, updates):
        for key, value in updates.items():
            if key not in base:
                raise Unsafe(f"Unknown configuration setting {key}")
            if isinstance(base[key], dict):
                if not isinstance(value, dict):
                    raise Unsafe(f"{key} must be a YAML mapping")
                merge(base[key], value)
            else:
                base[key] = value

    merge(defaults, overrides)
    cfg = Config(path, defaults)
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,80}", cfg.name):
        raise Unsafe("kafka.namespace must contain 1–80 ASCII letters, digits, underscores or hyphens")
    if cfg.target_schema in {"public", META, "information_schema"} or cfg.target_schema.startswith("pg_"):
        raise Unsafe("Use a dedicated target schema")
    for key in ("batch_size", "snapshot_batch_bytes", "workers", "max_transaction_events", "max_transaction_bytes"):
        if type(defaults[key]) is not int or defaults[key] < 1:
            raise Unsafe(f"{key} must be a positive integer")
    if MARKER in cfg.include:
        raise Unsafe(f"{MARKER} is reserved for migration barriers")
    if cfg.workers > 16 or cfg.kafka["retention_ms"] <= 0:
        raise Unsafe("Use at most 16 snapshot workers and positive Kafka retention")
    return cfg
