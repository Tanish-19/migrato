from dataclasses import dataclass, field
from importlib.resources import files
from pathlib import Path
import os
import re

import yaml
from dotenv import dotenv_values

MARKER = "_migrato_barrier"
META = "_migrato"
ROUTE_LOCK = "migrato-demo-writers"
DEFAULT_CONFIG = "migrato.yml"
COMPOSE_FILE = "docker-compose.yml"


class Unsafe(RuntimeError):
    """An invariant failed and automatic retry would not resolve it."""


def ancestors(directory):
    directory = directory.resolve()
    return (directory, *directory.parents)


def project_root(directory):
    for parent in ancestors(directory):
        if (parent / COMPOSE_FILE).is_file() and (parent / "configs/example.yml").is_file():
            return parent
    return None


def discover(directory, *, create=False):
    root = project_root(directory)
    for parent in ancestors(directory):
        candidate = parent / DEFAULT_CONFIG
        if candidate.is_file() or candidate.is_symlink():
            return candidate
        if parent == root:
            break
    if root and not create:
        return root / "configs/example.yml"
    return (root or directory) / DEFAULT_CONFIG


def read_env(path):
    if not path.is_file():
        return {}
    return {key: value for key, value in dotenv_values(path, interpolate=False).items() if value is not None}


def config_env(path):
    root = project_root(path.parent)
    shared = read_env(root / ".env") if root and root != path.parent else {}
    return {**shared, **read_env(path.parent / ".env")}


def example_text():
    return files("migrato").joinpath("example.yml").read_text()


@dataclass(frozen=True)
class Config:
    path: Path
    data: dict
    env: dict = field(default_factory=dict, repr=False, compare=False)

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
        password = os.environ.get(variable, self.env.get(variable))
        if password is None:
            raise Unsafe(f"Set the environment variable {variable}")
        return {**settings, "password": password}

    def worker_env(self):
        passwords = {self.data[side]["password_env"] for side in ("source", "target")}
        return {**{key: self.env[key] for key in passwords if key in self.env}, **os.environ}


def load(path=None):
    path = Path(path if path is not None else discover(Path.cwd())).absolute()
    if not path.exists():
        raise Unsafe(f"Configuration unavailable at {path}. Run migrato init.")
    # Keep state paths relative to the resolved YAML, as in existing deployments.
    resolved = path.resolve()
    env = config_env(resolved)
    if resolved.parent != path.parent:
        env.update(config_env(path))
    path = resolved
    defaults = yaml.safe_load(example_text())
    try:
        overrides = yaml.safe_load(path.read_text()) or {}
    except yaml.YAMLError:
        raise Unsafe(f"Invalid YAML configuration at {path}") from None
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
    cfg = Config(path, defaults, env)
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
