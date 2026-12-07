from contextlib import contextmanager
import fcntl
import os
from pathlib import Path
from secrets import token_urlsafe
import subprocess

import psutil

from .config import COMPOSE_FILE, Unsafe, read_env

SERVICES = ("mysql", "postgres", "kafka", "connect")
PASSWORDS = {"mysql": "MYSQL_ROOT_PASSWORD", "postgres": "POSTGRES_PASSWORD"}
ACTIVE_COMMANDS = {"_worker", "start", "resume", "verify", "cutover", "benchmark", "demo"}


def write_new(path, content, mode=0o600):
    path.parent.mkdir(parents=True, exist_ok=True)
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, mode), "w") as handle:
        handle.write(content)


def append_credentials(path, credentials):
    if not credentials:
        return
    with os.fdopen(os.open(path, os.O_RDWR | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW, 0o600), "a+") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        existing = read_env(path)
        if any(key in existing for key in credentials):
            raise Unsafe(f"Credential settings in {path} changed. Retry the command.")
        os.fchmod(handle.fileno(), os.fstat(handle.fileno()).st_mode & 0o700)
        handle.seek(0, os.SEEK_END)
        if handle.tell():
            handle.write("\n")
        for key, value in credentials.items():
            quoted = value.replace("\\", "\\\\").replace("'", "\\'")
            handle.write(f"{key}='{quoted}'\n")


def docker(root, *args, capture=False):
    try:
        return subprocess.run(["docker", *args], cwd=root, check=True, text=True,
                              capture_output=capture).stdout
    except FileNotFoundError:
        raise Unsafe("Install Docker with Docker Compose v2 and start its daemon.") from None
    except subprocess.CalledProcessError:
        raise Unsafe("Docker command failed. Check the Docker daemon and Compose project.") from None


def compose(root, *args, capture=False):
    return docker(root, "compose", "--project-directory", str(root), "-f", str(root / COMPOSE_FILE),
                  *args, capture=capture)


def bootstrap_credentials(root):
    path = root / ".env"
    settings = {**read_env(path), **os.environ}
    missing = {service: key for service, key in PASSWORDS.items() if key not in settings}
    for key in PASSWORDS.values():
        if key in settings and not settings[key]:
            raise Unsafe(f"{key} is empty. Supply the existing local database password.")
    if missing:
        project = settings.get("COMPOSE_PROJECT_NAME", "migrato")
        for service, key in missing.items():
            project_label = f"label=com.docker.compose.project={project}"
            volumes = docker(root, "volume", "ls", "-q", "--filter", project_label, "--filter",
                             f"label=com.docker.compose.volume={service}", capture=True)
            containers = docker(root, "ps", "-aq", "--filter", project_label, "--filter",
                                f"label=com.docker.compose.service={service}", capture=True)
            if volumes.strip() or containers.strip():
                raise Unsafe(f"Existing local {service} storage found. Supply its existing {key} before setup.")
        append_credentials(path, {key: token_urlsafe(32) for key in missing.values()})


@contextmanager
def lifecycle_lock(root, *, exclusive):
    directory = root / ".migrato"
    directory.mkdir(mode=0o700, exist_ok=True)
    with (directory / "local-stack.lock").open("a") as handle:
        try:
            mode = fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH
            fcntl.flock(handle, mode | fcntl.LOCK_NB)
        except BlockingIOError:
            raise Unsafe("A Migrato migration or local stack operation is active. Pause the worker and wait for it to exit.") from None
        yield


def active_processes():
    """Recognize CLI processes, including workers using a config outside this checkout."""
    for process in psutil.process_iter(["cmdline", "status"]):
        if process.pid == os.getpid() or process.info["status"] == psutil.STATUS_ZOMBIE:
            continue
        args = process.info["cmdline"] or []
        if not args:
            continue
        if Path(args[0]).name == "migrato":
            args = args[1:]
        elif Path(args[0]).name.startswith("python") and args[1:3] == ["-m", "migrato"]:
            args = args[3:]
        elif Path(args[0]).name.startswith("python") and len(args) > 1 and Path(args[1]).name == "migrato":
            args = args[2:]
        else:
            continue
        if args and args[0] in {"-c", "--config"}:
            args = args[2:]
        elif args and args[0].startswith(("--config=", "-c")):
            args = args[1:]
        if args and args[0] in ACTIVE_COMMANDS and "--help" not in args:
            yield process.pid


def active_database_locks(root):
    if not compose(root, "ps", "--status", "running", "-q", "postgres", capture=True).strip():
        return False
    # Engine migration leases use the bigint advisory lock form (objsubid=1).
    sql = "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype='advisory' AND objsubid=1 AND granted)"
    result = compose(root, "exec", "-T", "postgres", "psql", "-XAt", "-v", "ON_ERROR_STOP=1",
                     "-U", "migrato", "-d", "migrato", "-c", sql, capture=True).strip()
    if result not in {"t", "f"}:
        raise Unsafe("Could not check local PostgreSQL for active migrations.")
    return result == "t"
