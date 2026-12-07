import csv
from dataclasses import replace
from datetime import datetime, timezone
import json
from pathlib import Path
import platform
import signal
from statistics import median
from subprocess import run, SubprocessError
from threading import Event, Thread
import time
from uuid import uuid4

import yaml

from .config import Unsafe
from .cutover import DemoApplication, authoritative, online_verify, publish_cutover
from .db import execute, mq, mysql, postgres
from .demo import Workload, create_shop, seed
from .redact import redact
from .schema import inspect
from .snapshot import snapshot, source_identity
from .state import State
from .stream import reader, rest
from .target import checkpoint, lease, setup
from .verify import sequences, verify_tables
from .worker import launch, running


def offline(cfg, state):
    adapter = DemoApplication()
    with mysql(cfg) as source, postgres(cfg) as pg:
        setup(pg)
        with lease(pg, cfg), adapter.fence(source, pg, cfg.verification["fence_timeout_seconds"]):
            started = time.monotonic()
            plan = inspect(cfg, source)
            snapshot(cfg, pg, state, plan, source_identity(source), "offline", 0)
            state.observe(phase="verifying")
            with pg.transaction():
                report = verify_tables(cfg, source, pg, plan)
                report["sequences"] = sequences(source, pg, plan, report["consistent"])
                if not report["consistent"]:
                    raise Unsafe("Offline baseline verification failed")
                publish_cutover(pg, cfg, adapter, report, time.monotonic() - started)
        return report, time.monotonic() - started


def wait_until(state, ready, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        data = state.read()
        if ready(data):
            return data
        if data.get("phase") == "failed":
            raise Unsafe(data.get("last_error", "Benchmark migration worker failed"))
        time.sleep(0.05)
    raise Unsafe("Benchmark migration exceeded the configured deadline")


def trial(original, name, mode, output, rows, rate, warmup, recover, sustain=0, on_trial=None):
    import os

    import psutil

    cfg = replace(original, path=output / f"{name}.yml", data={
        **original.data,
        "source": {**original.source, "database": name},
        "target_schema": name, "state_dir": f"{name}-state",
        "include": [], "exclude": [],
        "kafka": {**original.kafka, "namespace": name,
                  "server_id": 100000 + int(uuid4().hex[:6], 16)},
    })
    cfg.path.write_text(yaml.safe_dump(cfg.data, sort_keys=False))
    state = State(cfg)
    if on_trial:
        on_trial(cfg, state, mode)
    setup_cfg = replace(cfg, data={**cfg.data, "source": {**cfg.source, "database": "mysql"}})
    with mysql(setup_cfg) as source:
        execute(source, f"CREATE DATABASE {mq(name)} CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin")
    with mysql(cfg) as source:
        create_shop(source)
        seed(source, rows, cfg.batch_size)

    workload = Workload()
    stop, active = Event(), Event()
    errors, latencies, container_samples, replay_samples = [], [], [], []
    samples, peak_rss, cpu_seconds = [], {}, {}
    child_pid = [None]

    def drive():
        try:
            with mysql(cfg) as source, postgres(cfg) as pg:
                while not stop.is_set():
                    started = time.monotonic()
                    backend = workload.transaction(source, pg, cfg)
                    latencies.append((time.monotonic(), time.monotonic() - started, backend))
                    active.set()
                    stop.wait(max(0, 1 / rate - (time.monotonic() - started)))
        except Exception as exc:
            errors.append(exc)
            active.set()

    def sample():
        processes, cpu_start = {}, {}
        while not stop.is_set():
            data = state.read()
            for pid in (os.getpid(), data.get("pid") or child_pid[0]):
                if not pid:
                    continue
                try:
                    if pid not in processes:
                        processes[pid] = psutil.Process(pid)
                        first = processes[pid].cpu_times()
                        cpu_start[pid] = first.user + first.system
                    proc = processes[pid]
                    usage = proc.cpu_times()
                    peak_rss[pid] = max(peak_rss.get(pid, 0), proc.memory_info().rss)
                    cpu_seconds[pid] = max(0, usage.user + usage.system - cpu_start[pid])
                except psutil.Error:
                    continue
            if data.get("cdc_lag_ms") is not None:
                samples.append(data["cdc_lag_ms"])
                if sustain and (not replay_samples or replay_samples[-1]["offset"] != data.get("cdc_offset")):
                    replay_samples.append({"time": time.monotonic(), "offset": data.get("cdc_offset"),
                                           "backlog": data.get("cdc_lag_records"), "lag_ms": data["cdc_lag_ms"]})
            stop.wait(0.15)

    def sample_containers():
        try:
            containers = run(["docker", "compose", "ps", "-q", "mysql", "postgres", "kafka", "connect"],
                             capture_output=True, text=True, check=True, timeout=8).stdout.split()
            while containers and not stop.is_set():
                started = time.monotonic()
                result = run(["docker", "stats", "--no-stream", "--format", "{{json .}}", *containers],
                             capture_output=True, text=True, check=True, timeout=8)
                container_samples.append({"elapsed": time.monotonic() - started,
                                          "containers": [json.loads(line) for line in result.stdout.splitlines()]})
                stop.wait(2)
        except (OSError, SubprocessError):
            return

    writer = Thread(target=drive, daemon=True)
    sampler = Thread(target=sample, daemon=True)
    writer.start()
    sampler.start()
    resources = Thread(target=sample_containers, daemon=True)
    resources.start()
    recovery_seconds = None
    sustained = None
    online_report = None
    try:
        if not active.wait(15) or errors:
            raise Unsafe(f"Benchmark workload failed to start: {errors}")
        time.sleep(warmup)
        if mode == "offline":
            state.observe(started=time.time())
        start = time.monotonic()
        if mode == "offline":
            report, interruption = offline(cfg, state)
        else:
            child_pid[0] = launch(cfg)
            timeout = cfg.verification["timeout_seconds"] * 3
            wait_until(state, lambda data: data.get("cdc_offset") is not None and data.get("cdc_events", 0) > 0,
                       timeout)
            if recover:
                killed = time.monotonic()
                os.kill(child_pid[0], signal.SIGKILL)
                wait_until(state, lambda data: not running(data.get("pid")), 15)
                with postgres(cfg) as pg:
                    before = checkpoint(pg, cfg)["applied"]
                child_pid[0] = launch(cfg)
                wait_until(state, lambda data: data.get("cdc_events", 0) > before, timeout)
                recovery_seconds = time.monotonic() - killed
            if mode == "online":
                online_report = online_verify(cfg)
                if not online_report["consistent"]:
                    raise Unsafe("Online baseline comparison failed")
            if sustain:
                from confluent_kafka import TopicPartition

                anchor_offset = online_report["boundary"]["offset"] if online_report else -1
                wait_until(state, lambda data: data.get("phase") == "live"
                           and (data.get("cdc_offset") or 0) > anchor_offset
                           and data.get("cdc_lag_ms") is not None, timeout)
                stop.wait(3)
                partition = TopicPartition(cfg.stream, 0)
                with postgres(cfg) as meter, reader(cfg) as (probe, _):
                    before = checkpoint(meter, cfg)
                    backlog_start = probe.get_watermark_offsets(partition, timeout=8)[1] - before["next_offset"]
                    lag_start = state.read().get("cdc_lag_ms")
                    window_start = time.monotonic()
                    stop.wait(sustain)
                    window_end = time.monotonic()
                    after = checkpoint(meter, cfg)
                    backlog_end = probe.get_watermark_offsets(partition, timeout=8)[1] - after["next_offset"]
                    after_status = state.read()
                window_seconds = window_end - window_start
                sustained = {
                    "seconds": window_seconds,
                    "source_commits_per_second": sum(window_start <= end < window_end and backend == "mysql"
                                                     for end, _, backend in latencies) / window_seconds,
                    "applied_events_per_second": (after["applied"] - before["applied"]) / window_seconds,
                    "backlog_start": backlog_start, "backlog_end": backlog_end,
                    "lag_start_ms": lag_start, "lag_end_ms": after_status.get("cdc_lag_ms"),
                    "durable_endpoint_measurements": True,
                    "samples": [{**sample, "time": sample["time"] - window_start} for sample in replay_samples
                                if window_start <= sample["time"] <= window_end],
                    "verification_refreshed": False,
                }
                if mode == "online" and after_status.get("pending_changed_events", 0) >= 15000:
                    online_report = online_verify(cfg)
                    if not online_report["consistent"]:
                        raise Unsafe("Refreshed online comparison failed")
                    sustained["verification_refreshed"] = True
            report = authoritative(cfg, True, incremental=mode == "online")
            if mode == "online" and report["mode"] != "incremental":
                raise Unsafe(f"Online benchmark fell back to full verification: {report['fallback_reason']}")
            interruption = state.read()["interruption_seconds"]
        elapsed = time.monotonic() - start
        if mode == "offline":
            state.update(phase="complete", verification={**report, "mode": "full"},
                         interruption_seconds=interruption, finished_at=time.time())
        deadline = time.monotonic() + 8
        while workload.targets["postgres"] == 0 and not errors and time.monotonic() < deadline:
            time.sleep(0.05)
        if errors:
            raise errors[0]
        if not report["consistent"] or not workload.targets["postgres"]:
            raise Unsafe("Benchmark failed consistency or post-cutover writer checks")
        with postgres(cfg) as pg:
            saved = checkpoint(pg, cfg)
        migration_state = state.read()
        offline_fence_start = start + elapsed - interruption
        cutover_start = migration_state.get("cutover_started_monotonic", offline_fence_start)
        cutover_release = migration_state.get("cutover_released_monotonic", start + elapsed)
        boundary = saved["snapshot"].get("boundary_timing", {})
        def max_overlap(begins, ends):
            return max((duration for completed, duration, _ in latencies
                        if completed > begins and completed - duration < ends), default=None)

        write_latencies = [latency for end, latency, _ in latencies if start <= end - latency <= cutover_release]
        copied = sum(saved["snapshot"]["rows"].values())
        seconds = saved["snapshot"]["seconds"]
        measured = {
            "mode": mode, "seed_rows": rows, "snapshot_rows": copied, "snapshot_seconds": seconds,
            "snapshot_rows_per_second": copied / seconds, "end_to_end_seconds": cutover_release - start,
            "return_after_audit_seconds": elapsed,
            "write_interruption_seconds": interruption, "cdc_events": saved["applied"],
            "cdc_events_per_second": state.read().get("cdc_events_per_second"),
            "peak_sampled_cdc_lag_ms": max(samples) if samples else None,
            "peak_per_process_rss_bytes": max(peak_rss.values(), default=0),
            "python_process_cpu_seconds": sum(cpu_seconds.values()),
            "recovery_seconds": recovery_seconds, "consistent": report["consistent"],
            "source_transactions": workload.targets["mysql"], "target_transactions": workload.targets["postgres"],
            "schema": name,
            "snapshot_boundary": saved["snapshot"].get("boundary_timing"),
            "cutover_timings": report.get("timings"),
            "online_verification_seconds": online_report["seconds"] if online_report else None,
            "online_fence_seconds": online_report["fence_seconds"] if online_report else None,
            "final_verification_seconds": report["seconds"],
            "independent_audit_seconds": report.get("independent_audit", {}).get("seconds"),
            "changed_keys": report.get("changed_keys"),
            "write_latency_median_seconds": median(write_latencies) if write_latencies else None,
            "write_latency_max_seconds": max(write_latencies, default=None),
            "boundary_overlap_max_write_seconds": max_overlap(boundary.get("requested_monotonic", 0),
                                                               boundary.get("released_monotonic", 0)),
            "cutover_overlap_max_write_seconds": max_overlap(cutover_start, cutover_release),
            "failed_writes": len(errors), "sampled_writes": len(write_latencies),
            "sustained": sustained, "container_samples": list(container_samples),
        }
        state.observe(benchmark={key: value for key, value in measured.items()
                                 if key not in {"container_samples", "sustained"}})
        return measured
    finally:
        stop.set()
        state.update(pause_requested=True)
        writer.join(timeout=12)
        sampler.join(timeout=2)
        if mode != "offline":
            try:
                rest(cfg, f"/connectors/{cfg.name}/stop", method="PUT", missing=True)
            except (Unsafe, RuntimeError):
                pass


def benchmark(cfg, rows, output, rate, warmup, recovery, trials=1, modes=("offline", "live", "online"), sustain=0,
              *, on_trial=None):
    output = Path(output).resolve()
    output.mkdir(parents=True, exist_ok=True)
    stamp = uuid4().hex[:10]
    started_at = datetime.now(timezone.utc).isoformat()
    results = []
    result = {
        "started_at": started_at, "platform": platform.platform(), "python": platform.python_version(),
        "seed_rows": rows, "offered_transactions_per_second": rate, "warmup_seconds": warmup,
        "batch_size": cfg.batch_size, "snapshot_workers": cfg.workers,
        "worker_termination_in_live_trial": recovery, "requested_trials": trials, "trials": results,
    }
    for index in range(trials):
        # Rotate ordering to reduce systematic warm-cache effects.
        order = modes[index % len(modes):] + modes[:index % len(modes)]
        for mode in order:
            try:
                measured = trial(cfg, f"bench_{stamp}_{index}_{mode}", mode, output, rows, rate, warmup,
                                 recovery and mode != "offline", sustain, on_trial)
                results.append({**measured, "trial": index + 1})
            except Exception as exc:
                result["failure"] = {"trial": index + 1, "mode": mode, "error": redact(exc, cfg)}
                raise
            finally:
                (output / f"{stamp}.json").write_text(json.dumps(result, indent=2) + "\n")
                if results:
                    with (output / f"{stamp}.csv").open("w", newline="") as handle:
                        writer = csv.DictWriter(handle, fieldnames=list(results[0]))
                        writer.writeheader()
                        writer.writerows({key: json.dumps(value) if isinstance(value, (dict, list)) else value
                                         for key, value in row.items()} for row in results)
    lines = ["# Migrato benchmark", "", f"Seeded {rows:,} rows per trial at an offered {rate:g} transactions/s.",
             "", "| Mode | Snapshot (s) | End-to-end (s) | Writer fence (s) | Consistent |",
             "| --- | ---: | ---: | ---: | --- |"]
    for row in results:
        lines.append(f"| {row['mode']} | {row['snapshot_seconds']:.3f} | {row['end_to_end_seconds']:.3f} | "
                     f"{row['write_interruption_seconds']:.3f} | {row['consistent']} |")
    (output / f"{stamp}.md").write_text("\n".join(lines) + "\n")
    return result
