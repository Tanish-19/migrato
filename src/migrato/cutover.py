from contextlib import ExitStack, contextmanager
import json
from os import getpid
from time import monotonic, sleep, time
from typing import Protocol

from .config import ROUTE_LOCK, Unsafe
from .db import mysql, postgres, select
from .incremental import UntrustedVerification, begin, compare_changed, finish, open_views
from .replay import replay
from .redact import redact
from .state import State
from .stream import marker
from .target import checkpoint, lease, setup
from .verify import sequences, verify_tables
from .worker import launch, prepared, running


class Application(Protocol):
    def fence(self, source, pg, timeout): ...
    def activate(self, pg, cfg, report, interruption): ...


class DemoApplication:
    @contextmanager
    def fence(self, source, pg, timeout):
        deadline = monotonic() + timeout
        while not pg.execute("SELECT pg_try_advisory_lock(72931842)").fetchone()[0]:
            if monotonic() >= deadline:
                raise Unsafe("Timed out acquiring the PostgreSQL writer fence")
            sleep(0.1)
        try:
            result = select(source, "SELECT GET_LOCK(%s,%s) AS acquired",
                            (ROUTE_LOCK, max(0, int(deadline - monotonic()))))
            if result[0]["acquired"] != 1:
                raise Unsafe("Timed out acquiring the MySQL writer fence")
            try:
                yield
            finally:
                if source.is_connected():
                    select(source, "SELECT RELEASE_LOCK(%s)", (ROUTE_LOCK,))
        finally:
            if not pg.closed and not pg.broken:
                pg.execute("SELECT pg_advisory_unlock(72931842)")

    def activate(self, pg, cfg, report, interruption):
        pg.execute("INSERT INTO _migrato.routes (run) VALUES (%s)", (cfg.name,))


def publish_cutover(pg, cfg, adapter, report, interruption):
    adapter.activate(pg, cfg, report, interruption)
    pending_audit = report.get("independent_audit", {}).get("status") == "pending"
    durable_report = {**report, "consistent": False} if pending_audit else report
    pg.execute("""
        UPDATE _migrato.runs SET phase='complete', report=%s::jsonb,
               completed_at=clock_timestamp(), interruption=%s WHERE id=%s
        """, (json.dumps(durable_report), interruption, cfg.name))


def online_verify(cfg, adapter=None):
    adapter = adapter or DemoApplication()
    state = State(cfg)
    restart = running(state.read().get("pid"))
    with mysql(cfg) as source_view, postgres(cfg) as target_view:
        try:
            state.update(pause_requested=True, verification_mode="online", cutover_ready=False)
            state.observe(verification_started=True, verification_failed=False)
            with state.lease(timeout=cfg.verification["fence_timeout_seconds"]):
                with postgres(cfg) as pg, mysql(cfg) as source:
                    setup(pg)
                    with lease(pg, cfg):
                        saved = checkpoint(pg, cfg)
                        if not saved or saved["phase"] != "live":
                            raise Unsafe("Online verification requires a live migration")
                        plan, _, _ = prepared(cfg, pg, source, saved)
                        # Discard the previous generation outside the writer fence.
                        pg.execute("DELETE FROM _migrato.verification WHERE run=%s", (cfg.name,))
                        with adapter.fence(source, pg, cfg.verification["fence_timeout_seconds"]):
                            fenced_at = monotonic()
                            boundary = replay(cfg, pg, plan, saved, state, stop_token=marker(source))
                            with pg.transaction():
                                generation = begin(pg, cfg, checkpoint(pg, cfg), boundary)
                            open_views(source_view, target_view)
                        fence_seconds = monotonic() - fenced_at
            state.update(verification_boundary=boundary, online_tables_done=0, pending_changed_events=0,
                         online_verification_running=True, online_verification_pid=getpid())
            if restart:
                launch(cfg)

            def progress(done, total):
                state.update(online_tables_done=done, online_tables_total=total)

            report = verify_tables(cfg, source_view, target_view, plan, progress=progress)
            report.update(mode="online", boundary=boundary, fence_seconds=fence_seconds)
            with postgres(cfg) as pg:
                finish(pg, cfg, generation, report)
            state.update(verification=report, cutover_ready=report["consistent"], online_fence_seconds=fence_seconds,
                         verification_failed=not report["consistent"])
            return report
        except Exception as exc:
            state.fail("online verification", redact(exc, cfg))
            state.update(cutover_ready=False, verification_failed=True)
            raise
        finally:
            state.update(online_verification_running=False, online_verification_pid=None)


def completed_report(saved):
    report = saved["report"]
    if report.get("independent_audit", {}).get("status") == "pending":
        return {**report, "consistent": False,
                "independent_audit": {"status": "pending", "consistent": False}}
    return report


def authoritative(cfg, activate, adapter=None, *, incremental=True):
    adapter = adapter or DemoApplication()
    state = State(cfg)
    state.update(pause_requested=True)
    with state.lease(timeout=cfg.verification["fence_timeout_seconds"]):
        activation_started = False
        try:
            with postgres(cfg) as pg, mysql(cfg) as source, ExitStack() as audit:
                setup(pg)
                with lease(pg, cfg):
                    saved = checkpoint(pg, cfg)
                    if not saved:
                        raise Unsafe("Initial snapshot has not committed")
                    if saved["phase"] == "complete":
                        state.update(phase="complete", verification=completed_report(saved),
                                     interruption_seconds=saved["interruption"], finished_at=saved["completed_at"].timestamp())
                        return completed_report(saved)
                    plan, _identity, _stream = prepared(cfg, pg, source, saved)
                    state.update(phase="cutover" if activate else "verifying")
                    state.observe(verification_started=True, verification_failed=False,
                                  cutover_started=activate, cutover_failed=False)
                    timings = {}
                    if activate and incremental:
                        audit_source = audit.enter_context(mysql(cfg))
                        audit_target = audit.enter_context(postgres(cfg))
                    acquisition_started = monotonic()
                    with adapter.fence(source, pg, cfg.verification["fence_timeout_seconds"]):
                        fenced_at = monotonic()
                        timings["fence_acquisition_seconds"] = fenced_at - acquisition_started
                        with mysql(cfg) as reader:
                            stage_started = monotonic()
                            token = marker(source)
                            timings["barrier_publish_seconds"] = monotonic() - stage_started
                            stage_started = monotonic()
                            boundary = replay(cfg, pg, plan, saved, state, stop_token=token)
                            timings["barrier_capture_and_drain_seconds"] = monotonic() - stage_started
                            timings["marker_observed_seconds"] = boundary["marker_observed_seconds"]
                            timings["marker_commit_seconds"] = boundary["marker_commit_seconds"]
                            timings["cdc_apply_seconds"] = boundary["cdc_apply_seconds"]
                            timings["kafka_ack_seconds"] = boundary["kafka_ack_seconds"]
                            with pg.transaction():
                                pg.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                                stage_started = monotonic()
                                fallback = None
                                report = None
                                if activate and incremental:
                                    try:
                                        report = compare_changed(cfg, reader, pg, plan, checkpoint(pg, cfg))
                                    except UntrustedVerification as exc:
                                        fallback = str(exc)
                                if report is None:
                                    report = verify_tables(cfg, reader, pg, plan)
                                    report.update(mode="full", fallback_reason=fallback)
                                state.update(verification_mode=report["mode"], changed_keys=report.get("changed_keys"))
                                timings["verification_seconds"] = monotonic() - stage_started
                                report["boundary"] = boundary
                                stage_started = monotonic()
                                report["sequences"] = sequences(reader, pg, plan, activate and report["consistent"])
                                timings["sequence_seconds"] = monotonic() - stage_started
                                report["timings"] = timings
                                state.update(verification=report)
                                if activate and report["consistent"]:
                                    if report["mode"] == "incremental":
                                        views_started = monotonic()
                                        open_views(audit_source, audit_target)
                                        timings["audit_views_seconds"] = monotonic() - views_started
                                        report["independent_audit"] = {"status": "pending"}
                                    activation_started = True
                                    stage_started = monotonic()
                                    publish_cutover(pg, cfg, adapter, report, monotonic() - fenced_at)
                                    timings["activation_seconds"] = monotonic() - stage_started
                                commit_started = monotonic()
                            timings["commit_seconds"] = monotonic() - commit_started
                        release_started = monotonic()
                        # The durable route commits before writers can acquire the fence.
                    timings["fence_release_seconds"] = monotonic() - release_started
                    interruption = monotonic() - fenced_at
                    state.update(cutover_timings=timings)
                    if not activate or not report["consistent"]:
                        state.update(phase="paused", last_error=None, verification=report,
                                     verification_fence_seconds=interruption,
                                     verification_failed=not report["consistent"],
                                     cutover_failed=activate and not report["consistent"])
                        return report
                    state.update(phase="complete", interruption_seconds=interruption,
                                 verification=completed_report({"report": report}),
                                 cutover_started_monotonic=fenced_at, cutover_released_monotonic=fenced_at + interruption,
                                 cutover_ready=False, finished_at=time())
                    if report["mode"] == "incremental":
                        try:
                            independent = verify_tables(cfg, audit_source, audit_target, plan)
                            independent["status"] = "passed" if independent["consistent"] else "mismatch"
                        except Exception as exc:
                            independent = {"status": "error", "error": redact(exc, cfg), "consistent": False}
                        report["independent_audit"] = independent
                        report["consistent"] = independent["consistent"]
                        state.update(verification=report)
                        if not independent["consistent"]:
                            state.fail("post-cutover audit", f"Independent audit {independent['status']}")
                    pg.execute("UPDATE _migrato.runs SET interruption=%s,report=%s::jsonb WHERE id=%s",
                               (interruption, json.dumps(report), cfg.name))
                    return report
        except Exception as exc:
            message = redact(exc, cfg)
            state.fail("cutover" if activate else "verification", message)
            phase = "paused"
            if activation_started:
                # A lost commit response can leave the route committed. Its
                # durable value decides which database receives new writes.
                try:
                    with postgres(cfg) as pg:
                        saved = checkpoint(pg, cfg)
                except Exception:
                    phase = "cutover_pending"
                else:
                    if saved and saved["phase"] == "complete":
                        state.update(phase="complete", verification=completed_report(saved),
                                     interruption_seconds=saved["interruption"], finished_at=saved["completed_at"].timestamp(),
                                     last_error=message)
                        return completed_report(saved)
            state.update(phase=phase, last_error=message, cutover_failed=activate, verification_failed=True)
            raise
