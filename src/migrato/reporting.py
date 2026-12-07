from datetime import datetime, timezone
from enum import Enum
from html import escape
from io import BytesIO
import json
import os
from pathlib import Path
import re
from tempfile import NamedTemporaryFile
import time

from .config import Unsafe
from .monitor import active, outcome, shown, snapshot_metrics, stage_statuses, volume


class ReportFormat(str, Enum):
    html = "html"
    pdf = "pdf"
    json = "json"
    markdown = "markdown"


def timestamp(value):
    return datetime.fromtimestamp(value, timezone.utc).isoformat(timespec="seconds") if value is not None else None


def only(data, *fields):
    return {field: data[field] for field in fields if field in data}


def migration_report(run):
    data, failures = run.read()
    meta = run.metadata
    result = data.get("verification") or {}
    audit = result.get("independent_audit") or {}
    # Final full/audit views take precedence. Incremental key counts and the
    # online baseline are not presented as current full-table counts.
    final = data.get("phase") == "complete"
    counts = audit.get("tables") or result.get("tables", {})
    origin = ("Independent audit" if audit.get("tables") else
              "Online baseline" if result.get("mode") == "online" else "Full comparison")
    snapshot, estimates, copied, _, seconds, bytes_by_table, committed = snapshot_metrics(data)
    rows = []
    for name in dict.fromkeys((*estimates, *snapshot, *counts)):
        comparison = only(counts.get(name, {}), "source_rows", "target_rows", "source_sha256",
                          "target_sha256", "missing", "extra", "changed", "keys_checked")
        rows.append({"table": name, "snapshot_rows": snapshot.get(name),
                     "copy_payload_bytes": bytes_by_table.get(name) if bytes_by_table is not None else None,
                     "source_rows": comparison.get("source_rows"), "target_rows": comparison.get("target_rows"),
                     "count_basis": origin if "source_rows" in comparison else None,
                     "source_sha256": comparison.get("source_sha256"), "target_sha256": comparison.get("target_sha256"),
                     **only(comparison, "missing", "extra", "changed", "keys_checked")})
    now = time.time()
    started = data.get("started")
    ended = data.get("finished_at")
    observed_end = ended or (data.get("phase_at") if not active(data) else None) or now
    elapsed = max(0, observed_end - started) if started else None
    benchmark = data.get("benchmark", {})
    timings = result.get("timings") or {}
    verification = {**only(result, "mode", "consistent", "seconds", "changed_keys", "foreign_keys",
                            "fence_seconds"),
                    "recorded_discrepancies": len(result["discrepancies"]) if "discrepancies" in result else None,
                    "sequences_ready": (sum(item.get("ready") is True for item in result["sequences"])
                                        if "sequences" in result else None),
                    "sequences_checked": len(result["sequences"]) if "sequences" in result else None,
                    "independent_audit": only(audit, "status", "consistent", "seconds")}
    status = outcome(data)
    if status == "Completed":
        conclusion = "The target route was committed and the recorded verification passed."
    elif final:
        conclusion = "The target route was committed. Review the recorded verification and independent audit before accepting the migration."
    elif data.get("phase") == "cutover_pending":
        conclusion = "Cutover outcome is unresolved. Check the durable route before redirecting writers."
    elif status == "Failed":
        conclusion = "The run recorded a failure. Review the stage, verification results and sanitized worker logs."
    else:
        conclusion = "The run has no recorded completed cutover. Measurements describe the latest available state."
    operation_counts = data.get("cdc_observed_operations") if data.get("cdc_operations_complete") else None
    return {
        "report_version": 1,
        "run_id": run.id, "namespace": meta["namespace"], "kind": meta["kind"], "mode": meta.get("mode"),
        "status": status, "phase": data.get("phase"), "registered_at": timestamp(run.registered_at),
        "started_at": timestamp(started), "finished_at": timestamp(ended),
        "last_phase_at": timestamp(data.get("phase_at")), "generated_at": timestamp(now),
        "executive_summary": f"{status}. " + conclusion,
        "databases": meta["databases"], "stages": stage_statuses(data, meta.get("mode")),
        "schema": {**data.get("schema_plan", {}), "snapshot_committed": committed},
        "tables": rows,
        "snapshot": {"rows_copied": copied, "rows_committed": copied if committed else None,
                     "copy_payload_bytes": sum(bytes_by_table.values()) if bytes_by_table is not None else None,
                     "seconds": seconds, "rows_per_second": copied / seconds if seconds and copied is not None else None},
        "timing": {"run_elapsed_seconds": elapsed,
                   "total_to_cutover_seconds": benchmark.get("end_to_end_seconds", elapsed if final else None),
                   "snapshot_seconds": seconds,
                   "cdc_final_catchup_seconds": timings.get("barrier_capture_and_drain_seconds") if final else None,
                   "last_verification_drain_seconds": timings.get("barrier_capture_and_drain_seconds"),
                   "writer_interruption_seconds": data.get("interruption_seconds"),
                   "verification_fence_seconds": benchmark.get("online_fence_seconds",
                                                               data.get("online_fence_seconds", result.get("fence_seconds"))),
                   "independent_audit_seconds": audit.get("seconds"),
                   "benchmark_return_after_audit_seconds": benchmark.get("return_after_audit_seconds")},
        "cdc": {"captured_row_events": None, "kafka_records_since_anchor": data.get("cdc_captured_records"),
                "applied_row_events": data.get("cdc_events"),
                "inserts": operation_counts.get("c", 0) if operation_counts is not None else None,
                "updates": operation_counts.get("u", 0) if operation_counts is not None else None,
                "deletes": operation_counts.get("d", 0) if operation_counts is not None else None,
                "operation_totals_complete": data.get("cdc_operations_complete"),
                "last_row_lag_ms": data.get("cdc_last_row_lag_ms"),
                "peak_sampled_lag_ms": benchmark.get("peak_sampled_cdc_lag_ms"),
                "pending_kafka_records": data.get("cdc_lag_records"),
                "checkpoint_next_offset": data.get("cdc_offset"),
                "synchronized_through_final_marker": True if final and timings.get("barrier_capture_and_drain_seconds") is not None else None},
        "verification": verification,
        "recovery": {"errors": data.get("errors"), "retries": data.get("retries"),
                     "failed_records": None, "worker_launches": data.get("launches"),
                     "failed_workload_writes": benchmark.get("failed_writes"),
                     "measured_recovery_seconds": benchmark.get("recovery_seconds"),
                     "failures": [{"time": timestamp(t), "stage": stage} for t, stage in failures]},
        "cutover": {"route_committed": True if final else None if data.get("phase") == "cutover_pending" else False,
                    "measured_write_unavailability_seconds": data.get("interruption_seconds"),
                    "post_cutover_workload_commits": benchmark.get("target_transactions"),
                    "timings": {name: value for name, value in timings.items() if name.endswith("_seconds")}},
        "environment": meta["environment"],
        "conclusion": conclusion,
    }


def readable(value):
    if value is None:
        return "N/A"
    if isinstance(value, bool):
        return "Yes" if value else "No"
    if isinstance(value, float):
        return shown(value, ",.3f")
    if isinstance(value, int):
        return f"{value:,}"
    if isinstance(value, list):
        return ", ".join(map(str, value)) or "None recorded"
    if isinstance(value, dict):
        return ", ".join(f"{key.replace('_', ' ')} = {readable(item)}" for key, item in value.items()) or "N/A"
    return str(value)


def details(mapping):
    return [(key.replace("_", " ").capitalize(), readable(value)) for key, value in mapping.items()]


def sections(report):
    databases = report["databases"]
    return [
        ("Run details", ("Field", "Recorded value"), details(only(report, "run_id", "namespace", "kind", "mode", "status",
                                                                 "phase", "registered_at", "started_at", "finished_at",
                                                                 "last_phase_at", "generated_at"))),
        ("Source and target", ("Endpoint", "Configuration"), [
            (side.title(), f"{value['engine']} · {value['host']}:{value['port']} / {value['database']}")
            for side, value in databases.items() if side in {"source", "target"}
        ] + [("Target schema", databases["target_schema"])]),
        ("Stage status", ("Stage", "State"), list(report["stages"].items())),
        ("Schema and snapshot", ("Measurement", "Value"), details(report["schema"]) + [
            ("Rows copied", readable(report["snapshot"]["rows_copied"])),
            ("Rows committed", readable(report["snapshot"]["rows_committed"])),
            ("PostgreSQL COPY payload", volume(report["snapshot"]["copy_payload_bytes"])),
            ("Rows per second", readable(report["snapshot"]["rows_per_second"])),
        ]),
        ("Table counts", ("Table", "Snapshot", "Source", "Target", "COPY volume", "Count basis"), [
            (row["table"], readable(row["snapshot_rows"]), readable(row["source_rows"]), readable(row["target_rows"]),
             volume(row["copy_payload_bytes"]), readable(row["count_basis"])) for row in report["tables"]]),
        ("Measured durations", ("Measurement", "Seconds"), details(report["timing"])),
        ("CDC and synchronization", ("Measurement", "Value"), details(report["cdc"])),
        ("Verification and integrity", ("Check", "Value"), details(report["verification"])),
        ("Table checksums and differences", ("Table", "Source SHA-256", "Target SHA-256", "Missing", "Extra", "Changed"), [
            (row["table"], readable(row["source_sha256"]), readable(row["target_sha256"]),
             readable(row.get("missing")), readable(row.get("extra")), readable(row.get("changed"))) for row in report["tables"]]),
        ("Errors and recovery", ("Measurement", "Value"), details(
            {key: value for key, value in report["recovery"].items() if key != "failures"})),
        ("Recorded failure history", ("UTC time", "Stage"), [
            (event["time"], event["stage"]) for event in report["recovery"]["failures"]]),
        ("Cutover", ("Measurement", "Value"), details(report["cutover"])),
        ("System and environment", ("Measurement", "Value"), details(report["environment"])),
    ]


def charts(report):
    times = report["timing"]
    return [
        ("Performance · measured seconds", [
            (label, times[key], ".3f") for label, key in (
                ("Snapshot", "snapshot_seconds"), ("Final CDC drain", "cdc_final_catchup_seconds"),
                ("Writer interruption", "writer_interruption_seconds"), ("Total to cutover", "total_to_cutover_seconds"))
            if times[key] is not None]),
        ("Table-wise snapshot rows copied", [
            (item["table"], item["snapshot_rows"], ",d") for item in report["tables"] if item["snapshot_rows"] is not None]),
    ]


NOTES = ("COPY volume measures serialized PostgreSQL payload bytes and excludes CDC, protocol overhead and storage size. "
         "Snapshot statistics may describe an uncommitted attempt. Duration bars use independent scales and can overlap. "
         "Kafka record counts include transaction frames and markers. Writer interruption measures the held application fence.")


def html_report(report):
    def tag(name, value):
        return f"<{name}>{escape(str(value))}</{name}>"

    blocks = []
    for title, headers, rows in sections(report):
        header = "".join(tag("th", field) for field in headers)
        body = "".join(f"<tr>{''.join(tag('td', cell) for cell in row)}</tr>" for row in rows)
        blocks.append(f"<section>{tag('h2', title)}" + (
            f'<div class="scroll"><table><thead><tr>{header}</tr></thead><tbody>{body}</tbody></table></div>'
            if rows else "<p>N/A</p>") + "</section>")
    for title, values in charts(report):
        highest = max((value for _, value, _ in values), default=0) or 1
        bars = "".join(f'<div class="chart"><span>{escape(label)}</span><meter min="0" max="{highest}" value="{value}"></meter>'
                       f'<span>{format(value, spec)}</span></div>' for label, value, spec in values)
        blocks.append(f"<section>{tag('h2', title)}{bars or '<p>N/A</p>'}</section>")
    return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Migrato migration report</title><style>
:root {{color-scheme:light;--ink:#14263c;--muted:#52657b;--accent:#0b746e;--line:#dae4ed}}
* {{box-sizing:border-box}} body {{margin:0;background:#edf3f7;color:var(--ink);font:16px/1.5 system-ui,sans-serif}}
main {{width:min(1120px,100%);margin:auto;padding:clamp(14px,4vw,40px)}}
header {{background:#14263c;color:white;border-radius:16px;padding:clamp(20px,5vw,46px);margin-bottom:20px}}
h1 {{font-size:clamp(28px,5vw,50px);line-height:1.12;margin:0 0 15px}} header p {{margin:5px 0;color:#d9e8f2}}
section {{padding:clamp(14px,3vw,26px);margin:0 0 14px;background:white;border:1px solid var(--line);border-radius:12px}}
h2 {{font-size:1.2rem;margin:0 0 12px}} .scroll {{overflow:auto}} table {{border-collapse:collapse;width:100%}}
th,td {{text-align:left;padding:9px 13px;border-bottom:1px solid var(--line);overflow-wrap:anywhere}}
th {{background:#e9f4f2;color:#174844}} td {{font-size:.9rem}} tr:last-child td {{border:0}}
.chart {{display:grid;grid-template-columns:minmax(115px,1fr) minmax(65px,2fr) auto;gap:12px;align-items:center;margin:8px 0}}
.chart span {{overflow-wrap:anywhere}} meter {{width:100%;accent-color:var(--accent)}} footer {{color:var(--muted)}}
@media print {{body {{background:white}} section {{break-inside:avoid}} header {{background:white;color:black}} header p {{color:black}}}}
</style></head><body><main><header><h1>Migrato migration report</h1>
{tag("p", report["run_id"])}<h2>Executive summary</h2>{tag("p", report["executive_summary"])}</header>
{''.join(blocks)}<section><h2>Conclusion</h2>{tag("p", report["conclusion"])}</section><footer>{tag("p", NOTES)}</footer>
</main></body></html>"""


def markdown_report(report):
    def cell(value):
        return escape(str(value)).replace("|", "&#124;").replace("\n", " ")

    lines = ["# Migrato migration report", "", "## Executive summary", "", report["executive_summary"]]
    for title, fields, rows in sections(report):
        lines.extend(["", f"## {title}", ""])
        if not rows:
            lines.append("N/A")
            continue
        for row in (fields, ("---",) * len(fields), *rows):
            lines.append("| " + " | ".join(map(cell, row)) + " |")
    for title, values in charts(report):
        lines.extend(["", f"## {title}", ""])
        highest = max((value for _, value, _ in values), default=0) or 1
        lines.extend(f"- {cell(label)} · {format(value, spec)} · {'█' * round(24 * value / highest)}"
                     for label, value, spec in values)
        if not values:
            lines.append("N/A")
    lines.extend(["", "## Conclusion", "", report["conclusion"], "", NOTES, ""])
    return "\n".join(lines)


def pdf_report(report):
    from reportlab.lib import colors
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
    from reportlab.platypus import LongTable, Paragraph, SimpleDocTemplate, Spacer, TableStyle

    stream = BytesIO()
    doc = SimpleDocTemplate(stream, pagesize=A4, rightMargin=42, leftMargin=42, topMargin=44,
                            bottomMargin=42, title="Migrato migration report")
    styles = getSampleStyleSheet()
    ink, accent, rule = (colors.HexColor(color) for color in ("#14263c", "#0b746e", "#d6e3ec"))
    styles["Title"].textColor = ink
    styles["Heading2"].textColor = accent
    styles["Heading2"].spaceBefore = 12
    styles["Heading2"].keepWithNext = True
    regular = ParagraphStyle("Cell", parent=styles["BodyText"], fontSize=8, leading=11, spaceBefore=0)
    header = ParagraphStyle("Header cell", parent=regular, fontName="Helvetica-Bold", textColor=colors.white)
    story = [Paragraph("Migrato migration report", styles["Title"]),
             Paragraph(escape(report["run_id"]), styles["BodyText"]),
             Paragraph("Executive summary", styles["Heading2"]),
             Paragraph(escape(report["executive_summary"]), styles["BodyText"]), Spacer(1, 10)]

    def add_table(title, fields, values, chart_values=None):
        story.append(Paragraph(escape(title), styles["Heading2"]))
        if not values:
            story.append(Paragraph("N/A", regular))
            return
        table_rows = [[Paragraph(escape(field), header) for field in fields]]
        table_rows += [[Paragraph(escape(str(value)), regular) for value in row] for row in values]
        weights = (0.35, 0.65) if len(fields) == 2 else (0.40, 0.14, 0.46) if chart_values else (
            (0.14, 0.26, 0.26, 0.11, 0.11, 0.12) if "Source SHA-256" in fields else (0.17, 0.13, 0.13, 0.13, 0.17, 0.27))
        if chart_values:
            from reportlab.graphics.shapes import Drawing, Rect

            highest = max(chart_values) or 1
            for row, value in zip(table_rows[1:], chart_values, strict=True):
                drawing = Drawing(160, 9)
                drawing.add(Rect(0, 1, 160, 7, fillColor=rule, strokeColor=None))
                drawing.add(Rect(0, 1, 160 * value / highest, 7, fillColor=accent, strokeColor=None))
                row[-1] = drawing
        table = LongTable(table_rows, colWidths=[doc.width * weight for weight in weights], repeatRows=1,
                          hAlign="LEFT", splitInRow=1)
        table.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, 0), ink),
                                   ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#edf5f8")]),
                                   ("VALIGN", (0, 0), (-1, -1), "TOP"),
                                   ("TOPPADDING", (0, 0), (-1, -1), 5), ("BOTTOMPADDING", (0, 0), (-1, -1), 5)]))
        story.append(table)

    for title, fields, rows in sections(report):
        add_table(title, fields, rows)
    for title, items in charts(report):
        add_table(title.replace("·", "-"), ("Measurement", "Value", "Relative size"),
                  [(name, format(value, spec), "") for name, value, spec in items],
                  [value for _, value, _ in items])
    story.extend([Paragraph("Conclusion", styles["Heading2"]), Paragraph(escape(report["conclusion"]), styles["BodyText"]),
                  Paragraph(escape(NOTES), regular)])

    def footer(canvas, document):
        canvas.setStrokeColor(rule)
        canvas.line(42, 32, A4[0] - 42, 32)
        canvas.setFont("Helvetica", 8)
        canvas.setFillColor(ink)
        canvas.drawString(42, 20, "Migrato | Migration report")
        canvas.drawRightString(A4[0] - 42, 20, str(document.page))

    doc.build(story, onFirstPage=footer, onLaterPages=footer)
    return stream.getvalue()


def write_report(run, format=ReportFormat.html, output=None):
    report = migration_report(run)
    extension = "md" if format == ReportFormat.markdown else format.value
    target = output or Path.cwd() / "reports"
    if not target.is_dir() and target.suffix.lower() == f".{extension}":
        path = target
    else:
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        name = re.sub(r"[^A-Za-z0-9_-]", "_", run.id)[:100] or "migration"
        path = target / f"migration-{name}-{stamp}.{extension}"
    path.parent.mkdir(parents=True, exist_ok=True)
    if format == ReportFormat.pdf:
        payload = pdf_report(report)
    else:
        text = (json.dumps(report, indent=2) + "\n" if format == ReportFormat.json else
                markdown_report(report) if format == ReportFormat.markdown else html_report(report))
        payload = text.encode()
    with NamedTemporaryFile(dir=path.parent, prefix=".migration-") as temporary:
        temporary.write(payload)
        temporary.flush()
        try:
            os.link(temporary.name, path)
        except FileExistsError:
            raise Unsafe(f"Report already exists at {path}. Choose another output path.") from None
    return path.absolute()
