"""A static metrics snapshot for notebooks attached to a classic Spark driver."""

from html import escape
from importlib.resources import files
from string import Template

__all__ = ["render_metrics"]


def render_metrics(spark, *, execution_span=None):
    """Return standalone HTML for displayHTML, optionally including a decoded OpenIVM span."""
    from py4j.protocol import Py4JError
    from pyspark.errors import PySparkException

    spark_errors = (Py4JError, PySparkException)
    try:
        sc = spark.sparkContext
    except PySparkException as exc:
        raise ValueError("render_metrics requires a classic PySpark session with driver access") from exc

    # Capture Spark before the OpenIVM SQL reads can add report-related work.
    warnings = []
    driver, workers, output_bytes = [], [], None
    try:
        store = sc._jsc.sc().statusStore()
        entries = store.executorList(False).iterator()
        while entries.hasNext():
            entry = entries.next()
            record = {
                "id": entry.id(),
                "tasks": entry.totalTasks(),
                "duration": entry.totalDuration(),
                "gc": entry.totalGCTime(),
                "input": entry.totalInputBytes(),
                "read": entry.totalShuffleRead(),
                "write": entry.totalShuffleWrite(),
                "active": entry.isActive(),
            }
            (driver if record["id"] == "driver" else workers).append(record)
    except spark_errors as exc:
        warnings.append(f"Spark executor metrics unavailable ({type(exc).__name__}).")
        driver, workers = [], []
    else:
        try:
            stages = store.stageList(
                sc._jvm.java.util.Collections.emptyList(), False, False,
                getattr(store, "stageList$default$4")(), sc._jvm.java.util.Collections.emptyList(),
            ).iterator()
            if stages.hasNext():
                output_bytes = 0
                while stages.hasNext():
                    output_bytes += stages.next().outputBytes()
        except spark_errors as exc:
            warnings.append(f"Spark stage output metrics unavailable ({type(exc).__name__}).")

    profile, statements = [], []
    profile_note, log_note = "OpenIVM is not enabled.", "OpenIVM is not enabled."
    if spark.conf.get("spark.openivm.enabled", "false").lower() == "true":
        try:
            rows = spark.sql("SHOW OPENIVM REFRESH PROFILE")
            latest = rows.orderBy(rows.profile_timestamp.desc(), rows.refresh_id.desc()).take(1)
            if latest:
                profile = [
                    row.asDict()
                    for row in rows.where(rows.refresh_id == latest[0].refresh_id)
                    .orderBy("step_order")
                    .take(101)
                ]
            profile_note = "No profile recorded. Enable spark.openivm.profile.refresh before refreshing."
        except spark_errors as exc:
            profile_note = f"Refresh profile unavailable ({type(exc).__name__})."

        log_note = "A refresh profile and startup query logging are needed to match statements."
        if profile and spark.conf.get("spark.openivm.queryLog.enabled", "false").lower() == "true":
            try:
                rows = spark.sql("SHOW OPENIVM QUERY LOG")
                statements = [
                    row.asDict()
                    for row in rows.where(rows.refresh_id == profile[0]["refresh_id"])
                    .select("attempt_idx", "stmt_order", "category", "stmt_kind", "duration_ms")
                    .orderBy("attempt_idx", "stmt_order")
                    .take(26)
                ]
                log_note = "No query log statements recorded for this refresh."
            except spark_errors as exc:
                log_note = f"Query log unavailable ({type(exc).__name__})."

    return _render(
        sc.appName, sc.applicationId, spark.version, sc.master, driver, workers,
        profile, statements, execution_span, profile_note, log_note, warnings, output_bytes,
    )


def _text(value):
    return escape(str(value))


def _bytes(value):
    for unit in ("B", "KB", "MB", "GB", "TB"):
        if value < 1000 or unit == "TB":
            return f"{value:,.1f}".removesuffix(".0") + f" {unit}"
        value /= 1000


def _time(ms):
    if ms < 1000:
        return f"{ms:,} ms"
    return f"{ms / 1000:,.1f} s"


def _metrics(*items):
    return "".join(
        f"<div><dt>{label}</dt><dd>{value}</dd></div>"
        for label, value in items if value is not None
    )


def _node(title, icon, body=""):
    return (
        f'<div class="ov-node ov-{icon}-node"><h3><svg aria-hidden="true"><use href="#ov-{icon}"/>'
        f"</svg>{title}</h3>{body}</div>"
    )


def _wire(kind, label="", both=False):
    direction = " ov-both" if both else ""
    return f'<div class="ov-wire ov-{kind}{direction}"><span aria-hidden="true"></span>{label}</div>'


def _table(rows, headings, columns, limit, empty):
    if not rows:
        return f"<p>{_text(empty)}</p>"
    header = "".join(f'<th scope="col">{label}</th>' for label in headings)
    body = "".join(
        "<tr>" + "".join(f"<td>{_text(row[key])}</td>" for key in columns) + "</tr>"
        for row in rows[:limit]
    )
    note = f"<p>Showing the first {limit:,} rows.</p>" if len(rows) > limit else ""
    return f"<table><thead><tr>{header}</tr></thead><tbody>{body}</tbody></table>{note}"


def _refresh_summary(profile):
    if not profile or len(profile) > 100:
        return ""
    totals = {}
    for row in profile:
        name = row["step_name"]
        totals[name] = totals.get(name, 0) + row["duration_ms"]
    if "command_span" in totals:
        total = totals["command_span"]
        # Parent timings only: statement attempts, Spark calls and backup are nested.
        phases = {
            "execute_refresh_sql_stmt": "running refresh SQL",
            "generate_refresh_sql.compile": "compiling",
            "generate_refresh_sql.assembly": "assembling SQL",
            "acquire_locks": "acquiring locks",
            "metadata_pre_sql": "preparing metadata",
            "after_query_span": "after the query",
        }
        operation = "Refresh"
    elif "create_mv_total" in totals:
        total = totals["create_mv_total"]
        phases = {}
        operation = "Create"
    else:
        return ""
    ranked = sorted(
        ((totals[key], label) for key, label in phases.items() if totals.get(key, 0) > 0),
        reverse=True,
    )
    view = _text(profile[0]["view_name"])
    summary = f'<section class="ov-result"><h2>{operation} · {view}</h2><p><strong>{_time(total)} total</strong>'
    if not ranked or sum(ms for ms, _ in ranked) > total:
        return summary + "</p></section>"
    top = ranked[:5]
    summary += ": " + ", ".join(f"{_time(ms)} {label}" for ms, label in top) + ".</p>"
    other = total - sum(ms for ms, _ in top)
    segments = top + ([(other, "other time")] if other else [])
    bar = ""
    for ms, label in segments:
        share = 100 * ms / total
        share_label = f"{share:.0f}%"
        bar += (
            f'<span style="flex-grow:{ms}" title="{label}: {_time(ms)} ({share_label})">'
            f'{share_label if share >= 10 else ""}</span>'
        )
    rest = f" Other time: {_time(other)} ({100 * other / total:.0f}%), including remaining phases and unprofiled time." if other else ""
    return (
        summary + f'<div class="ov-bar" aria-hidden="true">{bar}</div>'
        f'<p class="ov-bar-note">Small segments correspond to the phases above.{rest}</p></section>'
    )


def _render(app, app_id, version, master, driver, workers, profile, statements, span, profile_note, log_note, warnings,
            output_bytes=None):
    def total(records, field):
        return sum(row[field] for row in records) if records else None

    def state_time(step):
        values = [row["duration_ms"] for row in profile[:100] if row["step_name"] == step]
        return sum(values) if values and len(profile) <= 100 else None

    def display(records, field, fmt):
        value = total(records, field)
        return fmt(value) if value is not None else None

    retained = driver + workers
    local = master == "local" or master.startswith("local[")
    driver_metrics = _metrics(
        ("Task time", display(driver, "duration", _time)),
        ("Task GC", display(driver, "gc", _time)),
    ) if local else ""
    executor_ms = total(workers, "duration") or 0
    executor_rows = "".join(
        f'<li><span>Executor {_text(row["id"])}</span><span>{_time(row["duration"])}'
        + (f' · {100 * row["duration"] / executor_ms:.1f}%' if executor_ms else "")
        + "</span></li>"
        for row in sorted(workers, key=lambda record: (-record["duration"], record["id"]))
    )
    clustered = bool(workers) and not local
    driver_node = _node("Driver", "driver", f"<dl>{driver_metrics}</dl>")
    compute = (
        _wire("schedule") + _node(
            "Executors", "workers",
            f'<p>{sum(row["active"] for row in workers)} active · {_time(executor_ms)} task time</p>'
            f"<ul>{executor_rows}</ul>",
        )
        if clustered else ""
    )
    shuffle = _metrics(
        ("Read", display(retained, "read", _bytes)),
        ("Written", display(retained, "write", _bytes)),
    )
    shuffle_flow = (
        _wire("shuffle", f"<dl>{shuffle}</dl>", both=True) + _node("Shuffle", "shuffle")
        if shuffle else ""
    )
    storage = _metrics(
        ("Read", display(retained, "input", _bytes)),
        ("Written", _bytes(output_bytes) if output_bytes is not None else None),
    )
    rocksdb = state_time("rocksdb_operation")
    state = _metrics(("RocksDB operations", _time(rocksdb) if rocksdb is not None else None))
    backup = state_time("state_backup")
    has_state = bool(state) or backup is not None
    state_flow = _wire("state", both=True) + _node("OpenIVM state store", "state", f"<dl>{state}</dl>") if has_state else ""
    if backup is not None:
        state_flow += _wire("backup", f'<dl>{_metrics(("State backup", _time(backup)))}</dl>')

    profile_title = (
        f'{profile[0]["view_name"]} · {profile[0]["profile_timestamp"]} · {profile[0]["refresh_id"]}'
        if profile else "Latest recorded OpenIVM operation"
    )
    span_rows = [
        {"name": name, "value": span[key]}
        for key, name in (
            ("materialized_view", "Materialized view"),
            ("operation", "Operation"),
            ("outcome", "Outcome"),
            ("engine_completed_at", "Completed at"),
            ("effective_refresh_type", "Effective refresh type"),
            ("duration_ms", "Elapsed (ms)"),
            ("compiler_ms", "Compiler (ms)"),
            ("rocksdb_flush_ms", "RocksDB flush (ms)"),
            ("rocksdb_backup_ms", "RocksDB backup (ms)"),
        )
        if span is not None and key in span and span[key] is not None
    ]
    return Template(files(__package__).joinpath("report.html").read_text(encoding="utf-8")).substitute(
        app=_text(app),
        app_id=_text(app_id),
        version=_text(version),
        refresh_summary=_refresh_summary(profile),
        layout=(" ov-cluster" if clustered else " ov-compact") + ("" if has_state else " ov-no-state"),
        driver_node=driver_node,
        compute=compute,
        shuffle_flow=shuffle_flow,
        storage_wire=_wire("io", f"<dl>{storage}</dl>", both=True) if storage else "",
        storage_hidden="" if storage or backup is not None else " hidden",
        state_flow=state_flow,
        warnings="".join(f'<p role="status">{_text(message)}</p>' for message in warnings),
        profile_title=_text(profile_title),
        spark_counters=_table(
            retained, ("Executor ID", "Tasks", "Task time (ms)", "Task GC (ms)", "Input (B)",
                       "Shuffle read (B)", "Shuffle write (B)"),
            ("id", "tasks", "duration", "gc", "input", "read", "write"), len(retained), "No Spark executor records.",
        ),
        output_bytes=f"<p>Retained stage output: {output_bytes:,} bytes</p>" if output_bytes is not None else "",
        profile=_table(profile, ("Step", "Duration (ms)"), ("step_name", "duration_ms"), 100, profile_note),
        query_log=_table(
            statements,
            ("Attempt", "Order", "Category", "Statement kind", "Duration (ms)"),
            ("attempt_idx", "stmt_order", "category", "stmt_kind", "duration_ms"),
            25,
            log_note,
        ),
        execution_span=_table(
            span_rows, ("Metric", "Value"), ("name", "value"), len(span_rows),
            "No execution span supplied. Driver log records are not available through Spark status metrics.",
        ),
    )
