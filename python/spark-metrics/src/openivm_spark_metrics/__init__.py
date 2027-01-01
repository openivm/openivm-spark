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
    driver, workers = [], []
    try:
        entries = sc._jsc.sc().statusStore().executorList(False).iterator()
        while entries.hasNext():
            entry = entries.next()
            record = {
                "tasks": entry.totalTasks(),
                "duration": entry.totalDuration(),
                "gc": entry.totalGCTime(),
                "input": entry.totalInputBytes(),
                "read": entry.totalShuffleRead(),
                "write": entry.totalShuffleWrite(),
                "active": entry.isActive(),
            }
            (driver if entry.id() == "driver" else workers).append(record)
    except spark_errors as exc:
        warnings.append(f"Spark executor metrics unavailable ({type(exc).__name__}).")
        driver, workers = [], []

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
        profile, statements, execution_span, profile_note, log_note, warnings,
    )


def _text(value):
    return escape(str(value))


def _metric(value, unit=""):
    return "Unavailable" if value is None else f"{value:,}{unit}"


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


def _render(app, app_id, version, master, driver, workers, profile, statements, span, profile_note, log_note, warnings):
    def total(records, field):
        return sum(row[field] for row in records) if records else None

    def state_time(step):
        values = [row["duration_ms"] for row in profile[:100] if row["step_name"] == step]
        return sum(values) if values and len(profile) <= 100 else None

    retained = driver + workers
    if driver and (master == "local" or master.startswith("local[")):
        executor_count = "Local tasks run on the driver."
    elif workers:
        executor_count = f"{sum(row['active'] for row in workers):,} active / {len(workers):,} retained"
    else:
        executor_count = "No executor records available."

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
        driver_tasks=_metric(total(driver, "tasks")),
        driver_time=_metric(total(driver, "duration"), " ms"),
        driver_gc=_metric(total(driver, "gc"), " ms"),
        executor_count=executor_count,
        executor_tasks=_metric(total(workers, "tasks")),
        executor_time=_metric(total(workers, "duration"), " ms"),
        spark_input=_metric(total(retained, "input"), " B"),
        shuffle_read=_metric(total(retained, "read"), " B"),
        shuffle_write=_metric(total(retained, "write"), " B"),
        rocksdb=_metric(state_time("rocksdb_operation"), " ms"),
        state_backup=_metric(state_time("state_backup"), " ms"),
        warnings="".join(f'<p role="status">{_text(message)}</p>' for message in warnings),
        profile_title=_text(profile_title),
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
