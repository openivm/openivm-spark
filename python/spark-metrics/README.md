# Spark metrics in a Fabric notebook

Install the `openivm_spark_metrics-*.whl` into your Fabric environment or with
`%pip install /path/to/openivm_spark_metrics-0.1.0-py3-none-any.whl`. The wheel
does not install PySpark, Delta, or the OpenIVM extension. It runs in an existing
classic PySpark session with driver access (Spark 3.5 or 4.1, not Spark Connect).

Run this cell after a workload:

```python
from openivm_spark_metrics import render_metrics

displayHTML(render_metrics(spark))
```

The page is a static snapshot. It reads Spark's retained executor counters
directly from the current driver, not from a Spark UI URL. The architecture
overlay separates driver and executor work, shuffle traffic and OpenIVM state
time. In local mode the driver runs the tasks. Spark input bytes cover all
reported sources, not specifically OneLake. Summed task times are not wall time.
Spark can update its counters asynchronously; rerun the cell to refresh the page.

Without OpenIVM the Spark overlay still works. With OpenIVM, set
`spark.openivm.profile.refresh=true` before the operation and, for the statement
summary, set `spark.openivm.queryLog.enabled=true` at Spark startup. The report
uses the latest operation visible to `SHOW OPENIVM REFRESH PROFILE` (which may
be a CREATE) and shows statement timings for its exact refresh ID. Profile and
query-log catalogs may contain records from prior Spark applications. The
snapshot does not include SQL text, profile details or storage paths from them.

Execution spans live separately in the driver log or optional OneLake mirror.
To include a span, pass a decoded `OPENIVM_EXECUTION_SPAN` JSON object:
`displayHTML(render_metrics(spark, execution_span=span))`. That section is
displayed independently; it is not joined to the profile. No file, endpoint,
internet connection or JavaScript is needed to display the returned HTML.

Build the wheel from the repository root with
`python -m build --wheel python/spark-metrics`.

The OneLake icon is from Microsoft's public Fabric icon pack.
