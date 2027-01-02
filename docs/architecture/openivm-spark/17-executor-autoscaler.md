# 17 — Executor autoscaler

Spark's dynamic allocation orders executors once tasks are waiting and lets them
go once they are idle. A pipeline that runs every day knows more: when its next
large step starts, and whether one is still to come. `ivm-autoscaler` uses that.
It is a JAR of its own, off by default, and only moves the limits of Spark's own
dynamic allocation.

```properties
spark.jars=...,openivm-spark-autoscaler-4.1.jar
spark.sql.extensions=...,org.openivm.spark.autoscaler.OpenIvmAutoscalerExtension
spark.dynamicAllocation.enabled=true
spark.openivm.autoscaler.enabled=true
```

## Most of the saving is the right maximum

A pipeline whose longest chain of steps decides its wall clock barely gets slower
with half the executors. You can find the right
`spark.dynamicAllocation.maxExecutors` by trying, or let the autoscaler learn it:

```properties
spark.openivm.autoscaler.limitOnly=true
spark.openivm.autoscaler.slowdown=0.1
```

It then holds as few executors as keep the run within 10% of its full speed. It
works that out from its records: where an earlier run had more work than `n`
executors can take at once, that work takes longer by this ratio, and everything
else as long as before. That's an upper limit, because work that waits often fits
into a quieter moment. The largest number any of the last runs of the same kind
needed counts, so one quiet day doesn't slow down the next busy one. The first run
has the configured maximum.

Without `limitOnly` the autoscaler also saves what is left: executors that wait
for the next step, or that Spark orders and cancels again because a burst was too
short for them to arrive.

## What it does

1. **It records every run:** how many task slots were needed, every ten seconds,
   and when each view started. One JSON file per application, in `runs` below the
   history folder.
2. **It finds out how far this run is** by the views that have started and the
   number of jobs since, not by the clock. A slower night doesn't shift anything.
3. **It orders ahead.** What the earlier run needed for at least a fifth of
   `arrivalTime` is ordered a little more than `arrivalTime` before it is needed.
4. **It keeps what is needed again** before it could be back (`comebackTime`) and
   lets the rest go. After the earlier run's last large step, that is at once.

Without a matching record nothing is predicted: Spark allocates by itself within
the configured limits, and the autoscaler only records. A first load never
predicts a refresh. A prediction that doesn't come true within twice
`comebackTime` isn't used again until one does.

## Settings

All start with `spark.openivm.autoscaler.` and are read once, at the start.

| Setting | Default | Meaning |
| --- | --- | --- |
| `enabled` | `false` | Switches it on. |
| `minExecutors` | `1` | The fewest executors to hold. Until a record matches, `spark.dynamicAllocation.minExecutors` holds. |
| `maxExecutors` | none | The most executors to order or keep, also where a larger number was learned. `spark.dynamicAllocation.maxExecutors` still applies. |
| `slowdown` | none | How much longer a run may take than with as many executors as it has work for, such as `0.1`. The maximum is then learned. |
| `limitOnly` | `false` | Only hold the maximum, `maxExecutors` or the learned one, and order nothing ahead. |
| `historyUri` | see below | Folder of the run records. |
| `arrivalTime` | `150s` | How long an executor takes from the order until it runs tasks. |
| `comebackTime` | `15m` | The same after the cluster has shrunk, which can take much longer. |
| `retireDeltaStates.enabled` | `false` | Whether an executor may go that holds nothing but cached states of Delta tables. Spark reads those again from the table's log. |
| `tasksPerSecond` | `2000` | Tasks the driver can start and finish in a second. More executors than that keeps busy only wait. |

The history folder is `_openivm-autoscaler` beside `spark.openivm.stateSync.uri`,
or `Files/_openivm-autoscaler` in the session's lakehouse on OneLake. Without
either, set `historyUri`, or nothing is predicted.

## When something goes wrong

- **An error ends the autoscaler, never the application.** It restores the
  configured limits, and Spark's own allocation continues.
- **To stop it in a running application,** put a file named `STOP` into the
  history folder. It ends within seconds and stays off while the file exists.
- **It ends by itself** where it can't count tasks reliably: when Spark dropped
  listener events, or when a job brings its own resource profile.
- **It never changes a result.** It decides how many executors there are, not
  what they compute.

## What to know

- **Fewer executors hold more shuffle files each.** Check that their disks have
  room before you allow a large `slowdown`. Spark 4.1 can delete a statement's
  files as soon as it ends, with
  `spark.sql.classic.shuffleDependency.fileCleanup.enabled=true`.
- **Don't shorten `spark.dynamicAllocation.cachedExecutorIdleTimeout` or
  `spark.dynamicAllocation.shuffleTracking.timeout`.** A refresh keeps its changed
  rows in blocks that can't be computed again, and fails if they are lost.
- **A new `spark.dynamicAllocation.maxExecutors` costs each view its time limit
  once.** OpenIVM files what a repair and a computation took under the configured
  maximum, and only compares times from the same one. `limitOnly` lowers the
  maximum without touching the configured value.
- **Don't compare the running minimum with your configuration.** Where the platform
  writes a new limit back, `spark.dynamicAllocation.minExecutors` of a running
  application is whatever the autoscaler needs at that moment.
- **Some platforms keep the maximum to themselves.** If it can't change while the
  application runs, only the minimum moves: the autoscaler still orders ahead and
  keeps executors, `limitOnly` ends with a message, and the configured maximum is
  the only upper limit.
