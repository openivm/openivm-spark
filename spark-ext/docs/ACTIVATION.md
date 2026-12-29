# Activation

## spark-shell / spark-submit

```bash
spark-shell \
    --jars spark-ext/ivm-extension/target/spark-3.5-antlr-4.9.3/scala-2.12/ivmExtension-0.1.0-SNAPSHOT-assembly.jar \
    --conf spark.sql.extensions=org.openivm.spark.OpenIvmSparkExtensions \
    --conf spark.openivm.enabled=true \
    --conf spark.driver.extraJavaOptions="$(cat .sbtopts | grep -oE '^-J.*' | sed 's/^-J//' | xargs)"
```

The feature gate (`spark.openivm.enabled`) defaults to false, so the jar is
opt-in even when on the classpath.

## RocksDB allocator environment (Linux/glibc)

For long-lived applications with many RocksDB stores, set
`MALLOC_ARENA_MAX=2` in the startup environment of **every JVM that opens
stores**, including the driver. This limits glibc's allocator arena count
so freed native allocations can be reused without retaining a separate
high-water mark for many threads. This mitigates allocator retention; it
does not bound live caches, write buffers, aggregate store memory, or total
RSS, and does not by itself resolve [#530](https://github.com/openivm/openivm-spark/issues/530).

For a client-mode driver, export the setting before launching Spark:

```bash
export MALLOC_ARENA_MAX=2
```

Also pass the executor setting with the application's Spark configuration:

```text
spark.executorEnv.MALLOC_ARENA_MAX=2
```

For a remotely launched driver, use the platform's driver-environment
mechanism as well. For example, YARN **cluster mode** uses
`spark.yarn.appMasterEnv.MALLOC_ARENA_MAX=2`, and Kubernetes uses
`spark.kubernetes.driverEnv.MALLOC_ARENA_MAX=2`. Setting only
`spark.executorEnv.*` does not configure the driver. On managed platforms
such as Fabric, use the supported startup-environment configuration and
verify the environment of the actual driver and executor JVMs.

An alternative on glibc is `GLIBC_TUNABLES=glibc.malloc.arena_max=2`.
If using it, propagate `GLIBC_TUNABLES` through the same driver and
`spark.executorEnv.GLIBC_TUNABLES` mechanisms instead. Preserve unrelated
entries in an existing colon-separated `GLIBC_TUNABLES` value and avoid
conflicting settings for the arena limit.

These settings must be present **before the JVM starts**. A notebook
process's environment, a Java system property, or a Spark setting changed
after startup cannot retune the running driver's allocator. Restart the
affected JVMs after changing their launch configuration. OpenIVM does not
call `mallopt` or trim the process allocator at runtime.

This guidance is specific to glibc; do not assume it applies to other
allocators or operating systems. Validate memory and throughput with the
deployment's workload; a smaller arena count can change allocation
contention. See the [glibc arena-limit documentation](https://sourceware.org/glibc/manual/latest/html_node/Memory-Allocation-Tunables.html)
for the startup setting's scope.

## Native compiler

The assembly jar carries the native compiler and the C++ runtime it loads, so
activation needs no library-path setting. See
[runtime support](RUNTIME_SUPPORT.md#native-compiler) for host requirements.

`spark.openivm.compiler.cliLibraryPath` is optional. When set, its directories,
separated by `:`, are searched before the shipped runtime, for the DuckDB CLI
subprocess only. `OPENIVM_CLI_LD_LIBRARY_PATH` is the environment fallback.
Earlier jars needed it on Fabric; existing values still work and can be
removed.

## JVM module-opens block (JDK 17)

The extension and its tests require Spark's standard JDK-17 `--add-opens` /
`--add-exports` flags:

```text
--add-opens=java.base/java.lang=ALL-UNNAMED
--add-opens=java.base/java.lang.invoke=ALL-UNNAMED
--add-opens=java.base/java.lang.reflect=ALL-UNNAMED
--add-opens=java.base/java.io=ALL-UNNAMED
--add-opens=java.base/java.net=ALL-UNNAMED
--add-opens=java.base/java.nio=ALL-UNNAMED
--add-opens=java.base/java.util=ALL-UNNAMED
--add-opens=java.base/java.util.concurrent=ALL-UNNAMED
--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED
--add-opens=java.base/sun.nio.ch=ALL-UNNAMED
--add-opens=java.base/sun.nio.cs=ALL-UNNAMED
--add-opens=java.base/sun.security.action=ALL-UNNAMED
--add-opens=java.base/sun.util.calendar=ALL-UNNAMED
--add-exports=java.base/sun.nio.ch=ALL-UNNAMED
```

These live in `spark-ext/.sbtopts` for sbt-launched JVMs and must be replicated
in `spark.driver.extraJavaOptions` / `spark.executor.extraJavaOptions` when
running spark-shell / spark-submit.
