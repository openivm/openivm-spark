package org.openivm.spark.commands

import scala.util.control.NonFatal

/** A failed staged CTAS may already have committed Delta. Retry the whole CREATE only after its own rollback. */
private[commands] final class ManagedCreateRetry {
  private var rolledBack = Option.empty[(Throwable, () => Boolean)]

  def afterRollback(error: Throwable)(absent: => Boolean): Unit = {
    val busy = Option(error.getCause).exists { cause =>
      cause.getClass.getName == "com.azure.storage.blob.models.BlobStorageException" &&
      Option(cause.getMessage).exists(m => m.startsWith("Status code 503,") && m.contains("<Code>ServerBusy</Code>"))
    }
    if (
      !busy || !NonFatal(error) || error.getSuppressed.exists(
        _.getClass.getName != "org.apache.spark.util.Utils$OriginalTryStackTraceException"
      )
    ) return
    val trace = error.getStackTrace
    def at(owner: String, method: String): Boolean =
      trace.exists(frame => frame.getClassName == owner && frame.getMethodName == method)
    if (
      at("com.microsoft.fabric.spark.catalog.OnelakeExternalCatalog", "alterTable") &&
      at("org.apache.spark.sql.delta.commands.CreateDeltaTableCommand", "updateCatalog") &&
      trace.exists(f =>
        f.getClassName.startsWith("org.apache.spark.sql.delta.catalog.") &&
          f.getClassName.endsWith("$StagedDeltaTableV2") && f.getMethodName == "commitStagedChanges"
      ) && absent
    ) rolledBack = Some(error -> (() => absent))
  }

  def once[A](create: => A): A =
    try create
    catch {
      case NonFatal(error) if rolledBack.exists(_._1 eq error) =>
        try {
          Thread.sleep(500L)
          if (!rolledBack.get._2()) throw new IllegalStateException("CREATE rollback no longer verifiable", error)
        } catch {
          case _: InterruptedException =>
            Thread.currentThread().interrupt()
            throw error
        }
        try create
        catch {
          case NonFatal(second) if second ne error =>
            second.addSuppressed(error)
            throw second
        }
    }
}
