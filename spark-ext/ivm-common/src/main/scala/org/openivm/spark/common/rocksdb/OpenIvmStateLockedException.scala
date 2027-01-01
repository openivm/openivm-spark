package org.openivm.spark.common.rocksdb

import org.openivm.spark.common.FeatureGate
import org.rocksdb.{RocksDBException, Status}

import java.nio.file.{Path, Paths}
import java.util.Base64
import scala.util.Try

/** OpenIVM could not use a state store because another Spark application holds it, or because a commit
  * another application is making to it did not finish while a reader waited. Nothing was changed by the
  * failed step, so the statement can be retried once that application finishes or its commit completes.
  *
  * @param condition [[OpenIvmStateLockedException.Locked]] or [[OpenIvmStateLockedException.Busy]]
  * @param owner     what the store holds, such as `materialized view db.mv`
  * @param view      the materialized view whose own state this is, when the store belongs to one view
  * @param path      local directory of the store
  */
final class OpenIvmStateLockedException private (
    val condition: String,
    val owner: String,
    val view: Option[String],
    val path: String,
    message: String,
    cause: Throwable
) extends RuntimeException(message, cause) {
  def retryable: Boolean = true
}

object OpenIvmStateLockedException {

  /** Another application holds the store's RocksDB lock. */
  val Locked = "OPENIVM_STATE_LOCKED"

  /** Another application's commit to the store stayed open longer than a reader waits. */
  val Busy = "OPENIVM_STATE_BUSY"

  private def remedy(path: String): String =
    s"Retry when that application finishes. Applications that share one OpenIVM state root must all set " +
      s"${OpenIvmRocksDBConf.MultiProcessKey}=true, or each must use its own ${FeatureGate.StatePathKey}" +
      root(path).fold("")(r => s" (shared root: $r)") + "."

  private[rocksdb] def publicationTimeout(path: String, cause: Throwable): OpenIvmStateLockedException = {
    val (owner, view) = describe(path)
    new OpenIvmStateLockedException(
      Locked,
      owner,
      view,
      path,
      s"[$Locked] The RocksDB lock of $owner was still held at the publication deadline ($path/LOCK). " +
        s"Retry after the competing operation finishes or increase ${OpenIvmRocksDBConf.LockTimeoutKey}.",
      cause
    )
  }

  private[rocksdb] def held(path: String, cause: Throwable): OpenIvmStateLockedException = {
    val (owner, view) = describe(path)
    val where =
      if (inProcess(cause)) "is already open in this Spark application outside the OpenIVM registry"
      else "is open in another Spark application, which holds its RocksDB lock"
    new OpenIvmStateLockedException(
      Locked,
      owner,
      view,
      path,
      s"[$Locked] The state of $owner $where ($path/LOCK). ${remedy(path)}",
      cause
    )
  }

  private[rocksdb] def externalLockTimeout(
      path: String,
      waitedMs: Long,
      cause: Throwable
  ): OpenIvmStateLockedException = {
    val (owner, view) = describe(path)
    new OpenIvmStateLockedException(
      Locked,
      owner,
      view,
      path,
      s"[$Locked] Another Spark application held the multi-process lock of the state of $owner for more than " +
        s"$waitedMs ms ($path/openivm-jvm.lock). Retry when its statement finishes.",
      cause
    )
  }

  private[rocksdb] def busy(path: String, waitedMs: Long, cause: Throwable): OpenIvmStateLockedException = {
    val (owner, view) = describe(path)
    new OpenIvmStateLockedException(
      Busy,
      owner,
      view,
      path,
      s"[$Busy] A commit to the state of $owner did not finish within $waitedMs ms, so its committed " +
        s"state could not be read ($path). Retry the statement.",
      cause
    )
  }

  /** Whether `error` is RocksDB refusing an open because the store's `LOCK` is held. */
  private[rocksdb] def isLockConflict(error: RocksDBException): Boolean = {
    val status  = Option(error.getStatus)
    val message = Option(error.getMessage).getOrElse("") + status.flatMap(s => Option(s.getState)).getOrElse("")
    status.forall(_.getCode == Status.Code.IOError) &&
    (message.contains("While lock file") || inProcess(error))
  }

  private def inProcess(error: Throwable): Boolean =
    Option(error).flatMap(e => Option(e.getMessage)).exists(_.contains("lock hold by current process"))

  private def root(path: String): Option[String] =
    Try(Paths.get(path)).toOption
      .flatMap { p =>
        Iterator.iterate(p)(_.getParent).takeWhile(_ != null).find(_.getFileName.toString == "_openivm")
      }
      .flatMap(openIvm => Option(openIvm.getParent))
      .map(_.toString)

  /** What the store at `path` holds, and the materialized view it belongs to, from the state layout. */
  private[rocksdb] def describe(path: String): (String, Option[String]) = {
    val store = Try(Paths.get(path)).toOption.filter(p => p.getFileName != null && p.getFileName.toString == "rocksdb")
    def segment(p: Path): String = p.getFileName.toString
    def named(shard: Path): String =
      decode(segment(shard)).getOrElse(s"with state shard ${segment(shard)}")
    store.flatMap(p => Option(p.getParent)) match {
      case Some(shard) =>
        Option(shard.getParent).map(segment) match {
          case Some("mvs") =>
            val name = decode(segment(shard))
            (s"materialized view ${name.getOrElse(s"with state shard ${segment(shard)}")}", name)
          case Some("tables")  => (s"the staged changes of source ${named(shard)}", None)
          case Some("sources") => (s"the dependency index of source ${named(shard)}", None)
          case Some("lookups") => (s"streaming lookup ${segment(shard)}", None)
          case _ =>
            segment(shard) match {
              case "index"               => ("the legacy OpenIVM catalog index", None)
              case "create_publications" => ("the CREATE publication ledger", None)
              case "dependencies"        => ("the streaming dependency catalog", None)
              case "refresh_profile"     => ("the refresh profile log", None)
              case "refresh_sql_log"     => ("the refresh SQL log", None)
              case other                 => (s"OpenIVM store $other", None)
            }
        }
      case None => (s"OpenIVM store $path", None)
    }
  }

  private def decode(segment: String): Option[String] =
    Try(RocksDBCodec.fromUtf8(Base64.getUrlDecoder.decode(segment))).toOption
      .filter(name => name.nonEmpty && RocksDBCodec.safePathSegment(name) == segment)

  private[rocksdb] def operationTimeout(path: String, waitedMs: Long, cause: Throwable): OpenIvmStateLockedException = {
    val (owner, view) = describe(path)
    val reason =
      if (cause.isInstanceOf[InterruptedException]) "was interrupted"
      else s"timed out after $waitedMs ms"
    new OpenIvmStateLockedException(
      Busy,
      owner,
      view,
      path,
      s"[$Busy] Waiting for the store lock on the state of $owner $reason ($path). Retry the statement.",
      cause
    )
  }
}
