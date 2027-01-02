package org.openivm.spark.commands

import org.apache.commons.codec.digest.DigestUtils
import org.apache.commons.codec.binary.Hex
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{Action, CommitInfo, Metadata}
import org.openivm.spark.common.DeltaCommitClassifier

import java.io.{BufferedReader, InputStreamReader}
import java.nio.charset.StandardCharsets.UTF_8
import java.security.DigestInputStream
import scala.util.control.NonFatal

private[commands] final case class CreateCommitReceipt(tableId: String, commits: Vector[String]) {

  // The comma-separated SHA-256 hashes keep the existing single-commit intent encoding.
  def publicationIdentity: String = commits.mkString(",")

  // Delta may synchronously cluster a CTAS before it returns. Only carry the load's proof through a complete
  // sequence of OPTIMIZE commits that preserve rows, metadata and protocol. A missing proof costs a check at refresh.
  def ctasRowsIntact(spark: SparkSession, path: String, version: Long): Boolean =
    if (version != commits.size - 1L) false
    else if (version == 0L) true
    else
      try {
        DeltaLog
          .forTable(spark, new Path(path))
          .getChanges(1L, failOnDataLoss = true)
          .takeWhile(_._1 <= version)
          .takeWhile { case (_, changes) =>
            val actions = changes.toVector
            actions.collect { case info: CommitInfo => info.operation } == Seq("OPTIMIZE") &&
            DeltaCommitClassifier.maintains(actions)
          }
          .map(_._1)
          .sameElements((1L to version).iterator)
      } catch { case NonFatal(_) => false }
}

private[commands] object CreateCommitReceipt {
  val TokenKey = "openivm.create.writeToken"

  final class Unverified(path: String, cause: Throwable)
      extends IllegalStateException(
        s"Cannot verify CREATE's committed write at $path; refusing catalog publication",
        cause
      )

  def read(spark: SparkSession, path: String, token: String): CreateCommitReceipt =
    try
      MvCommandHelper.CreateIdentityRetry.execute {
        val log      = DeltaLog.forTable(spark, new Path(path))
        val snapshot = log.update()
        val head     = snapshot.version
        val conf     = log.newDeltaHadoopConf()
        require(head >= 0L && snapshot.metadata.configuration.get(TokenKey).contains(token), "CREATE marker missing")
        // Read original commits, never a checkpoint reconstruction. A declared schema, its INSERT and its seal
        // can occupy different versions; retaining only the final version would not attest the initial rows.
        val commits = log
          .getChangeLogFiles(0L, failOnDataLoss = true)
          .takeWhile(_._1 <= head)
          .zipWithIndex
          .map { case ((version, status), index) =>
            require(version == index.toLong, "incomplete CREATE log")
            val file = status.getPath
            val in   = file.getFileSystem(conf).open(file)
            try {
              if (version != 0L) DigestUtils.sha256Hex(in)
              else {
                val digest = DigestUtils.getSha256Digest
                val reader = new BufferedReader(new InputStreamReader(new DigestInputStream(in, digest), UTF_8))
                val metadata = Iterator
                  .continually(reader.readLine())
                  .takeWhile(_ != null)
                  .map(Action.fromJson)
                  .collect { case m: Metadata =>
                    m.id -> m.configuration.get(TokenKey)
                  }
                  .toList
                require(
                  metadata == List(snapshot.metadata.id -> Some(token)) && snapshot.metadata.id.trim.nonEmpty,
                  "CREATE identity mismatch"
                )
                Hex.encodeHexString(digest.digest())
              }
            } finally in.close()
          }
          .toVector
        require(commits.size.toLong - 1L == head, "missing CREATE commit")
        CreateCommitReceipt(snapshot.metadata.id, commits)
      }
    catch { case NonFatal(error) => throw new Unverified(path, error) }

  def verify(spark: SparkSession, path: String, token: String, expected: CreateCommitReceipt): Unit =
    if (read(spark, path, token) != expected)
      throw new Unverified(path, new IllegalStateException("CREATE commit changed"))
}
