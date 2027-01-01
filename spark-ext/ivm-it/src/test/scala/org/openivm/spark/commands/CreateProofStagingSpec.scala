package org.openivm.spark.commands

import java.nio.file.FileAlreadyExistsException
import java.util.UUID

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations, OpenIvmPrecommitTransaction}
import org.apache.spark.sql.delta.actions.Action
import org.openivm.spark.analyzer.DeltaWriteTransactions
import org.openivm.spark.common.OpenIvmCreateNotAdoptedException
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.collection.mutable.ArrayBuffer

class CreateProofStagingSpec extends IvmParitySpecBase("create-proof-staging") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf ++ Map(
      "spark.databricks.delta.skipEmptyCommits.enabled" -> "true",
      "spark.databricks.delta.stalenessLimit"           -> "1h"
    )

  it("seals an empty constrained CREATE without treating the skipped INSERT as a committed version") {
    spark.conf.get("spark.openivm.changeFeed.mode") shouldBe "cdf"
    sql("CREATE TABLE cpst_empty_source (id INT, value INT) USING DELTA")
    val query = "SELECT id, value FROM cpst_empty_source"
    sql(
      "CREATE MATERIALIZED VIEW cpst_empty " +
        """TBLPROPERTIES ('openivm.contract.notNullColumns'='["id"]') """ +
        s"PARTITIONED BY (id) REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
    assertMvCorrect("cpst_empty", query)
    sql("INSERT INTO cpst_empty_source VALUES (1, 10), (1, 10), (2, 20)")
    refreshMv("cpst_empty")
    assertMvCorrect("cpst_empty", query)
  }

  private def target(suffix: String): (CreateRecoveryProof, DeltaLog, String) = {
    val path  = new Path(spark.conf.get("spark.sql.warehouse.dir"), s"cpst_$suffix").toString
    val token = UUID.randomUUID().toString
    val query = "SELECT 1 AS id"
    val plan  = spark.sql(query).queryExecution.analyzed
    val command = CreateMaterializedViewCommand(
      TableIdentifier(s"cpst_$suffix"),
      plan,
      Map.empty,
      ifNotExists = false,
      provider = Some("delta"),
      originalQueryText = query
    )
    val proof = new CreateRecoveryProof(spark, command, plan, "cpst-definition", path, backed = false)
    proof.writing(path, token) {
      sql(
        s"CREATE TABLE delta.`$path` (id INT) USING DELTA TBLPROPERTIES " +
          s"('${CreateCommitReceipt.TokenKey}'='$token', '${CreateRecoveryProof.PrecommitProperty}'='true')"
      )
    }
    (proof, DeltaLog.forTable(spark, new Path(path)), token)
  }

  it("retries identical proof publication when Delta retries the same commit version") {
    val (proof, log, token) = target("same_version")
    val attempts            = ArrayBuffer.empty[Long]
    val txn = new OpenIvmPrecommitTransaction(log, None, log.update()) {
      override protected def stageCommit(version: Long, actions: Seq[Action]): Unit = {
        attempts += version
        proof.stage(this, actions, token, version)
        if (attempts.size == 1) throw new FileAlreadyExistsException("injected Delta commit retry")
      }
    }
    txn.updateMetadata(txn.metadata.copy(description = "same-version retry"))
    txn.commit(Seq.empty, DeltaOperations.ManualUpdate) shouldBe 1L
    attempts.toSeq shouldBe Seq(1L, 1L)
    proof.verifyStaged(log.update()).commits.size shouldBe 2
  }

  it("stages the actual retry version only after proving the earlier commits belong to this CREATE") {
    val (proof, log, token) = target("own_retry")
    val attempts            = ArrayBuffer.empty[Long]
    val txn = new OpenIvmPrecommitTransaction(log, None, log.update()) {
      override protected def stageCommit(version: Long, actions: Seq[Action]): Unit = {
        attempts += version
        proof.stage(this, actions, token, version)
      }
    }
    proof.writing(log.dataPath.toString, token) {
      sql(s"INSERT INTO delta.`${log.dataPath}` VALUES (1)")
    }
    txn.updateMetadata(txn.metadata.copy(description = "advancing retry"))
    txn.commit(Seq.empty, DeltaOperations.ManualUpdate) shouldBe 2L
    attempts.toSeq shouldBe Seq(1L, 2L)
    proof.verifyStaged(log.update()).commits.size shouldBe 3
    val expected = spark.sql("SELECT 1 AS id")
    val actual   = spark.read.format("delta").load(log.dataPath.toString)
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  it("refuses a retry over another statement's commit without staging or publishing the retry") {
    val (proof, log, token) = target("foreign_retry")
    val attempts            = ArrayBuffer.empty[Long]
    val txn = new OpenIvmPrecommitTransaction(log, None, log.update()) {
      override protected def stageCommit(version: Long, actions: Seq[Action]): Unit = {
        attempts += version
        proof.stage(this, actions, token, version)
        if (attempts.size == 1)
          DeltaWriteTransactions.asAnotherWriter {
            sql(s"INSERT INTO delta.`${deltaLog.dataPath}` VALUES (7)")
          }
      }
    }
    txn.updateMetadata(txn.metadata.copy(description = "foreign retry"))
    intercept[OpenIvmCreateNotAdoptedException] {
      txn.commit(Seq.empty, DeltaOperations.ManualUpdate)
    }.mismatch shouldBe "staged_proof"
    attempts.toSeq shouldBe Seq(1L, 2L)
    log.update().version shouldBe 1L
    val absent = CreateRecoveryProof.stagedPath(spark, log.dataPath.toString, token, 2L)
    absent.getFileSystem(spark.sessionState.newHadoopConf()).exists(absent) shouldBe false
    val expected = spark.sql("SELECT 7 AS id")
    val actual   = spark.read.format("delta").load(log.dataPath.toString)
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
    intercept[OpenIvmCreateNotAdoptedException](proof.verifyStaged(log.update())).mismatch shouldBe "staged_proof"
  }
}
