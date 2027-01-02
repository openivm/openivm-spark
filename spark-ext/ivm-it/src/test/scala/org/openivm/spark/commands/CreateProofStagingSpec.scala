package org.openivm.spark.commands

import java.nio.file.FileAlreadyExistsException
import java.util.UUID

import com.fasterxml.jackson.databind.{ObjectMapper, SerializationFeature}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations, OpenIvmPrecommitTransaction}
import org.apache.spark.sql.delta.actions.{Action, AddFile}
import org.openivm.spark.analyzer.DeltaWriteTransactions
import org.openivm.spark.common.{OpenIvmCreateNotAdoptedException, RewriteLineage}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.collection.mutable.ArrayBuffer

class CreateProofStagingSpec extends IvmParitySpecBase("create-proof-staging") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf ++ Map(
      "spark.databricks.delta.skipEmptyCommits.enabled" -> "true",
      "spark.databricks.delta.stalenessLimit"           -> "1h"
    )

  it("#798 preserves the original CREATE digest for sorted, escaped and supplementary characters") {
    val json    = new ObjectMapper().configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true)
    val file    = AddFile("z.parquet", Map("p" -> "雪🌍\n\"\\", "a" -> "x"), 12L, 1L, dataChange = true)
    val actions = Seq(file, file.copy(path = "a.parquet"), file)
    val canonical = actions.map { action =>
      json.writeValueAsString(json.readValue(Action.fromJson(action.json).json, classOf[Object]))
    }
    CreateRecoveryProof.actionDigest(actions) shouldBe
      RewriteLineage.sha256Utf8(json.writeValueAsString(canonical.sorted.toArray))
  }

  for (retry <- Seq("same_version", "own_commit", "foreign_commit")) {
    it(s"stages only verified CREATE history during an actual Delta retry: $retry") {
      val path  = new Path(spark.conf.get("spark.sql.warehouse.dir"), s"cpst_$retry").toString
      val token = UUID.randomUUID().toString
      val query = "SELECT 1 AS id"
      val plan  = spark.sql(query).queryExecution.analyzed
      val command = CreateMaterializedViewCommand(
        TableIdentifier(s"cpst_$retry"),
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
      val log      = DeltaLog.forTable(spark, new Path(path))
      val attempts = ArrayBuffer.empty[Long]
      val txn = new OpenIvmPrecommitTransaction(log, None, log.update()) {
        override protected def stageCommit(version: Long, actions: Seq[Action]): Unit = {
          attempts += version
          proof.stage(this, actions, token, version)
          if (attempts.size == 1 && retry == "same_version")
            throw new FileAlreadyExistsException("injected Delta commit retry")
          if (attempts.size == 1 && retry == "foreign_commit")
            DeltaWriteTransactions.asAnotherWriter(sql(s"INSERT INTO delta.`$path` VALUES (7)"))
        }
      }
      if (retry == "own_commit") proof.writing(path, token)(sql(s"INSERT INTO delta.`$path` VALUES (1)"))
      txn.updateMetadata(txn.metadata.copy(description = retry))
      if (retry == "foreign_commit") {
        intercept[OpenIvmCreateNotAdoptedException] {
          txn.commit(Seq.empty, DeltaOperations.ManualUpdate)
        }.mismatch shouldBe "staged_proof"
        val absent = CreateRecoveryProof.stagedPath(spark, path, token, 2L)
        absent.getFileSystem(spark.sessionState.newHadoopConf()).exists(absent) shouldBe false
        intercept[OpenIvmCreateNotAdoptedException](proof.verifyStaged(log.update())).mismatch shouldBe "staged_proof"
      } else {
        txn.commit(Seq.empty, DeltaOperations.ManualUpdate) shouldBe (if (retry == "own_commit") 2L else 1L)
        proof.verifyStaged(log.update()).commits.size shouldBe (if (retry == "own_commit") 3 else 2)
      }
      attempts.toSeq shouldBe (if (retry == "same_version") Seq(1L, 1L) else Seq(1L, 2L))
      log.update().version shouldBe (if (retry == "own_commit") 2L else 1L)
      val expected = spark.sql(
        if (retry == "foreign_commit") "SELECT 7 AS id" else s"SELECT 1 AS id WHERE ${retry == "own_commit"}"
      )
      val actual = spark.read.format("delta").load(path)
      actual.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual).count() shouldBe 0L
    }
  }
}
