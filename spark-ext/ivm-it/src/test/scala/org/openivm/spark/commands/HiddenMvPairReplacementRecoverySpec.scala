package org.openivm.spark.commands

import java.nio.file.Paths
import java.time.Instant

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, RewriteLineage}
import org.scalatest.funspec.AnyFunSpec

object HiddenMvPairReplacementRecoveryDriver {
  private val parent = TableIdentifier("hpr_replace_parent", Some("default"))
  private val left   = "hpr_replace_left"
  private val right  = "hpr_replace_right"
  private val oldBody =
    s"WITH core AS (SELECT l.id, l.amount + r.adjustment AS total FROM $left l JOIN $right r ON l.id = r.id) " +
      "SELECT total, current_timestamp() AS tick FROM core"
  private val newBody = oldBody.replace("l.amount + r.adjustment", "l.amount + r.adjustment + 100")
  private val first   = Instant.parse("2025-01-01T00:00:00Z")
  private val second  = Instant.parse("2025-01-02T00:00:00Z")

  private def statement(replace: Boolean, body: String): String = {
    val verb = if (replace) "CREATE OR REPLACE" else "CREATE"
    val hash = RewriteLineage.sha256Utf8(body)
    s"$verb MATERIALIZED VIEW ${parent.unquotedString} " +
      s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
      s"REFRESH POLICY INCREMENTAL STRICT AS $body"
  }

  def main(args: Array[String]): Unit = {
    val root  = Paths.get(args(0))
    val phase = args(1)
    val point = args(2)
    val spark = HiddenMvPairRecoveryDriver.session(root, profile = true)
    spark.conf.set(FeatureGate.HiddenMvAutoAdmissionEnabledKey, "true")
    spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, "false")
    try {
      val leftPath  = root.resolve("replace-left").toUri.toString
      val rightPath = root.resolve("replace-right").toUri.toString
      if (phase == "crash") {
        spark.sql(
          s"CREATE TABLE $left (id INT, amount BIGINT) USING DELTA LOCATION '$leftPath' " +
            "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
        )
        spark.sql(
          s"CREATE TABLE $right (id INT, adjustment BIGINT) USING DELTA LOCATION '$rightPath' " +
            "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
        )
        spark.sql(s"INSERT INTO $left VALUES (1, 10), (2, 20)")
        spark.sql(s"INSERT INTO $right VALUES (1, 1), (2, 2)")
        EvaluationClock.withFixedClock(first)(spark.sql(statement(replace = false, oldBody)))
        val kill = () => Runtime.getRuntime.halt(73)
        if (point == "before-publication")
          CommandConcurrencyInjection.withBeforeReplacePublication(kill()) {
            EvaluationClock.withFixedClock(second)(spark.sql(statement(replace = true, newBody)))
          }
        else
          CommandConcurrencyInjection.withAfterReplaceRegistration(kill()) {
            EvaluationClock.withFixedClock(second)(spark.sql(statement(replace = true, newBody)))
          }
        throw new AssertionError("Replacement did not reach its crash point")
      } else {
        spark.sql(s"CREATE TABLE $left USING DELTA LOCATION '$leftPath'")
        spark.sql(s"CREATE TABLE $right USING DELTA LOCATION '$rightPath'")
        MaterializedViewReplacement
          .recoverInterrupted(spark, parent, MvCatalog.lookupForRelation(spark, parent))
          .getOrElse(throw new AssertionError("Recovery removed the public materialized view"))
        val expectedBody = if (point == "before-publication") oldBody else newBody
        val at           = if (point == "before-publication") first else second
        val expected     = spark.sql(expectedBody.replace("current_timestamp()", s"TIMESTAMP '${at.toString}'"))
        val actual       = spark.table(parent.unquotedString)
        require(
          actual.exceptAll(expected).count() == 0L && expected.exceptAll(actual).count() == 0L,
          s"Recovery produced a mixed pair at $point"
        )
        val meta = MvCatalog.lookupStored(spark, parent).get
        require(
          !meta.properties.contains(MaterializedViewReplacement.JournalKey),
          "Replacement journal remains pending"
        )
        val pair = HiddenMvRetirement.target(spark, meta)
        require(pair.pair.parent.tableId == meta.properties(org.openivm.spark.common.MvMetadata.TargetDeltaTableIdKey))
        val verified = spark.sql(s"VERIFY MATERIALIZED VIEW ${parent.unquotedString}").head()
        require(verified.getAs[String]("status") == "PASS", verified.toString)
        require(verified.getAs[String]("hidden_core") == pair.name.unquotedString, verified.toString)
        require(verified.getAs[String]("hidden_core_table_id") == pair.pair.child.tableId, verified.toString)
      }
    } finally spark.stop()
  }
}

class HiddenMvPairReplacementRecoverySpec extends AnyFunSpec {
  Seq("before-publication", "after-registration").foreach { point =>
    it(s"recovers a complete ${if (point == "before-publication") "old" else "new"} pair after $point in a fresh JVM") {
      PairRecoveryJvm.run("org.openivm.spark.commands.HiddenMvPairReplacementRecoveryDriver", point)
    }
  }
}
