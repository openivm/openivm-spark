package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.util.QueryExecutionListener
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.collection.mutable.ArrayBuffer

class AlignedLookupRepairCdfSpec extends IvmParitySpecBase("aligned-lookup-repair") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(
      FeatureGate.StateSyncAsyncEnabledKey   -> "false",
      "spark.sql.autoBroadcastJoinThreshold" -> "25MB",
      "spark.sql.adaptive.enabled"           -> "true"
    )

  private def check(prefix: String, nullSafe: Boolean): Unit = {
    val hash     = "0123456789abcdef0123456789abcdef"
    val fact     = s"${prefix}_facts"
    val lookup   = s"${prefix}_lookup"
    val view     = s"${prefix}_view"
    val equality = if (nullSafe) "<=>" else "="
    sql(s"CREATE TABLE $fact (k BIGINT, id BIGINT, uri STRING) USING DELTA")
    sql(s"CREATE TABLE $lookup (k BIGINT, label STRING) USING DELTA")
    sql(
      s"""INSERT INTO $fact SELECT id % 2000, id, concat('https://source/', id)
         |FROM range(20000)
         |UNION ALL SELECT NULL, -1, 'https://source/null'""".stripMargin
    )
    sql(s"INSERT INTO $lookup VALUES (1, 'old'), (2, 'kept'), (NULL, 'old null')")
    val body =
      s"""SELECT f.k, f.id, regexp_replace(f.uri, '^https://', '') AS path,
         |       CASE WHEN l.label IS NULL THEN 'unmatched' ELSE l.label END AS label
         |FROM $fact f LEFT JOIN $lookup l ON f.k $equality l.k
         |WHERE f.uri IS NOT NULL""".stripMargin
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $body"
    )
    val factsInDomains = ArrayBuffer.empty[Boolean]
    val listener = new QueryExecutionListener {
      override def onSuccess(name: String, qe: QueryExecution, durationNs: Long): Unit =
        if (name == "left_join_domain") {
          val readsFacts = qe.optimizedPlan.exists {
            case relation: LogicalRelation =>
              relation.relation match {
                case files: HadoopFsRelation => files.location.rootPaths.exists(_.getName == fact)
                case _                       => false
              }
            case _ => false
          }
          factsInDomains.synchronized(factsInDomains += readsFacts)
        }
      override def onFailure(name: String, qe: QueryExecution, error: Exception): Unit = ()
    }

    val columns  = Seq("k", "id", "path", "label")
    val affected = if (nullSafe) "k = 1 OR k IS NULL" else "k = 1"
    Seq(
      s"DELETE FROM $lookup WHERE k = 1 OR k IS NULL",
      s"INSERT INTO $lookup VALUES (1, 'new'), (NULL, 'new null')"
    ).zipWithIndex.foreach { case (change, cycle) =>
      val version = mvDataVersion(view)
      val prior   = spark.read.format("delta").option("versionAsOf", version).load(mvDataLocation(view))
      sql(change)
      spark.listenerManager.register(listener)
      val receipt =
        try {
          val result = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
          OpenIvmCostCountBus.drain(spark.sparkContext)
          result
        } finally spark.listenerManager.unregister(listener)
      receipt.getAs[String]("outcome") shouldBe "incremental_executed"
      receipt.getAs[String]("reason") shouldBe "left_join_affected_keys"
      assertMvCorrect(view, body)
      val latest = sql(body)
      val cdf = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", version + 1)
        .load(mvDataLocation(view))
      for ((operation, images) <- Seq("delete" -> prior, "insert" -> latest)) {
        val expected = images.where(affected).selectExpr(columns: _*)
        val actual   = cdf.where(s"_change_type = '$operation'").selectExpr(columns: _*)
        withClue(s"cycle $cycle $operation: ") {
          actual.exceptAll(expected).count() shouldBe 0L
          expected.exceptAll(actual).count() shouldBe 0L
        }
      }
      cdf.count() shouldBe (if (nullSafe) 22L else 20L)
    }
    val domains = factsInDomains.synchronized(factsInDomains.toList)
    domains should not be empty
    domains.forall(!_) shouldBe true
  }

  it("traces ordinary lookup keys without rereading facts and ignores NULL lookup keys") {
    check("alr_eq", nullSafe = false)
  }

  it("traces null-safe lookup keys without rereading facts and repairs the NULL owner") {
    check("alr_ns", nullSafe = true)
  }
}
