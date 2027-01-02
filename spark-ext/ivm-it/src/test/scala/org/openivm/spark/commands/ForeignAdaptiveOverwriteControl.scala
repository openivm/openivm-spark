package org.openivm.spark.commands

import java.time.Instant

import org.apache.spark.sql.SaveMode
import org.apache.spark.sql.delta.DeltaOperations
import org.apache.spark.sql.delta.actions.{AddFile, CommitInfo, Metadata, RemoveFile}
import org.openivm.spark.common.{DeltaSourceChanges, DeltaTableVersion, FeatureGate}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class ForeignAdaptiveOverwriteControl extends IvmParitySpecBase("foreign-adaptive-control") with CdfMode {
  override protected def extraSparkConf = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.ProfileRefreshKey -> "true", LeftJoinAffectedKeys.EnabledKey -> "true",
    NestedLeftJoinAffectedKeys.PhysicalKeysEnabled -> "true", AppendOnlyProjection.EnabledKey -> "true")

  for (shape <- Seq("left", "project", "grouped", "clocked"); cdf <- Seq(true, false); adaptive <- Seq(false,true)) {
    it(s"reads an unsigned overwrite (CDF=$cdf, adaptive=$adaptive, $shape)") {
      EvaluationClock.withFixedClock(Instant.parse("2026-03-10T10:30:00Z")) {
        val hash = "02710271027102710271027102710271"
        val name = s"fac_${cdf}_${adaptive}_$shape"
        val src = s"${name}_src"
        val options = if (cdf) "" else " WITH ('changeFeedMode'='log','skipChangeCommits'='false')"
        val from = s"$src$options"
        sql(s"CREATE TABLE $src (d DATE,v INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='$cdf')")
        sql(s"INSERT INTO $src VALUES (DATE '2026-03-03',10),(DATE '2026-03-03',10),(DATE '2026-03-01',30)")
        val dim = s"${name}_labels"
        val lookup = s"${name}_lookup"
        if (shape == "left") {
          sql(s"CREATE TABLE $dim (v INT, label STRING) USING DELTA")
          sql(s"INSERT INTO $dim VALUES (10,'a'),(10,'a'),(20,'b')")
          sql(s"CREATE MATERIALIZED VIEW $lookup REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM $dim")
        }
        val body = shape match {
          case "left" => s"SELECT f.d,f.v,l.label FROM $from f LEFT JOIN $lookup l ON f.v=l.v"
          case "project" => s"SELECT d,v FROM $from"
          case "grouped" => s"SELECT d,COUNT(*) AS n,SUM(v) AS v FROM $from GROUP BY d"
          case "clocked" => s"SELECT d,COUNT(*) AS n,SUM(v) AS v FROM $from WHERE d >= date_sub(current_date(),7) GROUP BY d"
        }
        sql(s"CREATE MATERIALIZED VIEW $name TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT AS $body")
        if (shape == "left") {
          sql(s"INSERT INTO $dim VALUES (20,'c')")
          refreshMv(lookup)
        }
        val input = DeltaTableVersion.registeredDeltaLogOption(spark,src).get
        val txn = input.startTransaction(None,None)
        txn.metadata.configuration("delta.enableChangeDataFeed") shouldBe cdf.toString
        if (adaptive) txn.updateMetadata(txn.metadata.copy(configuration =
          txn.metadata.configuration.updated(DeltaSourceChanges.AdaptiveFileSize,"128m")))
        val updated = sql("SELECT * FROM VALUES (DATE '2026-03-04',20),(DATE '2026-03-04',20),(DATE '2026-03-01',35) AS t(d,v)")
        val version = txn.commit(PublishedTable.replace(txn,updated),DeltaOperations.Write(SaveMode.Overwrite))
        val actions = input.getChanges(version,failOnDataLoss=true).next()._2
        actions.exists(_.isInstanceOf[Metadata]) shouldBe adaptive
        actions.exists { case f: AddFile => f.dataChange; case _ => false } shouldBe true
        actions.exists { case f: RemoveFile => f.dataChange; case _ => false } shouldBe true
        val info = actions.collectFirst { case i: CommitInfo => i }.get
        info.operation shouldBe "WRITE"
        info.userMetadata.forall(_.isEmpty) shouldBe true
        val outcome = sql(s"REFRESH MATERIALIZED VIEW $name EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")
        assertMvCorrect(name,body.replace(from,src).replace("current_date()","DATE '2026-03-10'"))
        outcome shouldBe (if (cdf) "incremental_executed" else "correctness_repair_executed")
      }
    }
  }
}
