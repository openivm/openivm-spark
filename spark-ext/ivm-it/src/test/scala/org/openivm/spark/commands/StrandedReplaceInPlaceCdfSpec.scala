package org.openivm.spark.commands

import java.io.File

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.FeatureGate

import scala.util.{Failure, Success, Try}

/** A same-definition CREATE OR REPLACE of each view in dependency order recovers INCREMENTAL STRICT views once their
  * source lost change history they had not read (#413, #419). It rebuilt such a view through a redefinition, which
  * refuses a view another view reads, one in a lakehouse schema that manages table locations, and one that keeps
  * grouped-window state, so only DROP and CREATE, which drops every reader, recovered it. The view is now recomputed
  * in place, keeping its Delta table and the views that read it. A reader's next refresh applies that recompute
  * exactly or refuses without writing, and its own CREATE OR REPLACE recomputes it in place too.
  */
class StrandedReplaceInPlaceCdfSpec extends SourceHistoryLossScenarios("stranded-replace-in-place") {

  // One state location for the views in a plain database and in a lakehouse schema, which #473 otherwise keeps apart.
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf + (FeatureGate.StateSyncUriKey -> new File(warehouseDir, "remote").toURI.toString)

  private def identity(view: String): (String, String) = {
    val location = meta(view).location
    location -> DeltaLog.forTable(spark, new Path(location)).update().metadata.id
  }

  /** INCREMENTAL STRICT views of a STRING aggregate, an INT aggregate and each group's latest row, and one that reads
    * the STRING aggregate, refreshed once, whose source then loses the history they have not read.
    */
  private def stranded(db: String, prefix: String): Seq[(String, String, String)] = {
    val src = s"$db.${prefix}_src"
    sql(s"CREATE TABLE $src (id INT, g STRING, v INT, owner STRING) USING DELTA")
    sql(
      s"INSERT INTO $src VALUES " +
        (1 to 40).map(i => s"($i, '${"abcde".charAt(i % 5)}', ${i * 7 % 23 + 1}, 'o${i % 4}')").mkString(", ")
    )
    val ranked = s"SELECT id, g, v, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v DESC, id) AS rn FROM $src"
    val views = Seq(
      "agg"  -> s"SELECT g, COUNT(*) AS n, SUM(v) AS s FROM $src GROUP BY g",
      "num"  -> s"SELECT v, COUNT(*) AS n FROM $src GROUP BY v",
      "last" -> s"SELECT id, g, v FROM ($ranked) t WHERE rn = 1",
      "rd"   -> s"SELECT g, s FROM $db.${prefix}_agg"
    ).map { case (code, query) =>
      val view = s"$db.${prefix}_$code"
      create(view, "INCREMENTAL STRICT", query)
      (view, query, "INCREMENTAL STRICT")
    }
    sql(s"INSERT INTO $src VALUES (41, 'a', 9, 'o1')")
    sql(s"UPDATE $src SET v = v + 1 WHERE id IN (3, 7)")
    views.foreach { case (view, query, _) =>
      withClue(s"$view: ") {
        refresh(view)._1 shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
    sql(s"INSERT INTO $src VALUES (42, 'c', 11, 'o3')")
    sql(s"UPDATE $src SET v = v + 2 WHERE id IN (5, 10)")
    sql(s"DELETE FROM $src WHERE id IN (4, 9)")
    sql(s"OPTIMIZE $src")
    ageCommits(src)
    sql(s"VACUUM $src RETAIN 0 HOURS")
    views
  }

  /** In a new session each view the source feeds refuses typed, and a same-definition CREATE OR REPLACE, in dependency
    * order, recomputes it in place. The reader then refreshes exactly or refuses without writing, and its own CREATE OR
    * REPLACE recomputes it in place.
    */
  private def recovered(views: Seq[(String, String, String)]): Unit = {
    ExactTextCdf.forgetProofsForTesting()
    val before = views.map { case (view, _, _) => view -> identity(view) }.toMap
    views.foreach { case (view, query, policy) =>
      withClue(s"$view: ") {
        val version = backingVersion(view)
        Try(refresh(view)) match {
          case Success(_) => create(view, policy, query, orReplace = true)
          case Failure(refused) =>
            if (!view.endsWith("_rd")) refused.getMessage should include("cdf_change_data_unavailable")
            intercept[Exception](create(view, policy, query, orReplace = true)).getMessage should include(
              "INCREMENTAL STRICT"
            )
            backingVersion(view) shouldBe version
            sql(s"REFRESH MATERIALIZED VIEW $view FULL")
        }
        identity(view) shouldBe before(view)
        assertMvCorrect(view, query)
      }
    }
  }

  it(
    "refuses ordinary STRICT restatement before explicit in-place recovery of stranded views that another view reads"
  ) {
    sql("CREATE DATABASE srp_db")
    val views = stranded("srp_db", "srd")
    recovered(views)
    incremental("srp_db.srd", views)
  }

  it("recomputes in place stranded views in a lakehouse schema that manages table locations") {
    FabricLakehouseCatalog.schema(spark, "srp_lake", Some(s"$warehouseDir/srp_house/Tables"))
    val views = stranded("srp_lake", "srl")
    recovered(views)
    incremental("srp_lake.srl", views)
  }
}
