package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{DeltaSourcePolicy, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.jdk.CollectionConverters._
import scala.util.{Failure, Success, Try}

/** A read that skips change commits because the session lists its database is eligible exactly as the same read with
  * written skip options: at EXPLAIN, at CREATE and over refreshes.
  */
class DeltaInputDefaultsEligibilityCdfSpec extends IvmParitySpecBase("delta-input-defaults-eligibility") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StrictRepairEnabledKey   -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val Listed = FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey
  private val Skip   = "WITH ('changeFeedMode'='log', 'skipChangeCommits'='true')"
  private val hash   = "0cc175b9c0f1b6a831c399e269772661"
  private val mapper = new ObjectMapper()
  private val Initial = Seq(
    "('1', 'a', TIMESTAMP_SECONDS(1), 'x', 1)",
    "('2', 'a', TIMESTAMP_SECONDS(2), 'y', 2)",
    "('3', 'b', TIMESTAMP_SECONDS(1), 'z', 1)"
  )
  private val Later = Seq("('4', 'b', TIMESTAMP_SECONDS(3), 'w', 3)", "('5', 'c', TIMESTAMP_SECONDS(4), 'q', 1)")

  private def withConf[A](settings: (String, String)*)(body: => A): A = {
    settings.foreach { case (key, value) => spark.conf.set(key, value) }
    try body
    finally settings.foreach { case (key, _) => spark.conf.unset(key) }
  }

  /** EXPLAIN's verdict, after checking that each input reads its log and skips change commits, or the class of the
    * error EXPLAIN raised.
    */
  private def explained(view: String, query: String): Either[String, Seq[String]] =
    Try(mapper.readTree(sql(s"EXPLAIN CREATE MATERIALIZED VIEW $view AS $query").head().getString(0))) match {
      case Failure(error) => Left(error.getClass.getName)
      case Success(node) =>
        node.get("delta_inputs").get("inputs").elements().asScala.foreach { input =>
          (
            input.get("change_feed_mode").asText(),
            input.get("skip_change_commits").asBoolean()
          ) shouldBe ("log" -> true)
        }
        Right(Seq("eligible", "refresh_type_name", "reason").map(key => String.valueOf(node.get(key))))
    }

  private def create(view: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    ).collect()

  private def refreshed(view: String): (String, String) = {
    val row = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getString(5) -> row.getString(6)
  }

  private def recorded(view: String): (String, Map[String, DeltaSourcePolicy]) = {
    val meta = MvCatalog.lookup(spark, TableIdentifier(view)).get
    meta.refreshTypeName -> DeltaInputs.recordedPolicies(meta)
  }

  /** Compares `shape` over a listed database with the same definition written with skip options. */
  private def compare(db: String, shape: String => String): Unit = {
    spark.sql(s"CREATE DATABASE $db")
    spark.sql(s"CREATE TABLE $db.events (id STRING, k STRING, t TIMESTAMP, v STRING, r INT) USING DELTA")
    spark.sql(s"INSERT INTO $db.events VALUES ${Initial.mkString(", ")}")
    val (listed, written) = (shape(s"$db.events"), shape(s"$db.events $Skip"))
    withConf(Listed -> db, FeatureGate.CreateDefaultRefreshPolicyKey -> "INCREMENTAL STRICT") {
      explained(s"${db}_listed_preview", listed) shouldBe explained(s"${db}_written_preview", written)
      create(s"${db}_listed_mv", listed)
    }
    create(s"${db}_written_mv", written)
    recorded(s"${db}_listed_mv") shouldBe recorded(s"${db}_written_mv")

    Seq(
      s"INSERT INTO $db.events VALUES ${Later.head}",
      s"UPDATE $db.events SET v = 'u' WHERE id = '1'",
      s"INSERT INTO $db.events VALUES ${Later.last}",
      s"DELETE FROM $db.events WHERE id = '2'"
    ).foreach { write =>
      spark.sql(write)
      withClue(write)(refreshed(s"${db}_listed_mv") shouldBe refreshed(s"${db}_written_mv"))
    }
    // Both skip the UPDATE and the DELETE, so each keeps every row ever appended.
    spark.sql(
      s"CREATE TEMP VIEW ${db}_appended AS SELECT * FROM VALUES ${(Initial ++ Later).mkString(", ")} AS e(id, k, t, v, r)"
    )
    Seq("listed", "written").foreach(kind => assertMvCorrect(s"${db}_${kind}_mv", shape(s"${db}_appended")))
  }

  it("classifies raw's latest-candidate MAX_BY over a listed input as over written skip options") {
    compare(
      "dee_arn",
      source => s"""WITH src AS (SELECT CAST(s.k AS STRING) AS arm_id, s.t AS event_time, s.v, s.r AS selection_rank,
           |  CAST(s.id AS STRING) AS notification_id FROM $source s),
           |c AS (SELECT *, NAMED_STRUCT('event_time', event_time, 'v', v) AS candidate FROM src)
           |SELECT arm_id, MAX_BY(candidate, STRUCT(selection_rank, *)) AS winner FROM c GROUP BY arm_id""".stripMargin
    )
  }

  it("classifies a grouped count over a listed input as over written skip options") {
    compare("dee_grp", source => s"SELECT s.k, COUNT(*) AS n, MAX(s.t) AS last_t FROM $source s GROUP BY s.k")
  }

  it("classifies a passthrough projection over a listed input as over written skip options") {
    compare("dee_proj", source => s"SELECT s.id, s.k, s.v FROM $source s")
  }

  it("classifies a ROW_NUMBER dedup over a listed input as over written skip options") {
    compare(
      "dee_dedup",
      source => s"""SELECT id, k, t, v, r FROM (SELECT s.id, s.k, s.t, s.v, s.r,
           |  ROW_NUMBER() OVER (PARTITION BY s.k ORDER BY s.t DESC, s.id, s.v, s.r) AS rn FROM $source s) d
           |WHERE rn = 1""".stripMargin
    )
  }
}
