package org.openivm.spark.commands

import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.util.{Failure, Success, Try}

/** A window over a LEFT JOIN whose only condition compares its sides without an equality, such as a prefix match. A
  * changed left row reaches the owners of its own joined rows, and a changed right row those of the left rows it
  * matches in either image, so the refresh stays exact whichever side the partition reads. A right side that ranks its
  * own rows can't be read whole, so that join is refused.
  */
class UnanchoredLookupWindowCdfSpec extends IvmParitySpecBase("unanchored-lookup-window") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def create(view: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    )

  private def refresh(view: String) =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def refreshesExactly(view: String, query: String, changes: Seq[Seq[String]]): Unit = {
    create(view, query)
    assertMvCorrect(view, query)
    changes.foreach { batch =>
      batch.foreach(sql)
      withClue(s"after ${batch.mkString("; ")}: ") {
        refresh(view).getAs[String]("outcome") shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }

  private def paths(p: String): Unit = {
    sql(s"CREATE TABLE ${p}_seen (id STRING, path STRING, seen INT) USING DELTA")
    sql(s"CREATE TABLE ${p}_rules (location STRING) USING DELTA")
    sql(s"INSERT INTO ${p}_seen VALUES ('a', 'abfss://x/db1/t1', 1), ('d', 'abfss://x/db1/t4', 2)")
    sql(s"INSERT INTO ${p}_rules VALUES ('abfss://x/'), ('abfss://x/db1/')")
  }

  it("keeps the longest declared prefix of each path as either side changes") {
    paths("ulw_a")
    val query =
      """WITH declared AS (SELECT location FROM ulw_a_rules GROUP BY location),
        |located AS (
        |  SELECT s.id, s.path, d.location,
        |    ROW_NUMBER() OVER (PARTITION BY s.id, s.path ORDER BY LENGTH(d.location) DESC, STRUCT(*)) AS rn
        |  FROM ulw_a_seen s LEFT JOIN declared d ON STARTSWITH(s.path, d.location)
        |)
        |SELECT id, path, location FROM located WHERE rn = 1""".stripMargin
    refreshesExactly(
      "ulw_a_longest",
      query,
      Seq(
        Seq(
          "INSERT INTO ulw_a_seen VALUES ('b', 'abfss://x/db2/t2', 3)",
          "INSERT INTO ulw_a_rules VALUES ('abfss://x/db2/')"
        ),
        Seq("INSERT INTO ulw_a_rules VALUES ('abfss://x/db1/t')"),
        Seq("DELETE FROM ulw_a_rules WHERE location = 'abfss://x/db1/t'"),
        Seq("UPDATE ulw_a_seen SET path = 'abfss://y/t1' WHERE id = 'a'"),
        Seq(
          "DELETE FROM ulw_a_rules WHERE location = 'abfss://x/'",
          "INSERT INTO ulw_a_seen VALUES ('c', 'abfss://x/db1/t9', 4)"
        ),
        Seq("DELETE FROM ulw_a_rules", "DELETE FROM ulw_a_seen WHERE id = 'b'")
      )
    )
  }

  it("keeps the latest path under each declared prefix, and the latest path without one") {
    paths("ulw_b")
    val query =
      """SELECT location, id, path FROM (
        |  SELECT d.location, s.id, s.path,
        |    ROW_NUMBER() OVER (PARTITION BY d.location ORDER BY s.seen DESC, STRUCT(*)) AS rn
        |  FROM ulw_b_seen s LEFT JOIN ulw_b_rules d ON STARTSWITH(s.path, d.location)
        |) WHERE rn = 1""".stripMargin
    refreshesExactly(
      "ulw_b_latest",
      query,
      Seq(
        Seq("INSERT INTO ulw_b_seen VALUES ('b', 'abfss://x/db2/t2', 5)"),
        Seq("INSERT INTO ulw_b_rules VALUES ('abfss://x/db2/')"),
        Seq(
          "INSERT INTO ulw_b_seen VALUES ('c', 'abfss://z/t3', 6)",
          "DELETE FROM ulw_b_rules WHERE location = 'abfss://x/'"
        ),
        Seq("UPDATE ulw_b_seen SET seen = 0 WHERE id = 'b'"),
        Seq("INSERT INTO ulw_b_rules VALUES ('abfss://x/')", "DELETE FROM ulw_b_seen WHERE id = 'd'")
      )
    )
  }

  it("refuses a prefix match whose right side ranks its own rows, at CREATE or before its refresh writes") {
    paths("ulw_c")
    sql("CREATE TABLE ulw_c_owners (location STRING, owner STRING) USING DELTA")
    sql("INSERT INTO ulw_c_owners VALUES ('abfss://x/', 'o1'), ('abfss://x/db1/', 'o1'), ('abfss://x/db1/', 'o2')")
    val query =
      """WITH named AS (
        |  SELECT location, ROW_NUMBER() OVER (PARTITION BY owner ORDER BY location DESC, STRUCT(*)) AS rk
        |  FROM ulw_c_owners
        |), located AS (
        |  SELECT s.id, s.path, d.location,
        |    ROW_NUMBER() OVER (PARTITION BY s.id, s.path ORDER BY LENGTH(d.location) DESC, STRUCT(*)) AS rn
        |  FROM ulw_c_seen s LEFT JOIN (SELECT location FROM named WHERE rk = 1) d ON STARTSWITH(s.path, d.location)
        |)
        |SELECT id, path, location FROM located WHERE rn = 1""".stripMargin
    Try(create("ulw_c_ranked", query)) match {
      case Failure(e: AnalysisException) =>
        e.getMessage should (include("OPERATOR_NOT_INCREMENTALIZABLE") and include("equality anchor"))
        spark.catalog.tableExists("ulw_c_ranked") shouldBe false
      case Failure(e) => throw e
      case Success(_) =>
        val start = mvDataVersion("ulw_c_ranked")
        sql("INSERT INTO ulw_c_owners VALUES ('abfss://x/db1/t', 'o3')")
        intercept[IllegalArgumentException](refreshMv("ulw_c_ranked")).getMessage should include("equality anchor")
        mvDataVersion("ulw_c_ranked") shouldBe start
    }
  }
}
