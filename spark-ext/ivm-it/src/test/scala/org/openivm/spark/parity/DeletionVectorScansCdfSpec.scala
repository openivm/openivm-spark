package org.openivm.spark.parity

import java.time.Instant
import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart}
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.{DeltaLog, DeltaParquetFileFormat}
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.openivm.spark.commands.EvaluationClock
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.optimizer.DeletionVectorScans
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Delta lists a table's files to settle the deletion-vector check of each scan it plans. Spark copies a CTE into
  * every reference, so a definition whose CTEs read one another many times holds many scans of a few tables. Planning
  * it, and creating or refreshing a view over it, must not list the files again for each copy, and every copy must
  * still read exactly the rows Delta's deletion vectors keep.
  */
class DeletionVectorScansCdfSpec extends IvmParitySpecBase("deletion-vector-scans") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey                               -> "false",
    "spark.sql.session.timeZone"                                       -> "UTC",
    "spark.databricks.delta.properties.defaults.enableDeletionVectors" -> "true"
  )

  private val T0      = Instant.parse("2026-03-10T10:30:00Z")
  private val started = new ConcurrentLinkedQueue[String]

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.sparkContext.addSparkListener(new SparkListener {
      override def onJobStart(start: SparkListenerJobStart): Unit =
        started.add(Option(start.properties).flatMap(p => Option(p.getProperty("spark.jobGroup.id"))).getOrElse(""))
    })
  }

  /** Spark jobs started while `body` runs; with `own`, only those this thread started. */
  private def jobsOf(own: Boolean)(body: => Unit): Int = {
    val group = s"dvs-${UUID.randomUUID()}"
    OpenIvmCostCountBus.drain(spark.sparkContext)
    started.clear()
    spark.sparkContext.setJobGroup(group, group)
    try body
    finally spark.sparkContext.clearJobGroup()
    OpenIvmCostCountBus.drain(spark.sparkContext)
    started.toArray.count(g => !own || g == group)
  }

  private def tables(prefix: String): Unit = Seq("a", "b").foreach { t =>
    sql(s"CREATE TABLE ${prefix}_$t (k INT, d DATE, v INT) USING DELTA")
    sql(
      s"INSERT INTO ${prefix}_$t VALUES (1, DATE '2026-03-01', 1), (1, DATE '2026-03-02', 2), " +
        "(2, DATE '2026-03-01', 3), (3, DATE '2026-03-03', 4)"
    )
  }

  /** Copies of `prefix`'s tables that cannot hold a deletion vector: the rows every read must return. */
  private def copies(prefix: String): Unit = Seq("a", "b").foreach { t =>
    spark.sql(
      s"CREATE OR REPLACE TABLE ${prefix}_${t}_rows USING DELTA " +
        s"TBLPROPERTIES ('delta.enableDeletionVectors' = 'false') AS SELECT * FROM ${prefix}_$t"
    )
  }

  /** Two tables read through CTEs in which each level reads the one below three times, so the plan Spark builds holds
    * 4 * 3^(depth - 1) scans of the two tables: 12 at depth 2 and 108 at depth 4.
    */
  private def query(prefix: String, depth: Int, where: String = "", suffix: String = ""): String = {
    val latest = Seq("a", "b").map { t =>
      s"p_$t AS (SELECT k, d, v FROM (SELECT k, d, v, " +
        s"ROW_NUMBER() OVER (PARTITION BY k ORDER BY d DESC, STRUCT(*)) AS rn FROM ${prefix}_$t$suffix) WHERE rn = 1)"
    }
    val first = "c1 AS (SELECT a.k, a.d, a.v + b.v AS v FROM p_a a JOIN p_b b ON a.k = b.k " +
      "UNION ALL SELECT b.k, b.d, b.v FROM p_b b JOIN p_a a ON a.k = b.k)"
    val levels = (2 to depth).map { l =>
      s"c$l AS (SELECT x.k, x.d, x.v + y.v AS v FROM c${l - 1} x JOIN c${l - 1} y ON x.k = y.k AND x.d = y.d " +
        s"UNION ALL SELECT k, d, v FROM c${l - 1})"
    }
    s"WITH ${(latest ++ Seq(first) ++ levels).mkString(", ")} " +
      s"SELECT k, d, SUM(v) AS v, COUNT(*) AS n FROM c$depth $where GROUP BY k, d"
  }

  private def switched[A](on: Boolean)(body: => A): A = {
    spark.conf.set(FeatureGate.DeletionVectorScansEnabledKey, on.toString)
    try body
    finally spark.conf.unset(FeatureGate.DeletionVectorScansEnabledKey)
  }

  private def bag(text: String): Map[Row, Int] =
    spark.sql(text).collect().toSeq.groupBy(identity).map { case (row, all) => row -> all.size }

  private def planned(text: String): Unit = {
    spark.sql(text).queryExecution.executedPlan
    ()
  }

  private def flatPlanning(prefix: String): Unit = {
    planned(query(prefix, 2))
    val few  = jobsOf(own = true)(planned(query(prefix, 2)))
    val many = jobsOf(own = true)(planned(query(prefix, 4)))
    withClue(s"planning 12 scans started $few jobs and 108 scans $many: ")(many should be <= few)
  }

  private def exact(prefix: String): Unit = {
    copies(prefix)
    Seq(2, 3).foreach { depth =>
      val rows = bag(query(prefix, depth, suffix = "_rows"))
      bag(query(prefix, depth)) shouldBe rows
      switched(on = false)(bag(query(prefix, depth))) shouldBe rows
    }
  }

  it("plans 108 copies of two scans with no more Spark jobs than 12 copies") {
    tables("dvs_q")
    flatPlanning("dvs_q")
    exact("dvs_q")
  }

  it("keeps file paths without selecting the row index after a deletion vector") {
    sql("CREATE TABLE dvs_path USING DELTA AS SELECT /*+ COALESCE(1) */ id AS k FROM range(100)")
    val path = sql("SELECT _metadata.file_path FROM dvs_path").head().getString(0)
    sql("DELETE FROM dvs_path WHERE k = 0")
    val files = DeltaLog.forTable(spark, TableIdentifier("dvs_path")).update().allFiles
    files.filter("deletionVector IS NOT NULL").count() shouldBe 1L
    val expected = (1L until 100L).map(k => Row(k, path) -> 1).toMap
    bag("SELECT k, _metadata.file_path FROM dvs_path") shouldBe expected
    bag("SELECT k, _metadata.file_path FROM dvs_path VERSION AS OF 1 WHERE k > 0") shouldBe expected
    sql(s"""MERGE INTO dvs_path AS tgt
           |USING (SELECT k, _metadata.file_path AS fp FROM dvs_path WHERE k = 1) AS src
           |ON tgt.k = src.k AND src.fp = '$path'
           |WHEN MATCHED THEN UPDATE SET k = src.k + 1000""".stripMargin)
    bag("SELECT k FROM dvs_path") shouldBe (2L until 100L).map(k => Row(k) -> 1).toMap.updated(Row(1001L), 1)
  }

  it("reads every copy exactly after a DELETE and an UPDATE wrote deletion vectors") {
    tables("dvs_d")
    sql("DELETE FROM dvs_d_a WHERE v = 2")
    sql("UPDATE dvs_d_b SET v = v + 100 WHERE k = 2")
    Seq("dvs_d_a", "dvs_d_b").foreach { table =>
      val files = DeltaLog.forTable(spark, TableIdentifier(table)).update().allFiles
      withClue(s"$table: ")(files.filter("deletionVector IS NOT NULL").count() should be > 0L)
    }
    flatPlanning("dvs_d")
    exact("dvs_d")
  }

  it("leaves every scan to Delta's planner when switched off") {
    tables("dvs_s")
    sql("DELETE FROM dvs_s_a WHERE v = 2")
    def scans(on: Boolean): Set[(String, Boolean, Boolean)] = switched(on) {
      spark
        .sql(query("dvs_s", 2))
        .queryExecution
        .optimizedPlan
        .collectWithSubqueries { case scan: LogicalRelation => scan }
        .map { scan =>
          val relation = scan.relation.asInstanceOf[HadoopFsRelation]
          (
            relation.location.rootPaths.head.getName,
            relation.options.contains(DeletionVectorScans.SettledOption),
            scan.output.exists(_.name == DeltaParquetFileFormat.IS_ROW_DELETED_COLUMN_NAME)
          )
        }
        .toSet
    }
    scans(on = false) shouldBe Set(("dvs_s_a", false, false), ("dvs_s_b", false, false))
    scans(on = true) shouldBe Set(("dvs_s_a", false, true), ("dvs_s_b", true, false))
  }

  it("creates a STRICT view over 108 scan copies with fewer than one job per extra copy, and refreshes it exactly") {
    tables("dvs_v")
    def definition(depth: Int, suffix: String = "") =
      query("dvs_v", depth, "WHERE d >= DATE_SUB(CURRENT_DATE(), 365)", suffix)
    def refresh(hours: Long): Unit = Seq(2, 4).foreach { depth =>
      EvaluationClock.withFixedClock(T0.plusSeconds(hours * 3600L))(refreshMv(s"dvs_v$depth"))
    }
    def exact(): Unit = {
      copies("dvs_v")
      Seq(2, 4).foreach { depth =>
        MvCatalog
          .lookup(spark, TableIdentifier(s"dvs_v$depth"))
          .get
          .refreshTypeName shouldBe RefreshTypeCode.ClockWindowRecomputeName
        assertMvCorrect(s"dvs_v$depth", definition(depth, "_rows").replace("CURRENT_DATE()", "DATE '2026-03-10'"))
      }
    }
    val created = Seq(2, 4).map { depth =>
      depth -> jobsOf(own = false)(EvaluationClock.withFixedClock(T0) {
        sql(s"CREATE MATERIALIZED VIEW dvs_v$depth REFRESH POLICY INCREMENTAL STRICT AS ${definition(depth)}")
          .collect()
      })
    }.toMap
    // Depth 4 plans 96 more scans each time: a listing per scan would add at least one job for each.
    withClue(s"CREATE jobs $created: ")(created(4) - created(2) should be < 96)
    exact()

    sql("INSERT INTO dvs_v_a VALUES (4, DATE '2026-03-04', 5)")
    refresh(1L)
    exact()
    sql("DELETE FROM dvs_v_b WHERE v = 3")
    sql("UPDATE dvs_v_a SET v = v + 10 WHERE k = 1")
    refresh(2L)
    exact()
  }
}
