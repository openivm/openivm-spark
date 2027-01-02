package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.delta.{DeltaLog, OptimisticTransaction}
import org.apache.spark.sql.delta.actions.AddFile
import org.apache.spark.sql.functions.lit
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Delta stores an empty text partition key as NULL, so a refresh can miss the stored rows it must replace (#819). */
class EmptyTextPartitionsCdfSpec extends IvmParitySpecBase("empty-text-partitions") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"                                      -> "UTC",
    "spark.databricks.delta.properties.defaults.enableChangeDataFeed" -> "true",
    FeatureGate.StateSyncAsyncEnabledKey                              -> "false"
  )

  private val subscribed = " WITH ('changeFeedMode'='cdf','skipChangeCommits'='true')"

  private val shapes = Seq[(String, String => String)](
    "joined group" -> (p =>
      s"SELECT COUNT(*) AS n, SUM(s.v) AS total, s.k FROM ${p}_s s LEFT JOIN ${p}_d d ON s.j = d.j GROUP BY s.k"
    ),
    "group over a UNION ALL" -> (p =>
      s"SELECT COUNT(*) AS n, k FROM (SELECT k FROM ${p}_s UNION ALL SELECT k FROM ${p}_s WHERE v > 15) u GROUP BY k"
    ),
    "filtered group"    -> (p => s"SELECT COUNT(*) AS n, SUM(v) AS total, k FROM ${p}_s GROUP BY k HAVING COUNT(*) > 0"),
    "group partitioned by its smallest text" -> (p => s"SELECT COUNT(*) AS n, j, MIN(k) AS k FROM ${p}_s GROUP BY j"),
    "joined projection" -> (p => s"SELECT s.id, s.v, d.label, s.k FROM ${p}_s s LEFT JOIN ${p}_d d ON s.j = d.j"),
    "latest row" -> (p =>
      s"SELECT id, v, k FROM (SELECT id, v, k, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC, id DESC) AS rn " +
        s"FROM ${p}_s) WHERE rn = 1"
    ),
    "subscribed latest row" -> (p =>
      s"SELECT id, v, k FROM (SELECT id, v, k, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC, id DESC) AS rn " +
        s"FROM ${p}_s$subscribed) WHERE rn = 1"
    )
  )

  private def create(p: String, query: String, keys: String*): String = {
    sql(s"CREATE TABLE ${p}_s (id INT, v INT, j STRING, k STRING) USING DELTA")
    sql(s"CREATE TABLE ${p}_d (j STRING, label STRING) USING DELTA")
    keys.zipWithIndex.foreach { case (key, i) => insert(p, i + 1, key) }
    sql(s"INSERT INTO ${p}_d VALUES ('x', 'X')")
    sql(s"CREATE MATERIALIZED VIEW ${p}_mv PARTITIONED BY (k) REFRESH POLICY INCREMENTAL STRICT AS $query")
    s"${p}_mv"
  }

  private def insert(p: String, id: Int, key: String): Unit = {
    sql(s"INSERT INTO ${p}_s VALUES ($id, ${id * 10}, 'x', $key)")
    ()
  }

  private def state(view: String): (MvMetadata, Set[String], Long, Seq[Row]) = {
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    val tables = spark.catalog.listTables().collect().map(_.name).toSet
    (meta, tables, mvDataVersion(view), spark.table(view).collect().toSeq.sortBy(_.toString))
  }

  private def refused(view: String): Unit = {
    ExactTextCdf.forgetProofsForTesting()
    val before = state(view)
    val error  = intercept[Exception](refreshMv(view)).getMessage
    error should startWith("MATERIALIZED_VIEW_EMPTY_PARTITION_KEY")
    error should include("NULLIF(..., '')")
    error should include("`k`")
    state(view) shouldBe before
  }

  shapes.zipWithIndex.foreach { case ((shape, query), i) =>
    it(s"refuses an empty text partition key in a $shape and keeps its rows") {
      val p    = s"etp$i"
      val body = query(p)
      val view = create(p, body, "'k'", "NULL")
      def exact(): Unit = {
        ExactTextCdf.forgetProofsForTesting()
        refreshMv(view)
        assertMvCorrect(view, body.replace(subscribed, ""))
      }
      // NULL keys alone are no empty ones.
      insert(p, 3, "NULL")
      exact()
      insert(p, 4, "''")
      refused(view)
      insert(p, 5, "'k'")
      refused(view)
      // A view that skips changes never reads the delete, so its input can't take the key back.
      if (!body.contains(subscribed)) {
        sql(s"DELETE FROM ${p}_s WHERE k = ''")
        exact()
      }
    }
  }

  it("refuses an empty text partition key in a calendar set that only adds new rows") {
    val arms = Seq("etps_a", "etps_b").map { feed =>
      sql(s"CREATE TABLE $feed (k STRING, d DATE) USING DELTA")
      sql(s"INSERT INTO $feed VALUES ('k', current_date())")
      sql(s"CREATE MATERIALIZED VIEW ${feed}_stage REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM $feed")
      s"SELECT k FROM ${feed}_stage WHERE d <= current_date()"
    }
    val query =
      s"WITH members AS (${arms.mkString(" UNION ")}) SELECT 'x' AS t, k FROM members UNION ALL SELECT 'y' AS t, 'z' AS k"
    sql(s"CREATE MATERIALIZED VIEW etps_mv PARTITIONED BY (k) REFRESH POLICY AUTO AS $query")
    val id = spark.sessionState.sqlParser.parseTableIdentifier("etps_mv")
    MvCatalog.lookup(spark, id).get.properties.contains(RollingSetAppend.Property) shouldBe true
    sql("INSERT INTO etps_a VALUES ('', current_date())")
    refreshMv("etps_a_stage")
    refused("etps_mv")
  }

  it("writes the unchanged rows of a MERGE where Delta has no fast copy") {
    val view = create("etpf", shapes.head._2("etpf"), "'k'", "NULL")
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    BackingWrite.refresh(spark, Some(meta)) {
      val log  = DeltaLog.forTable(spark, new Path(meta.location))
      val rows = spark.table(view)
      def copied(data: DataFrame) =
        (new OptimisticTransaction(log, None, log.update()) with BackingWrite).writeFiles(data, fastCopy = true)
      copied(rows).collect { case add: AddFile => add.numLogicalRecords.get }.sum shouldBe 2L
      val error = intercept[Exception](copied(rows.withColumn("k", lit("")))).getMessage
      error should startWith("MATERIALIZED_VIEW_EMPTY_PARTITION_KEY")
    }
  }

  it("refuses a CREATE whose first load has an empty text partition key") {
    val error = intercept[Exception](create("etpc", shapes.head._2("etpc"), "'k'", "''")).getMessage
    error should startWith("MATERIALIZED_VIEW_EMPTY_PARTITION_KEY")
    spark.catalog.tableExists("etpc_mv") shouldBe false
    sql("DELETE FROM etpc_s WHERE k = ''")
    sql(s"CREATE MATERIALIZED VIEW etpc_mv PARTITIONED BY (k) REFRESH POLICY INCREMENTAL STRICT AS ${shapes.head._2("etpc")}")
    assertMvCorrect("etpc_mv", shapes.head._2("etpc"))
  }
}
