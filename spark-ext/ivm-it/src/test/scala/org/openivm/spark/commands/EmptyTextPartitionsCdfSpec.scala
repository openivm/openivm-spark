package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.{DeltaLog, OptimisticTransaction}
import org.apache.spark.sql.delta.actions.AddFile
import org.apache.spark.sql.functions.lit
import org.openivm.spark.common.{FeatureGate, MvCatalog}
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

  private def newDriver(): Unit = ExactTextCdf.forgetProofsForTesting()

  private def holdsEmpty(view: String): Option[Boolean] = {
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    val id   = DeltaLog.forTable(spark, new Path(meta.location)).update().metadata.id
    meta.properties.get(EmptyTextPartitions.Property).map(_ == id)
  }

  /** Refreshes `view` on a new driver and compares it, and its change feed, with what Delta stores of a recompute. */
  private def exact(view: String, query: String): Unit = {
    newDriver()
    val (before, location) = (mvDataVersion(view), mvDataLocation(view))
    refreshMv(view)
    val stored = NetProjection.storedPartitions(spark.sql(query.replace(subscribed, "")), Set("k"))
    val names  = stored.columns.toSeq
    val held   = spark.table(view).selectExpr(names: _*)
    withClue(s"${held.collect().mkString} instead of ${stored.collect().mkString}: ") {
      held.exceptAll(stored).count() shouldBe 0L
      stored.exceptAll(held).count() shouldBe 0L
    }
    val after = mvDataVersion(view)
    if (after > before) {
      def rows(version: Long) =
        spark.read.format("delta").option("versionAsOf", version).load(location).selectExpr(names: _*)
      val feed = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", before + 1L)
        .load(location)
      def side(kinds: String*) = feed.where(feed("_change_type").isin(kinds: _*)).selectExpr(names: _*)
      val (from, to) = (
        rows(before).unionAll(side("insert", "update_postimage")),
        rows(after).unionAll(side("delete", "update_preimage"))
      )
      from.exceptAll(to).count() shouldBe 0L
      to.exceptAll(from).count() shouldBe 0L
    }
  }

  private val clocked = "view that reads the clock" -> ((p: String) =>
    s"SELECT *, COALESCE(DATEDIFF(CURRENT_DATE(), seen) > 2, TRUE) AS stale FROM (SELECT k, j, SUM(v) AS total, " +
      s"MAX(DATE_ADD(DATE'2026-12-01', id)) AS seen FROM ${p}_s GROUP BY k, j)"
  )

  (shapes :+ clocked).zipWithIndex.foreach { case ((shape, query), i) =>
    it(s"replaces the stored rows of empty and NULL text partition keys together in a $shape") {
      val p    = s"etp$i"
      val body = query(p)
      val view = create(p, body, "'k'", "NULL")
      insert(p, 3, "NULL")
      exact(view, body)
      // NULL keys alone are stored as they are, and cost a refresh nothing.
      holdsEmpty(view) shouldBe None
      insert(p, 4, "''")
      insert(p, 5, "NULL")
      exact(view, body)
      holdsEmpty(view) shouldBe Some(true)
      insert(p, 6, "''")
      exact(view, body)
      if (!body.contains(subscribed)) {
        Seq(
          s"UPDATE ${p}_s SET k = '' WHERE id = 1",
          s"UPDATE ${p}_s SET k = 'k' WHERE id = 4",
          s"INSERT INTO ${p}_s VALUES (7, 70, 'x', 'k')",
          s"DELETE FROM ${p}_s WHERE k = ''"
        ).foreach { change =>
          sql(change)
          withClue(s"$change: ")(exact(view, body))
        }
        holdsEmpty(view) shouldBe Some(false)
      }
    }
  }

  it("repairs the rows of a refresh that stopped after it wrote them") {
    val p    = "etpk"
    val body = shapes.head._2(p)
    val view = create(p, body, "'k'", "NULL")
    insert(p, 3, "''")
    intercept[Exception] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new IllegalStateException("stopped"))(refreshMv(view))
    }
    exact(view, body)
    holdsEmpty(view) shouldBe Some(true)
    sql(s"UPDATE ${p}_s SET k = 'k' WHERE k = ''")
    exact(view, body)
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
  }
}
