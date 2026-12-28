package org.openivm.spark.parity

import org.apache.spark.sql.DataFrame
import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.{ChangeFeedMode, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}

import scala.collection.mutable.ArrayBuffer

/** An affected-groups aggregate refresh publishes one commit on the view's table (#331). Every committed
  * version holds every group, so a reader of any version (a SQL endpoint, a Direct Lake model framed at it)
  * never sees groups missing, and a chained view stays exact.
  */
abstract class AtomicGroupPublishScenarios extends IvmParitySpecBase("atomic-group-publish") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StatePathKey             -> s"$warehouseDir/state"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  // Groups appear (c, d, e, NULL) and vanish (c, NULL), cross the HAVING threshold both ways and move between
  // groups through a key update. A NULL group nets to zero while absent, then returns as an unmatched NULL key.
  private val rounds = Seq(
    Seq("INSERT INTO SRC VALUES (6,'a',1,50),(7,'c',1,5)"),
    Seq(
      "UPDATE SRC SET v = v + 1 WHERE id = 2",
      "DELETE FROM SRC WHERE id = 3 OR g IS NULL OR g = 'c'",
      "INSERT INTO SRC VALUES (8,'d',2,36)"
    ),
    Seq(
      "INSERT INTO SRC VALUES (11,NULL,1,2)",
      "DELETE FROM SRC WHERE id = 11",
      "UPDATE SRC SET g = 'd', k = 2 WHERE id = 6",
      "INSERT INTO SRC VALUES (12,'e',3,1)"
    ),
    Seq("INSERT INTO SRC VALUES (9,NULL,1,3)", "DELETE FROM SRC WHERE id = 4", "UPDATE SRC SET v = 40 WHERE id = 1")
  )

  private def sameRows(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  /** @param select the definition over `SRC`
    * @param stored the rows the view's Delta table holds over `SRC`: every group, before any HAVING
    * @param child  a view over the view's name
    * @param incrementalChild false when the child cannot be maintained incrementally: no view over a
    *                         HAVING view compiles, so only AUTO accepts one and rebuilds it in full
    */
  private def check(
      view: String,
      policy: String,
      refreshType: String,
      backed: Boolean,
      select: String,
      stored: String,
      child: String => String,
      incrementalChild: Boolean = true
  ): Unit = {
    val src = s"${view}_src"
    def over(query: String, version: Option[Long] = None): String =
      query.replace("SRC", version.fold(src)(v => s"$src VERSION AS OF $v"))
    def sourceVersion: Long = sql(s"DESCRIBE HISTORY $src LIMIT 1").head().getAs[Long]("version")
    def create(name: String, query: String, viewPolicy: String): Unit =
      sql(
        s"CREATE MATERIALIZED VIEW $name TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY $viewPolicy AS $query"
      )

    sql(s"CREATE TABLE $src (id INT, g STRING, k INT NOT NULL, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,'a',1,10),(2,'b',1,20),(3,'a',2,30),(4,'b',1,40),(5,NULL,1,7)")
    // A consumed view's program stages its affected keys apart from the cascade it publishes.
    val views = Seq(s"${view}_solo", view)
    views.foreach(create(_, over(select), policy))
    create(s"${view}_child", child(view), if (incrementalChild) policy else "AUTO")
    views.foreach { name =>
      val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(name)).get
      meta.refreshTypeName shouldBe refreshType
      meta.usesBackingDataTable shouldBe backed
    }

    val columns   = spark.sql(over(stored)).columns.toSeq
    val published = views.map(name => name -> ArrayBuffer(mvDataVersion(name) -> sourceVersion)).toMap
    def storedAt(name: String, version: Long): DataFrame =
      spark.read
        .format("delta")
        .option("versionAsOf", version)
        .load(mvDataLocation(name))
        .select(columns.head, columns.tail: _*)

    rounds.zipWithIndex.foreach { case (statements, round) =>
      statements.foreach(statement => sql(over(statement)))
      views.foreach { name =>
        withClue(s"$name round ${round + 1}: ") {
          val start = mvDataVersion(name)
          refresh(name) shouldBe "incremental_executed"
          val end = mvDataVersion(name)
          end shouldBe start + 1
          published(name) += end -> sourceVersion
          assertMvCorrect(name, over(select))

          if (changeFeedMode == ChangeFeedMode.Cdf) {
            val feed = spark.read
              .format("delta")
              .option("readChangeFeed", "true")
              .option("startingVersion", start + 1)
              .option("endingVersion", end)
              .load(mvDataLocation(name))
            def images(kinds: String) =
              feed.where(s"_change_type IN ($kinds)").select(columns.head, columns.tail: _*)
            val (added, removed) = (images("'insert','update_postimage'"), images("'delete','update_preimage'"))
            sameRows(added.exceptAll(removed), storedAt(name, end).exceptAll(storedAt(name, start)))
            sameRows(removed.exceptAll(added), storedAt(name, start).exceptAll(storedAt(name, end)))
          }
        }
      }
      withClue(s"${view}_child round ${round + 1}: ") {
        val outcome = refresh(s"${view}_child")
        if (incrementalChild)
          Set("incremental_executed", "no_pending_deltas", "cdf_net_zero_skip") should contain(outcome)
        assertMvCorrect(s"${view}_child", child(s"(${over(select)}) AS q"))
      }
    }

    views.foreach { name =>
      val path     = mvDataLocation(name)
      val versions = sql(s"DESCRIBE HISTORY delta.`$path`").collect().map(_.getAs[Long]("version")).toSeq
      versions.filter(_ >= published(name).head._1).sorted shouldBe published(name).map(_._1).toSeq
      published(name).foreach { case (version, source) =>
        withClue(s"$name version $version (source version $source): ") {
          sameRows(storedAt(name, version), spark.sql(over(stored, Some(source))))
        }
      }
    }
  }

  private val having = "SELECT g, SUM(v) AS s FROM SRC GROUP BY g HAVING SUM(v) > 35"
  private val minMax = "SELECT g, MIN(v) AS lo, MAX(v) AS hi FROM SRC GROUP BY g"
  private val counted =
    "SELECT g, k, MIN(v) AS lo, MAX(v) AS hi, COUNT(*) AS n FROM SRC GROUP BY g, k"

  private def havingChild(view: String)  = s"SELECT COUNT(*) AS group_count, SUM(s) AS total FROM $view"
  private def minMaxChild(view: String)  = s"SELECT g, hi - lo AS spread FROM $view WHERE hi > lo"
  private def countedChild(view: String) = s"SELECT k, SUM(n) AS members, MIN(lo) AS lowest FROM $view GROUP BY k"

  Seq("AUTO" -> "a", "INCREMENTAL STRICT" -> "s").foreach { case (policy, suffix) =>
    it(s"publishes a HAVING aggregate's backing table in one commit per refresh ($policy)") {
      check(
        s"agp_having_$suffix",
        policy,
        "AGGREGATE_HAVING",
        backed = true,
        having,
        "SELECT g, SUM(v) AS s FROM SRC GROUP BY g",
        havingChild,
        incrementalChild = false
      )
    }

    it(s"publishes a MIN/MAX aggregate's backing table in one commit per refresh ($policy)") {
      check(s"agp_minmax_$suffix", policy, "AGGREGATE_GROUP", backed = true, minMax, minMax, minMaxChild)
    }

    it(s"publishes an unbacked MIN/MAX aggregate in one commit per refresh ($policy)") {
      check(s"agp_counted_$suffix", policy, "AGGREGATE_GROUP", backed = false, counted, counted, countedChild)
    }
  }
}
