package org.openivm.spark.parity

import org.apache.spark.sql.DataFrame
import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.{ChangeFeedMode, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}

import scala.collection.mutable.ArrayBuffer

/** A scalar aggregate publishes each refresh as one commit on the view's table (#338). Every committed version
  * holds the view's one row, so a reader of any version (a SQL endpoint, a Direct Lake model framed at it) never
  * sees the view empty, and a chained view stays exact.
  */
abstract class ScalarPublishScenarios extends IvmParitySpecBase("scalar-publish") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StatePathKey             -> s"$warehouseDir/state"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  // A new maximum; an update, the maximum deleted and a new minimum; every row the filter keeps deleted; every
  // row deleted; rows inserted into the empty source; and every remaining value set to NULL.
  private val rounds = Seq(
    Seq("INSERT INTO SRC VALUES (6, 50)"),
    Seq("UPDATE SRC SET v = v + 1 WHERE id = 2", "DELETE FROM SRC WHERE id = 6", "INSERT INTO SRC VALUES (7, 3)"),
    Seq("DELETE FROM SRC WHERE v > 15"),
    Seq("DELETE FROM SRC"),
    Seq("INSERT INTO SRC VALUES (8, 25), (9, NULL)"),
    Seq("UPDATE SRC SET v = NULL WHERE id = 8")
  )

  private def sameRows(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  /** @param select the definition over `SRC`
    * @param child  a view over the view's name
    */
  private def check(
      view: String,
      policy: String,
      select: String,
      child: String => String,
      filtered: Boolean = false
  ): Unit = {
    val src = s"${view}_src"
    def over(query: String, version: Option[Long] = None): String =
      query.replace("SRC", version.fold(src)(v => s"$src VERSION AS OF $v"))
    def sourceVersion: Long = sql(s"DESCRIBE HISTORY $src LIMIT 1").head().getAs[Long]("version")
    def create(name: String, query: String): Unit =
      sql(
        s"CREATE MATERIALIZED VIEW $name TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY $policy AS $query"
      )

    sql(s"CREATE TABLE $src (id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10), (2, 20), (3, 30), (4, 40), (5, 7)")
    create(view, over(select))
    create(s"${view}_child", child(view))
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
      .get
      .refreshTypeName shouldBe "SIMPLE_AGGREGATE"

    val columns   = spark.sql(over(select)).columns.toSeq
    val published = ArrayBuffer(mvDataVersion(view) -> sourceVersion)
    def storedAt(version: Long): DataFrame =
      spark.read
        .format("delta")
        .option("versionAsOf", version)
        .load(mvDataLocation(view))
        .select(columns.head, columns.tail: _*)

    rounds.zipWithIndex.foreach { case (statements, round) =>
      statements.foreach(statement => sql(over(statement)))
      withClue(s"$view round ${round + 1}: ") {
        val start = mvDataVersion(view)
        refresh(view) shouldBe "incremental_executed"
        val end = mvDataVersion(view)
        end shouldBe start + 1
        published += end -> sourceVersion
        assertMvCorrect(view, over(select))

        if (changeFeedMode == ChangeFeedMode.Cdf) {
          val feed = spark.read
            .format("delta")
            .option("readChangeFeed", "true")
            .option("startingVersion", start + 1)
            .option("endingVersion", end)
            .load(mvDataLocation(view))
          def images(kinds: String) =
            feed.where(s"_change_type IN ($kinds)").select(columns.head, columns.tail: _*)
          val (added, removed) = (images("'insert','update_postimage'"), images("'delete','update_preimage'"))
          sameRows(added.exceptAll(removed), storedAt(end).exceptAll(storedAt(start)))
          sameRows(removed.exceptAll(added), storedAt(start).exceptAll(storedAt(end)))
        }
      }
      withClue(s"${view}_child round ${round + 1}: ") {
        val name = s"${view}_child"
        if (filtered && round + 1 == 4) {
          val before = mvDataVersion(name)
          val expected =
            if (changeFeedMode == ChangeFeedMode.Intercept) "runtime_empty_delta_skip" else "incremental_executed"
          refresh(name) shouldBe expected
          mvDataVersion(name) shouldBe before
        } else if (filtered && round + 1 == 5) {
          val before = mvDataVersion(name)
          refresh(name) shouldBe "incremental_executed"
          mvDataVersion(name) shouldBe before + 1
        } else Set("incremental_executed", "no_pending_deltas", "cdf_net_zero_skip") should contain(refresh(name))
        assertMvCorrect(name, child(s"(${over(select)}) AS q"))
      }
    }

    val versions = sql(s"DESCRIBE HISTORY delta.`${mvDataLocation(view)}`").collect().map(_.getAs[Long]("version"))
    versions.filter(_ >= published.head._1).sorted.toSeq shouldBe published.map(_._1).toSeq
    published.foreach { case (version, source) =>
      withClue(s"$view version $version (source version $source): ") {
        val rows = storedAt(version)
        rows.count() shouldBe 1L
        sameRows(rows, spark.sql(over(select, Some(source))))
      }
    }
  }

  Seq("AUTO" -> "a", "INCREMENTAL STRICT" -> "s").foreach { case (policy, suffix) =>
    it(s"publishes COUNT, SUM and MAX in one commit per refresh ($policy)") {
      check(
        s"scp_max_$suffix",
        policy,
        "SELECT COUNT(*) AS n, SUM(v) AS s, MAX(v) AS hi FROM SRC",
        view => s"SELECT n, hi FROM $view"
      )
    }

    it(s"publishes MIN and MAX in one commit per refresh ($policy)") {
      check(
        s"scp_minmax_$suffix",
        policy,
        "SELECT MIN(v) AS lo, MAX(v) AS hi FROM SRC",
        view => s"SELECT hi - lo AS spread FROM $view"
      )
    }

    it(s"publishes a filtered MIN with AVG and COUNT in one commit per refresh ($policy)") {
      check(
        s"scp_where_$suffix",
        policy,
        "SELECT MIN(v) AS lo, AVG(v) AS a, COUNT(*) AS n FROM SRC WHERE v > 15",
        view => s"SELECT lo, n FROM $view",
        filtered = true
      )
    }

    // The running sums and the average they derive must change together: no version pairs new counts with an old
    // average.
    it(s"publishes AVG with COUNT and SUM in one commit per refresh ($policy)") {
      check(
        s"scp_avg_$suffix",
        policy,
        "SELECT AVG(v) AS a, COUNT(*) AS n, SUM(v) AS s FROM SRC",
        view => s"SELECT a, n FROM $view"
      )
    }
  }

  it("keeps a filtered COUNT and SUM in one commit per refresh") {
    check(
      "scp_sum",
      "AUTO",
      "SELECT COUNT(*) AS n, SUM(v) AS s FROM SRC WHERE v > 15",
      view => s"SELECT n, s FROM $view",
      filtered = true
    )
  }
}
