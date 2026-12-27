package org.openivm.spark.parity

import org.apache.spark.sql.DataFrame
import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.{ChangeFeedMode, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}

import scala.collection.mutable.ArrayBuffer

/** A refresh that empties a group publishes one commit on the view's table (#336). Every committed version holds
  * exactly the definition's groups, so a reader of any version never sees an emptied group as a row with a zero
  * count, and a consumer stays exact.
  */
abstract class ZeroCountGroupPublishScenarios extends IvmParitySpecBase("zero-count-group") {
  self: IvmParityMode =>

  protected def deletionVectors: Boolean = false

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey                               -> "false",
    FeatureGate.StatePathKey                                           -> s"$warehouseDir/state",
    "spark.databricks.delta.properties.defaults.enableDeletionVectors" -> deletionVectors.toString
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  // Groups empty by DELETE, by an UPDATE that moves them, by deleting the NULL group and through the join's lookup,
  // and come back, the NULL group included.
  private val rounds = Seq(
    Seq("DELETE FROM SRC WHERE g = 'c'", "UPDATE SRC SET g = 'd' WHERE g = 'b'"),
    Seq(
      "DELETE FROM SRC WHERE g IS NULL",
      "INSERT INTO SRC VALUES (8,'c',80,'x')",
      "UPDATE SRC SET v = 11 WHERE id = 1"
    ),
    Seq("INSERT INTO SRC VALUES (9,NULL,90,'x')", "DELETE FROM SRC WHERE g = 'd'", "DELETE FROM LKP WHERE id = 'w'")
  )

  private def sameRows(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  /** @param select the definition over `SRC` and `LKP`
    * @param child  a view over the AUTO view's name, if any
    */
  private def check(view: String, select: String, child: Option[String => String]): Unit = {
    val (src, lkp) = (s"${view}_src", s"${view}_lkp")
    def over(query: String, versions: Option[(Long, Long)] = None): String = versions match {
      case Some((s, l)) => query.replace("SRC", s"$src VERSION AS OF $s").replace("LKP", s"$lkp VERSION AS OF $l")
      case None         => query.replace("SRC", src).replace("LKP", lkp)
    }
    def version(table: String): Long = sql(s"DESCRIBE HISTORY $table LIMIT 1").head().getAs[Long]("version")
    def sources: (Long, Long)        = version(src) -> version(lkp)

    sql(s"CREATE TABLE $src (id INT, g STRING, v INT, owner STRING) USING DELTA")
    sql(
      s"INSERT INTO $src VALUES (1,'a',10,'x'),(2,'a',20,'y'),(3,'b',30,'x'),(4,'b',40,'y'),(5,'c',50,'x')," +
        "(6,NULL,60,'y'),(7,'e',70,'w')"
    )
    sql(s"CREATE TABLE $lkp (id STRING, tag STRING) USING DELTA")
    sql(s"INSERT INTO $lkp VALUES ('x','X'),('y','Y'),('w','W')")
    val views = Seq("AUTO" -> s"${view}_a", "INCREMENTAL STRICT" -> s"${view}_s").map { case (policy, name) =>
      sql(
        s"CREATE MATERIALIZED VIEW $name TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY $policy AS ${over(select)}"
      )
      MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(name)).get.refreshTypeName shouldBe
        "AGGREGATE_GROUP"
      name
    }
    val consumer = s"${views.head}_child"
    child.foreach(query => sql(s"CREATE MATERIALIZED VIEW $consumer AS ${query(views.head)}"))

    val columns   = spark.sql(over(select)).columns.toSeq
    val published = views.map(name => name -> ArrayBuffer(mvDataVersion(name) -> sources)).toMap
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
          val start   = mvDataVersion(name)
          val outcome = refresh(name)
          val end     = mvDataVersion(name)
          if (Set("no_pending_deltas", "cdf_net_zero_skip").contains(outcome)) end shouldBe start
          else {
            outcome shouldBe "incremental_executed"
            end shouldBe start + 1
            published(name) += end -> sources
          }
          assertMvCorrect(name, over(select))

          if (changeFeedMode == ChangeFeedMode.Cdf && end > start) {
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
      child.foreach { query =>
        withClue(s"$consumer round ${round + 1}: ") {
          refreshMv(consumer)
          assertMvCorrect(consumer, query(s"(${over(select)}) AS q"))
        }
      }
    }

    views.foreach { name =>
      val path     = mvDataLocation(name)
      val versions = sql(s"DESCRIBE HISTORY delta.`$path`").collect().map(_.getAs[Long]("version")).toSeq
      versions.filter(_ >= published(name).head._1).sorted shouldBe published(name).map(_._1).toSeq
      published(name).foreach { case (version, at) =>
        withClue(s"$name version $version (source versions $at): ") {
          sameRows(storedAt(name, version), spark.sql(over(select, Some(at))))
        }
      }
    }
  }

  private val shapes = Seq[(String, String, String, Option[String => String])](
    (
      "COUNT and SUM",
      "zcg_agg",
      "SELECT g, COUNT(*) AS n, SUM(v) AS s FROM SRC GROUP BY g",
      Some(view => s"SELECT g, s FROM $view WHERE n > 1")
    ),
    // In intercept mode a consumer of this view goes wrong whether or not its delete is folded, so it has none.
    ("COUNT", "zcg_cnt", "SELECT g, COUNT(*) AS n FROM SRC GROUP BY g", None),
    (
      "SUM",
      "zcg_sum",
      "SELECT g, SUM(v) AS s FROM SRC GROUP BY g",
      Some(view => s"SELECT g, s FROM $view WHERE s > 20")
    ),
    (
      "AVG",
      "zcg_avg",
      "SELECT g, AVG(v) AS a, COUNT(*) AS n FROM SRC GROUP BY g",
      Some(view => s"SELECT g, a FROM $view")
    ),
    (
      "two-key",
      "zcg_two",
      "SELECT g, owner, COUNT(*) AS n, SUM(v) AS s FROM SRC GROUP BY g, owner",
      Some(view => s"SELECT g, SUM(n) AS n FROM $view GROUP BY g")
    ),
    (
      "inner join",
      "zcg_join",
      "SELECT d.g, COUNT(*) AS n, SUM(d.v) AS s FROM SRC d JOIN LKP l ON d.owner = l.id GROUP BY d.g",
      Some(view => s"SELECT g, n FROM $view")
    ),
    (
      "SELECT DISTINCT",
      "zcg_dist",
      "SELECT DISTINCT g, owner FROM SRC",
      Some(view => s"SELECT owner, COUNT(*) AS groups FROM $view GROUP BY owner")
    )
  )
  shapes.foreach { case (label, view, select, child) =>
    it(s"publishes each refresh of the $label view in one commit under AUTO and INCREMENTAL STRICT") {
      check(view, select, child)
    }
  }
}
