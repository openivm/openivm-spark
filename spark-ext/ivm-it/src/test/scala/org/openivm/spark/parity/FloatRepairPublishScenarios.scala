package org.openivm.spark.parity

import org.apache.spark.sql.DataFrame
import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.{ChangeFeedMode, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

import scala.collection.mutable.ArrayBuffer

/** A refresh of a floating-point SUM, AVG or STDDEV, or of a DECIMAL AVG, publishes one commit on the view's table.
  * The program recomputes every group it changed from its sources after it applies the changes, so a reader between
  * its commits saw sums the recompute had yet to correct, an emptied group as a row with a zero count, or an average
  * beside sums it was not derived from. Every committed version holds exactly the definition's rows at the source
  * versions it published, and a consumer stays exact.
  */
abstract class FloatRepairPublishScenarios(name: String) extends IvmParitySpecBase(name) {
  self: IvmParityMode =>

  /** Grouped views; otherwise scalar ones. */
  protected def grouped: Boolean
  protected def deletionVectors: Boolean = false

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey                               -> "false",
    FeatureGate.StatePathKey                                           -> s"$warehouseDir/state",
    "spark.databricks.delta.properties.defaults.enableDeletionVectors" -> deletionVectors.toString
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  private def sameRows(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  /** @param tables each table the definition reads, its columns and rows
    * @param rounds the statements of each round, over the tables' placeholders
    * @param select the definition over the tables' placeholders
    * @param child  a view over the AUTO view's name, if any
    */
  private def check(
      view: String,
      refreshType: String,
      tables: Seq[(String, String, String)],
      rounds: Seq[Seq[String]],
      select: String,
      child: Option[String => String]
  ): Unit = {
    val names = tables.map { case (placeholder, _, _) => placeholder -> s"${view}_${placeholder.toLowerCase}" }
    def over(query: String, versions: Option[Seq[Long]] = None): String =
      names.zipWithIndex.foldLeft(query) { case (text, ((placeholder, table), i)) =>
        text.replace(placeholder, versions.fold(table)(v => s"$table VERSION AS OF ${v(i)}"))
      }
    def sources: Seq[Long] =
      names.map { case (_, table) => sql(s"DESCRIBE HISTORY $table LIMIT 1").head().getAs[Long]("version") }

    tables.zip(names).foreach { case ((_, columns, rows), (_, table)) =>
      sql(s"CREATE TABLE $table ($columns) USING DELTA")
      sql(s"INSERT INTO $table VALUES $rows")
    }
    val views = Seq("AUTO" -> s"${view}_a", "INCREMENTAL STRICT" -> s"${view}_s").map { case (policy, mv) =>
      sql(
        s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY $policy AS ${over(select)}"
      )
      MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get.refreshTypeName shouldBe
        refreshType
      mv
    }
    val consumer = s"${views.head}_child"
    child.foreach { query =>
      sql(
        s"CREATE MATERIALIZED VIEW $consumer TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"AS ${query(views.head)}"
      )
    }

    val definition = spark.sql(over(select)).schema
    val published  = views.map(mv => mv -> ArrayBuffer(mvDataVersion(mv) -> sources)).toMap
    // The public view casts each stored column to the definition's type, as readers see it.
    def typed(rows: DataFrame): DataFrame =
      rows.select(definition.fields.map(f => rows.col(s"`${f.name}`").cast(f.dataType).as(f.name)).toSeq: _*)
    def storedAt(mv: String, version: Long): DataFrame =
      typed(spark.read.format("delta").option("versionAsOf", version).load(mvDataLocation(mv)))

    rounds.zipWithIndex.foreach { case (statements, round) =>
      statements.foreach(statement => sql(over(statement)))
      views.foreach { mv =>
        withClue(s"$mv round ${round + 1}: ") {
          val start   = mvDataVersion(mv)
          val outcome = refresh(mv)
          val end     = mvDataVersion(mv)
          if (Set("no_pending_deltas", "cdf_net_zero_skip").contains(outcome)) end shouldBe start
          else {
            outcome shouldBe "incremental_executed"
            end shouldBe start + 1
            published(mv) += end -> sources
          }
          assertMvCorrect(mv, over(select))

          if (changeFeedMode == ChangeFeedMode.Cdf && end > start) {
            val feed = spark.read
              .format("delta")
              .option("readChangeFeed", "true")
              .option("startingVersion", start + 1)
              .option("endingVersion", end)
              .load(mvDataLocation(mv))
            def images(kinds: String) = typed(feed.where(s"_change_type IN ($kinds)"))
            val (added, removed)      = (images("'insert','update_postimage'"), images("'delete','update_preimage'"))
            sameRows(added.exceptAll(removed), storedAt(mv, end).exceptAll(storedAt(mv, start)))
            sameRows(removed.exceptAll(added), storedAt(mv, start).exceptAll(storedAt(mv, end)))
          }
        }
      }
      child.foreach { query =>
        withClue(s"$consumer round ${round + 1}: ") {
          Set("incremental_executed", "no_pending_deltas", "cdf_net_zero_skip") should contain(refresh(consumer))
          assertMvCorrect(consumer, query(s"(${over(select)}) AS q"))
        }
      }
    }

    views.foreach { mv =>
      val versions = sql(s"DESCRIBE HISTORY delta.`${mvDataLocation(mv)}`").collect().map(_.getAs[Long]("version"))
      versions.filter(_ >= published(mv).head._1).sorted.toSeq shouldBe published(mv).map(_._1).toSeq
      published(mv).foreach { case (version, at) =>
        withClue(s"$mv version $version (source versions ${at.mkString(", ")}): ") {
          sameRows(storedAt(mv, version), spark.sql(over(select, Some(at))))
        }
      }
    }
  }

  // Groups change, empty, move and come back, the NULL group included. Group z holds 1e16 and 1, so its sum is
  // 1e16 in any order; once 1e16 is deleted the applied change leaves 0 and only the recompute restores 1.
  private val groupTables = Seq(
    (
      "SRC",
      "id INT, g STRING, v INT, d DOUBLE, f FLOAT, owner STRING",
      "(1,'a',10,0.5,0.5,'x'),(2,'a',20,0.25,0.25,'y'),(3,'b',30,1.5,1.5,'x'),(4,'b',40,2.25,2.25,'y')," +
        "(5,'c',50,3.125,3.125,'x'),(6,NULL,60,0.75,0.75,'y'),(7,'e',70,4.5,4.5,'w')"
    ),
    ("LKP", "id STRING, tag STRING", "('x','X'),('y','Y'),('w','W')")
  )
  private val groupRounds = Seq(
    Seq(
      "UPDATE SRC SET d = d + 0.5, f = f + 0.5 WHERE id = 1",
      "DELETE FROM SRC WHERE g = 'c'",
      "UPDATE SRC SET g = 'd' WHERE g = 'b'"
    ),
    Seq("INSERT INTO SRC VALUES (8,'z',80,1e16,1e16,'x'),(9,'z',90,1.0,1.0,'x')", "DELETE FROM SRC WHERE g IS NULL"),
    Seq(
      "DELETE FROM SRC WHERE id = 8",
      "INSERT INTO SRC VALUES (10,NULL,100,0.125,0.125,'y'),(11,'c',110,5.5,5.5,'w')",
      "DELETE FROM LKP WHERE id = 'w'"
    )
  )
  private val groupShapes = Seq[(String, String, String, Option[String => String])](
    (
      "DOUBLE SUM",
      "fgp_sum",
      "SELECT g, SUM(d) AS s FROM SRC GROUP BY g",
      Some(v => s"SELECT g, s FROM $v WHERE s > 1")
    ),
    (
      "DOUBLE AVG",
      "fgp_avg",
      "SELECT g, AVG(d) AS a, COUNT(*) AS n FROM SRC GROUP BY g",
      Some(v => s"SELECT g, a FROM $v")
    ),
    ("FLOAT SUM", "fgp_flt", "SELECT g, SUM(f) AS s, COUNT(*) AS n FROM SRC GROUP BY g", None),
    ("STDDEV", "fgp_std", "SELECT g, STDDEV(v) AS sd, COUNT(*) AS n FROM SRC GROUP BY g", None),
    (
      "two-key",
      "fgp_two",
      "SELECT g, owner, SUM(d) AS s FROM SRC GROUP BY g, owner",
      Some(v => s"SELECT g, owner FROM $v WHERE s > 1")
    ),
    (
      "inner join",
      "fgp_join",
      "SELECT x.g, SUM(x.d) AS s, COUNT(*) AS n FROM SRC x JOIN LKP l ON x.owner = l.id GROUP BY x.g",
      Some(v => s"SELECT g, n FROM $v")
    )
  )

  // The source changes, empties, refills with a NULL and 1e16 beside 1, and loses 1e16.
  private val scalarTables = Seq(
    (
      "SRC",
      "id INT, v INT, d DOUBLE, m DECIMAL(10,2)",
      "(1,10,0.5,1.25),(2,20,0.25,2.50),(3,30,1.5,3.75),(4,40,2.25,4.00),(5,50,3.125,5.50)"
    )
  )
  private val scalarRounds = Seq(
    Seq("INSERT INTO SRC VALUES (6,60,4.5,6.10)", "UPDATE SRC SET d = d + 0.5, m = m + 1 WHERE id = 3"),
    Seq("DELETE FROM SRC"),
    Seq("INSERT INTO SRC VALUES (7,70,1e16,7.20),(8,80,1.0,NULL)"),
    Seq("DELETE FROM SRC WHERE id = 7")
  )
  private val scalarShapes = Seq[(String, String, String, String => String)](
    ("DOUBLE AVG", "fsp_avg", "SELECT AVG(d) AS a, COUNT(*) AS n, SUM(d) AS s FROM SRC", v => s"SELECT a, n FROM $v"),
    ("DOUBLE SUM", "fsp_sum", "SELECT SUM(d) AS s FROM SRC", v => s"SELECT s FROM $v"),
    ("STDDEV", "fsp_std", "SELECT STDDEV(v) AS sd, COUNT(*) AS n FROM SRC", v => s"SELECT sd FROM $v"),
    ("DECIMAL AVG", "fsp_dec", "SELECT AVG(m) AS a, COUNT(*) AS n FROM SRC", v => s"SELECT a, n FROM $v")
  )

  // Spark accumulates a standard deviation row by row. From group a's count, sum and sum of squares, the textbook
  // formula gives 31.003225638633154 for 10, 21, 30, 40 and 90, where Spark gives 31.00322563863315, so CREATE and
  // each recompute must use Spark's aggregate (#341). Group b never changes after CREATE.
  private val deviationTables = Seq(
    (
      "SRC",
      "id INT, g STRING, v INT",
      "(1,'a',10),(2,'a',21),(3,'a',30),(4,'a',40),(9,'a',90),(5,'b',10),(6,'b',21),(7,'b',30),(8,'b',40),(10,'b',90)"
    )
  )
  private val deviationRounds = Seq(
    Seq("DELETE FROM SRC WHERE id = 1"),
    Seq("DELETE FROM SRC WHERE id = 9"),
    Seq("INSERT INTO SRC VALUES (11,'a',10),(12,'a',90)"),
    Seq("UPDATE SRC SET v = 20 WHERE id = 2")
  )

  if (grouped) {
    groupShapes.foreach { case (label, view, select, child) =>
      it(s"publishes each refresh of the grouped $label view in one commit under AUTO and INCREMENTAL STRICT") {
        check(view, "AGGREGATE_GROUP", groupTables, groupRounds, select, child)
      }
    }
    it("stores Spark's own standard deviation of each recomputed group") {
      val select = "SELECT g, COUNT(*) AS n, STDDEV(v) AS sd, VAR_POP(v) AS vp FROM SRC GROUP BY g"
      check("fgp_dev", "AGGREGATE_GROUP", deviationTables, deviationRounds, select, None)
    }
  } else {
    scalarShapes.foreach { case (label, view, select, child) =>
      it(s"publishes each refresh of the scalar $label view in one commit under AUTO and INCREMENTAL STRICT") {
        check(view, "SIMPLE_AGGREGATE", scalarTables, scalarRounds, select, Some(child))
      }
    }
    it("stores Spark's own standard deviation of the recomputed row") {
      val select = "SELECT COUNT(*) AS n, STDDEV(v) AS sd, VAR_POP(v) AS vp FROM SRC WHERE g = 'a'"
      check("fsp_dev", "SIMPLE_AGGREGATE", deviationTables, deviationRounds, select, None)
    }
  }
}

class FloatGroupPublishSpec extends FloatRepairPublishScenarios("float-group-publish") with InterceptMode {
  override protected def grouped: Boolean = true
}

class FloatGroupPublishCdfSpec extends FloatRepairPublishScenarios("float-group-publish") with CdfMode {
  override protected def grouped: Boolean = true
}

class FloatGroupPublishDvCdfSpec extends FloatRepairPublishScenarios("float-group-publish-dv") with CdfMode {
  override protected def grouped: Boolean         = true
  override protected def deletionVectors: Boolean = true
}

class FloatScalarPublishSpec extends FloatRepairPublishScenarios("float-scalar-publish") with InterceptMode {
  override protected def grouped: Boolean = false
}

class FloatScalarPublishCdfSpec extends FloatRepairPublishScenarios("float-scalar-publish") with CdfMode {
  override protected def grouped: Boolean = false
}
