package org.openivm.spark.commands

import java.io.File

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.types.DataType
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A view derives a DECIMAL AVG from hidden sum and count columns, and a DECIMAL quotient, at the types its sources
  * gave it at CREATE. Once a replacement that overwrites the source's schema, or ALTER COLUMN ... TYPE, gives the
  * averaged column more precision (P), more scale (S) or both (PS), REFRESH ... FULL stores and publishes what a CREATE
  * of the same definition over the same rows does, every hidden and public column's type and value included, and later
  * refreshes keep it exact (#491). Delta 3.2, which Spark 3.5 runs, widens no DECIMAL in place.
  */
abstract class WidenedAverageScenarios(slug: String) extends IvmParitySpecBase(slug) with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "4b9e2c7a1d3f4e5b8a6c0d2e1f3a5b7c"

  /** The database every table and view of the suite lives in. */
  protected def database: String = "default"

  private def q(name: String): String = s"$database.$name"

  private def create(view: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = '$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    ).collect()

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def stored(view: String): DataFrame =
    spark.read
      .format("delta")
      .load(MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get.location)

  private def types(rows: DataFrame): Seq[(String, DataType)] = rows.schema.fields.toSeq.map(f => f.name -> f.dataType)

  /** Widens the source's `x` from DECIMAL(10,2) to `to`, adding `rows`. */
  protected sealed abstract class Widening(val code: String, val title: String) {
    def apply(src: String, to: String, rows: String): Unit
  }

  // A Bronze load that overwrites the table and its schema with the column cast to `to`.
  protected object Replacement extends Widening("rp", "a replacement that overwrites the schema") {
    def apply(src: String, to: String, rows: String): Unit =
      spark
        .sql(s"SELECT id, g, CAST(x AS $to) AS x FROM $src")
        .union(spark.sql(s"SELECT id, g, CAST(x AS $to) AS x FROM VALUES $rows AS t(id, g, x)"))
        .write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(src)
  }

  protected object Alteration extends Widening("al", "ALTER COLUMN ... TYPE") {
    def apply(src: String, to: String, rows: String): Unit = {
      sql(s"ALTER TABLE $src SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true')")
      sql(s"ALTER TABLE $src ALTER COLUMN x TYPE $to")
      sql(s"INSERT INTO $src VALUES $rows")
    }
  }

  protected val Precision: WidenedAverageScenarios.Change = WidenedAverageScenarios.Precision
  protected val Scale: WidenedAverageScenarios.Change     = WidenedAverageScenarios.Scale
  protected val Both: WidenedAverageScenarios.Change      = WidenedAverageScenarios.Both

  /** Each shape's definition over the source; `grp` is the view the reader reads. */
  private def shapes(src: String): Seq[(String, String)] = Seq(
    "all"   -> s"SELECT AVG(x) AS m, COUNT(*) AS n FROM $src",
    "grp"   -> s"SELECT g, AVG(x) AS m FROM $src GROUP BY g",
    "cte"   -> s"WITH per AS (SELECT g, AVG(x) AS m, COUNT(*) AS n FROM $src GROUP BY g) SELECT g, m, n FROM per",
    "sum"   -> s"SELECT g, SUM(x) AS s, AVG(x) AS m FROM $src GROUP BY g",
    "ratio" -> s"SELECT g, SUM(x) / COUNT(*) AS r FROM $src GROUP BY g",
    "twice" -> s"SELECT g, AVG(x) AS m, AVG(x) AS m2 FROM $src GROUP BY g",
    "round" -> s"SELECT g, ROUND(AVG(x), 2) AS rm FROM $src GROUP BY g"
  )

  // A second AVG of the same column shares the first one's hidden sum and count and keeps a DOUBLE derivation, as a
  // CREATE does (ExactDecimalAverage.rewriteInitialLoad), so an average wider than DOUBLE holds is rounded. That shape
  // is checked against a CREATE only.
  private val derivedInDouble = Set("twice")

  // A rebuilt view stores and publishes what a CREATE of the same definition over the same rows does.
  private def sameAsCreate(view: String, fresh: String): Unit = {
    val (rebuilt, created) = (stored(view), stored(fresh))
    withClue(s"$view stores: ")(types(rebuilt) shouldBe types(created))
    withClue(s"$view stored rows: ") {
      rebuilt.exceptAll(created).count() shouldBe 0
      created.exceptAll(rebuilt).count() shouldBe 0
    }
    withClue(s"$view publishes: ")(types(spark.table(view)) shouldBe types(spark.table(fresh)))
    withClue(s"$view published rows: ") {
      spark.table(view).exceptAll(spark.table(fresh)).count() shouldBe 0
      spark.table(fresh).exceptAll(spark.table(view)).count() shouldBe 0
    }
  }

  // The view refuses the wider column and keeps its rows until REFRESH ... FULL rebuilds it.
  private def refuses(view: String): Unit = {
    val before  = spark.table(view).collect().map(_.toString).sorted.toList
    val refused = intercept[org.apache.spark.sql.AnalysisException](refreshMv(view)).getMessage
    refused should include("REFRESH MATERIALIZED VIEW")
    refused should include("FULL")
    spark.table(view).collect().map(_.toString).sorted.toList shouldBe before
  }

  /** Rebuilds each of `kept`, the shapes this suite keeps, and a view that reads `grp`'s average, after `widening`
    * applies `change`, and checks them against a CREATE of each over the same rows, then after an incremental refresh.
    */
  protected def rebuilds(
      widening: Widening,
      change: WidenedAverageScenarios.Change,
      kept: Set[String] = Set.empty
  ): Unit = {
    if (widening == Alteration)
      assume(!io.delta.VERSION.startsWith("3."), s"Delta ${io.delta.VERSION} widens no DECIMAL in place")
    val code   = s"wav_${change.code}_${widening.code}"
    val src    = q(s"${code}_src")
    val views  = shapes(src).filter { case (shape, _) => kept.isEmpty || kept(shape) }
    val name   = (shape: String) => q(s"${code}_$shape")
    val reader = (q(s"${code}_reader"), s"SELECT g, m FROM ${name("grp")}")
    sql(s"CREATE TABLE $src (id INT, g STRING, x DECIMAL(10,2)) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 'a', 10.25), (2, 'b', 20.50), (3, 'a', 99999999.99)")
    views.foreach { case (shape, query) => create(name(shape), query) }
    create(reader._1, reader._2)
    sql(s"INSERT INTO $src VALUES (4, 'b', 1.25)")
    (views.map(v => name(v._1)) :+ reader._1).foreach(v =>
      withClue(s"$v: ")(refresh(v) shouldBe "incremental_executed")
    )
    widening(src, change.to, change.added)
    refuses(name("grp"))
    views.foreach { case (shape, _) => sql(s"REFRESH MATERIALIZED VIEW ${name(shape)} FULL").collect() }
    // The reader reads `m`, whose type the rebuild of `grp` changed.
    refuses(reader._1)
    sql(s"REFRESH MATERIALIZED VIEW ${reader._1} FULL").collect()
    val checked = views.map { case (shape, query) => (shape, name(shape), query) } :+ ("reader", reader._1, reader._2)
    checked.foreach { case (_, view, query) => create(s"${view}_fresh", query) }
    checked.foreach { case (shape, view, query) =>
      sameAsCreate(view, s"${view}_fresh")
      if (!derivedInDouble(shape)) assertMvCorrect(view, query)
    }
    sql(s"INSERT INTO $src VALUES ${change.later}")
    checked.foreach { case (shape, view, query) =>
      Seq(view, s"${view}_fresh").foreach(v => withClue(s"$v: ")(refresh(v) shouldBe "incremental_executed"))
      sameAsCreate(view, s"${view}_fresh")
      if (!derivedInDouble(shape)) assertMvCorrect(view, query)
    }
  }
}

object WidenedAverageScenarios {

  /** A widening of `x` to `to` that adds `added`, rows only the wider type holds, and then `later`. */
  final case class Change(code: String, to: String, added: String, later: String)

  val Precision: Change =
    Change("p", "DECIMAL(12,2)", "(5, 'a', 9999999999.99), (6, 'c', 1.55)", "(9, 'a', 8888888888.88), (10, 'd', 2.50)")
  val Scale: Change = Change(
    "s",
    "DECIMAL(12,4)",
    "(5, 'c', 0.0001), (6, 'c', 0.0002), (7, 'c', 0.0001), (8, 'a', 1.5555)",
    "(9, 'c', 0.0003), (10, 'd', 2.5001)"
  )
  val Both: Change = Change(
    "ps",
    "DECIMAL(14,4)",
    "(5, 'a', 9999999999.9999), (6, 'c', 0.0001), (7, 'c', 0.0002), (8, 'c', 0.0001)",
    "(9, 'a', 8888888888.8888), (10, 'c', 0.0003)"
  )
}

class WidenedAverageCdfSpec extends WidenedAverageScenarios("widened-average") {
  it("rebuilds every derived shape after a replacement adds precision as a CREATE does")(
    rebuilds(Replacement, Precision)
  )
  it("rebuilds every derived shape after a replacement adds scale as a CREATE does")(rebuilds(Replacement, Scale))
}

class WidenedAverageBothCdfSpec extends WidenedAverageScenarios("widened-average-both") {
  it("rebuilds every derived shape after a replacement adds precision and scale as a CREATE does")(
    rebuilds(Replacement, Both)
  )
  it("rebuilds every derived shape after ALTER COLUMN ... TYPE adds precision and scale as a CREATE does")(
    rebuilds(Alteration, Both)
  )
}

class WidenedAverageLakehouseCdfSpec extends WidenedAverageScenarios("widened-average-lakehouse") {
  override protected lazy val database: String = {
    val location = s"${new File(warehouseDir, "wav_house").getAbsolutePath}/Tables/wav_lk"
    sql(s"CREATE DATABASE wav_lk LOCATION 'file:$location'")
    "wav_lk"
  }

  it("rebuilds an AVG view in a lakehouse schema, and its reader, after a replacement as a CREATE does")(
    rebuilds(Replacement, Both, Set("grp"))
  )
}
