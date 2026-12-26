package org.openivm.spark.parity

import org.apache.spark.sql.functions.col
import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}

/** Views whose definitions the compile bridge hands the native compiler in the native dialect. Each view, created under
  * AUTO and INCREMENTAL STRICT, keeps its refresh type, refreshes incrementally and stores Spark's types and rows at
  * CREATE and after each round of changes.
  */
abstract class CompileBridgeRefreshScenarios(name: String) extends IvmParitySpecBase(name) {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StatePathKey             -> s"$warehouseDir/state"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  protected def create(mv: String, policy: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    )

  protected def refresh(mv: String) = sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()

  /** Creates each `(code, query, refresh type)` view as `<prefix>_<code>_a` under AUTO and `<prefix>_<code>_s` under
    * INCREMENTAL STRICT, then runs each round's statements and refreshes every view.
    */
  protected def check(prefix: String, views: Seq[(String, String, String)], rounds: Seq[Seq[String]]): Unit =
    checkNamed(
      for {
        (code, query, refreshType) <- views
        (policy, suffix)           <- Seq("AUTO" -> "a", "INCREMENTAL STRICT" -> "s")
      } yield (s"${prefix}_${code}_$suffix", policy, query, refreshType),
      rounds
    )

  /** Creates each `(view, policy, query, refresh type)` view, then runs each round's statements and refreshes every
    * view. Each view keeps its refresh type, stores Spark's types and returns Spark's rows at CREATE and after each round.
    */
  protected def checkNamed(views: Seq[(String, String, String, String)], rounds: Seq[Seq[String]]): Unit = {
    views.foreach { case (mv, policy, query, _) => withClue(s"$mv CREATE: ")(create(mv, policy, query)) }
    def exact(mv: String, query: String, refreshType: String): Unit = {
      MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get.refreshTypeName shouldBe
        refreshType
      val expected = spark.sql(query)
      val stored = spark.read
        .format("delta")
        .load(mvDataLocation(mv))
        .select(expected.columns.toSeq.map(c => col(s"`$c`")): _*)
      stored.schema.map(_.dataType) shouldBe expected.schema.map(_.dataType)
      val actual = spark.table(mv)
      actual.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual).count() shouldBe 0L
    }
    views.foreach { case (mv, _, query, refreshType) => withClue(s"$mv at CREATE: ")(exact(mv, query, refreshType)) }
    rounds.zipWithIndex.foreach { case (statements, round) =>
      statements.foreach(statement => sql(statement))
      views.foreach { case (mv, _, query, refreshType) =>
        withClue(s"$mv round ${round + 1}: ") {
          refresh(mv).getAs[String]("outcome") should not be "full_refresh_executed"
          exact(mv, query, refreshType)
        }
      }
    }
  }
}
