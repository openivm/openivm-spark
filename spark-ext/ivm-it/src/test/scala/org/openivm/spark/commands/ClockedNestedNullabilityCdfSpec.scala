package org.openivm.spark.commands

import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructType}
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}

/** Delta stores every nested type nullable. A clocked INCREMENTAL STRICT view whose array elements, map values or
  * struct fields are never null refreshes against that stored form, while a real change of a nested type still refuses
  * with a typed reason (#404).
  */
class ClockedNestedNullabilityCdfSpec extends IvmParitySpecBase("clocked-nested-nullability") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val hash = "7d1e3a5c9b2f4e6a8c0d2f4b6e8a1c3d"
  private val T0   = Instant.parse("2026-03-10T10:30:00Z")
  private val T1   = T0.plusSeconds(86400L)

  private def frozen(query: String, at: Instant): String =
    query.replaceAll("(?i)current_date\\(\\)", s"DATE '${at.atOffset(ZoneOffset.UTC).toLocalDate}'")

  private def create(view: String, query: String): Unit = EvaluationClock.withFixedClock(T0) {
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    ).collect()
  }

  private def refresh(view: String, at: Instant): String = EvaluationClock.withFixedClock(at) {
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")
  }

  private def meta(view: String) =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get

  // Whether a type has a nested level that is never null.
  private def strict(dataType: DataType): Boolean = dataType match {
    case a: ArrayType  => !a.containsNull || strict(a.elementType)
    case m: MapType    => !m.valueContainsNull || strict(m.valueType)
    case s: StructType => s.fields.exists(f => !f.nullable || strict(f.dataType))
    case _             => false
  }

  /** A source, the view over it that the clocked views read, and both clocked strategies over `expr`. */
  private def setup(prefix: String, expr: String): Seq[(String, String, String)] = {
    val src = s"${prefix}_ev"
    sql(s"CREATE TABLE $src (k STRING, v STRING, d DATE) USING DELTA")
    sql(s"INSERT INTO $src VALUES ('a', 'x,y', DATE '2026-03-09'), ('b', NULL, DATE '2026-02-08')")
    EvaluationClock.withFixedClock(T0) {
      sql(s"CREATE MATERIALIZED VIEW ${src}_mv REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM $src").collect()
    }
    Seq(
      (
        s"${prefix}_window",
        s"SELECT k, $expr AS c, current_date() AS as_of FROM ${src}_mv",
        RefreshTypeCode.ClockWindowRecomputeName
      ),
      (
        s"${prefix}_calendar",
        s"SELECT k, $expr AS c FROM ${src}_mv WHERE d >= date_sub(current_date(), 30)",
        "GROUP_RECOMPUTE"
      )
    )
  }

  private val shapes = Seq(
    "array"  -> "SPLIT(v, ',')",
    "map"    -> "MAP(k, COALESCE(v, ''))",
    "struct" -> "NAMED_STRUCT('k', k, 'n', COALESCE(v, ''))"
  )

  for ((shape, expr) <- shapes) {
    it(s"refreshes clocked views whose $shape output is never null against its nullable stored form") {
      val prefix = s"cnn_$shape"
      val views  = setup(prefix, expr)
      // Set operations cannot compare maps; compare their JSON.
      val json = if (shape == "map") Set("c") else Set.empty[String]
      for ((view, query, strategy) <- views) {
        create(view, query)
        meta(view).refreshTypeName shouldBe strategy
        strict(spark.sql(frozen(query, T0)).schema("c").dataType) shouldBe true
        strict(spark.table(view).schema("c").dataType) shouldBe false
        refresh(view, T0) should (be("no_pending_deltas") or be("incremental_executed") or be("cdf_net_zero_skip"))
        assertMvCorrect(view, frozen(query, T0), json)
      }
      sql(s"INSERT INTO ${prefix}_ev VALUES ('c', 'z', DATE '2026-03-11')")
      refreshMv(s"${prefix}_ev_mv")
      for ((view, query, _) <- views) {
        refresh(view, T1) shouldBe "incremental_executed"
        assertMvCorrect(view, frozen(query, T1), json)
      }
    }
  }

  it("refuses a clocked view whose stored struct gained a field, naming the column and both types") {
    val views = setup("cnn_grown", "NAMED_STRUCT('k', k, 'n', COALESCE(v, ''))")
    for ((view, query, _) <- views) {
      create(view, query)
      refresh(view, T0) should (be("no_pending_deltas") or be("incremental_executed") or be("cdf_net_zero_skip"))
      spark.sql(s"ALTER TABLE delta.`${mvDataLocation(view)}` ADD COLUMNS (c.extra INT)").collect()
      val recorded = meta(view).lastVersion
      val error    = intercept[Exception](refresh(view, T1))
      withClue(s"$view: ${error.getMessage}") {
        error shouldBe a[DeltaInputRefresh.UnprovenTarget]
        error.asInstanceOf[DeltaInputRefresh.UnprovenTarget].reason shouldBe "target_contract_changed"
        error.getMessage should include("`c` is STRUCT<")
        error.getMessage should include("where the refresh writes STRUCT<")
      }
      meta(view).lastVersion shouldBe recorded
    }
  }
}
