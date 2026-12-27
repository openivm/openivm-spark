package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{CdfWatermarkCatalog, DeltaTableVersion, FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class JoinedCdfPublicationSpec extends IvmParitySpecBase("joined-cdf-publication") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    AppendOnlyProjection.EnabledKey      -> "false",
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StrictRepairEnabledKey   -> "false"
  )

  Seq(
    "native" -> "generate_refresh_sql.compile",
    "direct" -> "direct_cdf_projection_append",
    "union"  -> "direct_cdf_union_append"
  ).foreach { case (writer, step) =>
    it(s"rejects a target RESTORE after a $writer joined append and retries across OPTIMIZE") {
      if (writer != "native")
        restartSpark(
          extraSparkConf ++ Map(
            AppendOnlyProjection.EnabledKey         -> "true",
            AppendOnlyProjection.CdfUnionEnabledKey -> (writer == "union").toString
          )
        )
      val facts  = s"jcp_${writer}_facts"
      val raw    = s"jcp_${writer}_raw"
      val dim    = s"jcp_${writer}_dim"
      val mv     = s"jcp_${writer}_mv"
      val policy = "REFRESH POLICY INCREMENTAL STRICT"
      val hash   = "0123456789abcdef0123456789abcdef"
      sql(s"CREATE TABLE $facts(id INT, k INT) USING DELTA")
      sql(s"CREATE TABLE $raw(k INT, label STRING) USING DELTA")
      sql(s"INSERT INTO $facts VALUES (1,1)")
      sql(s"INSERT INTO $raw VALUES (1,'a'),(2,'b'),(2,'b')")
      sql(s"CREATE MATERIALIZED VIEW $dim $policy AS SELECT * FROM $raw")
      val source =
        if (writer == "union")
          s"(SELECT * FROM $facts WHERE id < 2 UNION ALL SELECT * FROM $facts WHERE id >= 2)"
        else facts
      val query = s"SELECT f.id,d.label FROM $source f JOIN $dim d ON f.k=d.k"
      sql(
        s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') $policy AS $query"
      )
      def guarded() = sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
      def meta      = MvCatalog.lookup(spark, TableIdentifier(mv)).get
      val before    = meta
      val fact      = before.sourceTables.find(_.endsWith(s".$facts")).get
      def cursors   = CdfWatermarkCatalog.getAll(spark, mv, before.sourceTables)
      def steps     = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(mv))
      def receipts  = steps.filter(_.stepName == RefreshEvidence.StepName).map(_.refreshId).toSet
      val consumed  = cursors
      val recorded  = receipts
      val target    = s"delta.`${before.location}`"
      val other     = spark.newSession()
      sql(s"INSERT INTO $facts VALUES (2,2)")
      val end      = DeltaTableVersion.requireLatest(spark, facts)
      var restored = -1L
      val failure = intercept[DeltaInputRefresh.UnprovenTarget] {
        CommandConcurrencyInjection.withBeforeRefreshFinalize {
          val written = mvDataVersion(mv)
          written should be > before.lastVersion
          assertMvCorrect(mv, query)
          meta shouldBe before
          cursors shouldBe consumed
          other.sql(s"RESTORE TABLE $target TO VERSION AS OF ${before.lastVersion}").collect()
          restored = mvDataVersion(mv)
          restored should be > written
        }(guarded())
      }
      failure.getMessage should include("Unproven projection output")
      steps.map(_.stepName) should contain(step)
      assertMvCorrect(mv, s"$query WHERE f.id=1")
      mvDataVersion(mv) shouldBe restored
      meta shouldBe before
      cursors shouldBe consumed
      receipts shouldBe recorded

      val result = CommandConcurrencyInjection.withBeforeRefreshFinalize {
        val written = mvDataVersion(mv)
        written should be > restored
        other.sql(s"OPTIMIZE $target ZORDER BY (id)").collect()
        mvDataVersion(mv) should be > written
      }(guarded())
      result.getAs[String]("outcome") shouldBe "incremental_executed"
      val id      = result.getAs[String]("refresh_id")
      val receipt = new ObjectMapper().readTree(RefreshEvidence.evidence(spark, mv, id))
      receipts shouldBe recorded + id
      steps.filter(_.refreshId == id).map(_.stepName) should contain(step)
      receipt.get("mv_version").asLong() shouldBe mvDataVersion(mv)
      meta.lastVersion shouldBe mvDataVersion(mv)
      cursors(fact) shouldBe end
      assertMvCorrect(mv, query)
      guarded().getAs[String]("outcome") shouldBe "no_pending_deltas"
      assertMvCorrect(mv, query)
    }
  }
}
