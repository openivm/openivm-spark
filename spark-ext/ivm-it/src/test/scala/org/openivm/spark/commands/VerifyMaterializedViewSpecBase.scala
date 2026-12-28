package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.spark.sql.Row
import org.openivm.spark.common.{DeltaCommitClassifier, FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}

/** Runs `VERIFY MATERIALIZED VIEW` and checks that it changed nothing: the view's catalog row, the Delta versions of
  * the view and its sources, the session's temporary views and the refresh profile.
  */
abstract class VerifyMaterializedViewSpecBase(slug: String) extends IvmParitySpecBase(slug) {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.ProfileRefreshKey        -> "true"
  )

  /** Records a copy of the evidence of refresh `refreshId`, changed by `edit`, as refresh `<refreshId>_<suffix>`. */
  protected def rerecord(refreshId: String, suffix: String)(edit: ObjectNode => Unit): String = {
    val json = new ObjectMapper()
    val evidence = RefreshProfileCatalog
      .scanAll(spark)
      .find(row => row.refreshId == refreshId && row.stepName == RefreshEvidence.StepName)
      .getOrElse(fail(s"No evidence of refresh $refreshId"))
    val copied = s"${refreshId}_$suffix"
    val node   = json.readTree(evidence.detail).asInstanceOf[ObjectNode].put("refresh_id", copied)
    edit(node)
    RefreshProfileCatalog.record(spark, Seq(evidence.copy(refreshId = copied, detail = json.writeValueAsString(node))))
    copied
  }

  protected def verify(mv: String, refreshId: Option[String] = None): Row = {
    val before = untouched(mv)
    val row    = sql(s"VERIFY MATERIALIZED VIEW $mv" + refreshId.fold("")(id => s" AT REFRESH '$id'")).head()
    untouched(mv) shouldBe before
    row
  }

  protected def outcome(row: Row): (String, String) = (row.getAs[String]("status"), row.getAs[String]("reason"))

  protected def counts(row: Row): (Any, Any, Any, Any) =
    (
      row.getAs[Any]("schema_equal"),
      row.getAs[Any]("missing_rows"),
      row.getAs[Any]("extra_rows"),
      row.getAs[Any]("tie_handling")
    )

  protected def versions(row: Row): Map[String, Any] =
    row.getAs[scala.collection.Map[String, Any]]("source_versions").toMap

  private def untouched(mv: String): Seq[Any] = {
    val name = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    val meta = MvCatalog.lookupReadOnly(spark, MvCatalog.publishedName(spark, name)).getOrElse(fail(s"No view $mv"))
    Seq(
      meta,
      DeltaCommitClassifier.latestVersion(spark, meta.location),
      meta.sourceTables.map(source => DeltaCommitClassifier.latestVersion(spark, source)),
      spark.catalog.listTables().collect().filter(_.isTemporary).map(_.name).toSeq.sorted,
      RefreshProfileCatalog.scanAll(spark).size
    )
  }
}
