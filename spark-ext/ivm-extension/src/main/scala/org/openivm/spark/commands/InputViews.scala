package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.openivm.spark.common.{DeltaSourcePolicy, MvMetadata, StatementSnapshots}

import scala.jdk.CollectionConverters._
import scala.util.Try

/** The ordinary catalog views a materialized view reads its inputs through. Another owner can redefine them, and some
  * refreshes can't follow that: a Delta subscription binds their definitions, and no refresh adds an input table.
  */
private[commands] object InputViews {

  /** The digest of each such view's definition, by name, as the view was created or last refreshed through it. */
  val Property = "_ivm_input_views"

  /** The eligibility reason of a view that every refresh refuses after a redefinition, followed by `:` and the views. */
  val Reason = "input_view_changed"

  private val json = new ObjectMapper()

  def record(plan: LogicalPlan): Map[String, String] = {
    val views = RefreshEvidence.inputViewDigests(plan)
    if (views.isEmpty) Map.empty
    else {
      val node = json.createObjectNode()
      views.toSeq.sorted.foreach { case (name, digest) => node.put(name, digest) }
      Map(Property -> json.writeValueAsString(node))
    }
  }

  /** The views whose definition differs from the recorded one, or every one `plan` reads when none was recorded. */
  def changed(meta: MvMetadata, plan: LogicalPlan): Seq[String] = {
    val now = RefreshEvidence.inputViewDigests(plan)
    val recorded = meta.properties
      .get(Property)
      .toSeq
      .flatMap { saved =>
        json.readValue(saved, classOf[java.util.Map[String, String]]).asScala
      }
      .toMap
    (now.keySet ++ recorded.keySet).filter(name => now.get(name) != recorded.get(name)).toSeq.sorted
  }

  /** The redefined views that make every refresh of `meta`'s view refuse, if any. Costs an analysis of its query only
    * for a view that recorded one.
    */
  def blocking(spark: SparkSession, meta: MvMetadata): Seq[String] =
    if (!meta.properties.contains(Property)) Nil
    else
      Try {
        val plan  = StatementSnapshots.analysis(spark, meta.querySql)
        val views = changed(meta, plan)
        if (views.isEmpty || meta.properties.contains(DeltaSourcePolicy.Property)) views
        else if (addedInputs(meta, plan).nonEmpty) views
        else Nil
      }.getOrElse(Nil)

  private def addedInputs(meta: MvMetadata, plan: LogicalPlan): Seq[String] =
    MvCommandHelper.collectSourceSchemas(plan)._1.filterNot(meta.sourceTables.contains)

  /** Names the redefined views in `views`, for a refusal's message. */
  def named(views: Seq[String]): String =
    if (views.isEmpty) "" else s" Redefined catalog view: ${views.mkString(", ")}."

  /** The refusal of a view whose query reads other tables than it recorded, when a redefined catalog view is why. */
  def otherInputs(spark: SparkSession, meta: MvMetadata, plan: LogicalPlan): Option[AnalysisException] = {
    val sources = MvCommandHelper.collectSourceSchemas(plan)._1
    val added   = sources.filterNot(meta.sourceTables.contains)
    val removed = meta.sourceTables.filterNot(sources.contains)
    Some(changed(meta, plan)).filter(_.nonEmpty && (added.nonEmpty || removed.nonEmpty)).map { views =>
      val view = MvCommandHelper.sqlIdent(meta.name)
      def list(label: String, tables: Seq[String]) =
        if (tables.isEmpty) None else Some(s"$label ${tables.mkString(", ")}")
      new AnalysisException(
        "_LEGACY_ERROR_TEMP_2273",
        Map(
          "message" -> (s"MATERIALIZED_VIEW_INPUT_VIEW_CHANGED: Materialized view $view reads other tables than its " +
            s"last refresh (${(list("added", added) ++ list("removed", removed)).mkString("; ")}).${named(views)} " +
            s"Nothing was changed. ${RefreshPolicyTransition.wedgedRecovery(spark, view, meta)}")
        )
      )
    }
  }
}
