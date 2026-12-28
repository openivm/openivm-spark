package org.openivm.spark.commands

import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.analysis.UnresolvedRelation
import org.apache.spark.sql.catalyst.expressions.SubqueryExpression
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, View}
import org.apache.spark.sql.catalyst.rules.Rule

/** Test only. Reports the views of one database the way a Fabric lakehouse does (#321): under a database name the
  * namespace they were published in does not spell, and, with [[FabricNameEncoding.FolderKey]], with the folder a
  * lakehouse gives each view beside its schema's tables. With [[FabricNameEncoding.ResolveKey]], a relation named under
  * the reported database resolves as the published one, as it does in a lakehouse. It changes nothing unless both
  * [[FabricNameEncoding.DatabaseKey]] and [[FabricNameEncoding.ReportedKey]] are set.
  */
class FabricNameEncodingExtension extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    extensions.injectPostHocResolutionRule(FabricNameEncoding(_))
    extensions.injectResolutionRule(FabricNameResolution(_))
  }
}

object FabricNameEncoding {
  val DatabaseKey = "spark.openivm.test.fabric.database"
  val ReportedKey = "spark.openivm.test.fabric.reported"
  val FolderKey   = "spark.openivm.test.fabric.folder"
  val ResolveKey  = "spark.openivm.test.fabric.resolve"
}

final case class FabricNameResolution(session: SparkSession) extends Rule[LogicalPlan] {
  import FabricNameEncoding._

  override def apply(plan: LogicalPlan): LogicalPlan =
    (session.conf.getOption(DatabaseKey), session.conf.getOption(ReportedKey)) match {
      case (Some(database), Some(reported)) if session.conf.getOption(ResolveKey).contains("true") =>
        plan.resolveOperatorsUp {
          case relation: UnresolvedRelation
              if relation.multipartIdentifier.size >= 2 &&
                relation.multipartIdentifier.init.last.equalsIgnoreCase(reported) =>
            val parts = relation.multipartIdentifier
            relation.copy(multipartIdentifier = parts.dropRight(2) ++ Seq(database, parts.last))
        }
      case _ => plan
    }
}

final case class FabricNameEncoding(session: SparkSession) extends Rule[LogicalPlan] {
  import FabricNameEncoding._

  override def apply(plan: LogicalPlan): LogicalPlan =
    (session.conf.getOption(DatabaseKey), session.conf.getOption(ReportedKey)) match {
      case (Some(database), Some(reported)) =>
        encode(plan, database, reported, session.conf.getOption(FolderKey).contains("true"))
      case _ => plan
    }

  private def encode(plan: LogicalPlan, database: String, reported: String, folder: Boolean): LogicalPlan =
    plan
      .transformDown {
        case view: View if !view.isTempView && view.desc.identifier.database.contains(database) =>
          val location =
            if (folder) Some(session.sessionState.catalog.defaultTablePath(view.desc.identifier))
            else view.desc.storage.locationUri
          view.copy(desc =
            view.desc.copy(
              identifier = view.desc.identifier.copy(database = Some(reported)),
              storage = view.desc.storage.copy(locationUri = location)
            )
          )
      }
      .transformAllExpressions { case subquery: SubqueryExpression =>
        subquery.withNewPlan(encode(subquery.plan, database, reported, folder))
      }
}
