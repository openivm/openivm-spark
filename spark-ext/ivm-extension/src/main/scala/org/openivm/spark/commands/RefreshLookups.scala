package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{
  DeltaSourcePolicy,
  DeltaTableVersion,
  MvCatalog,
  MvMetadata,
  SessionCatalogLookup,
  StatementRelations,
  StatementSnapshots
}

import scala.util.control.NonFatal

/** What a refresh that plans with the lookup cache is about to look up one by one, looked up at the same time. Nothing
  * here decides anything: what needs an answer finds it there, or looks it up, and fails, as it does without it.
  */
private[commands] object RefreshLookups {
  import MvCommandHelper._

  /** Under the view's locks: the catalog entries, the relations and the latest commits that the checks before planning
    * read.
    */
  def held(spark: SparkSession, name: TableIdentifier, view: MvMetadata): Unit = ahead(spark) {
    val public    = MvCatalog.qualifiedName(spark, name)
    val backing   = if (view.usesBackingDataTable) Seq(dataTableId(public)) else Nil
    val published = view.properties.get(PublishedTable.Table).map(_ => PublishedTable.sibling(spark, view)).toSeq
    // Only the checks of a publication ask for the sources already here.
    val sources =
      if (published.isEmpty) Nil
      else
        view.sourceTables.flatMap { source =>
          SessionCatalogLookup.sessionIdentifier(spark, spark.sessionState.sqlParser.parseMultipartIdentifier(source))
        }
    StatementRelations.lookAhead(
      spark,
      names = (Seq(sqlIdent(name)) ++ published.map(sqlIdent)).distinct,
      entries = (Seq(public) ++ backing ++ published).filter(_.catalog.forall(_.equalsIgnoreCase("spark_catalog"))),
      sources = sources,
      logs = upstreamMvDependencies(metaName(name), Some(view)).map(_.deltaLogDataPath).distinct.map(new Path(_))
    )
  }

  /** Before planning: a query of each relation a refresh in session `spark` reads, which asks for the user's rights to
    * it as every refresh does, and, for each source, a listing of its commits since the version the view last read. The
    * query of a view over one source asks for that source alone, so nothing is gained by asking first. A view that
    * declares how it reads its inputs lists their commits only once it has planned.
    */
  def planning(
      spark: SparkSession,
      name: TableIdentifier,
      view: MvMetadata,
      cursors: Map[String, Long]
  ): Unit = ahead(spark) {
    val sources = view.sourceTables.distinct
    if (sources.size > 1 && StatementRelations.lookAhead(spark, sources :+ sqlIdent(name))) StatementSnapshots.admit()
    if (!view.properties.contains(DeltaSourcePolicy.Property))
      cursors.foreach { case (source, cursor) =>
        DeltaTableVersion
          .deltaLogOption(spark, source)
          .foreach(StatementSnapshots.lookAhead(_, cursor))
      }
  }

  // A refresh that cannot look ahead looks as one without the cache does.
  private def ahead(spark: SparkSession)(look: => Unit): Unit =
    if (StatementSnapshots.remembers)
      try look
      catch { case NonFatal(_) | _: LinkageError => StatementSnapshots.planned(spark) }
}
