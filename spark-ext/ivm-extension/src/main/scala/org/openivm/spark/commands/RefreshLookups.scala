package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{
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
  def held(spark: SparkSession, name: TableIdentifier, view: MvMetadata): Unit = ahead {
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
    val entries =
      (Seq(public) ++ backing ++ published).filter(_.catalog.forall(_.equalsIgnoreCase("spark_catalog"))) ++ sources
    val upstreams = upstreamMvDependencies(metaName(name), Some(view)).map(_.deltaLogDataPath)
    val tables    = (view.location +: view.properties.get(PublishedTable.Location).toSeq) ++ upstreams
    StatementRelations.lookAhead(
      spark,
      names = (Seq(sqlIdent(name)) ++ published.map(sqlIdent)).distinct,
      entries = entries.distinct,
      logs = tables.distinct.map(new Path(_))
    )
  }

  /** Under the view's locks again, before its publication: its own and the published entry, and the latest commit of
    * both tables.
    */
  def publishing(spark: SparkSession, name: TableIdentifier, view: MvMetadata): Unit = ahead {
    val tables = Seq(MvCatalog.qualifiedName(spark, name), PublishedTable.sibling(spark, view))
    StatementRelations.lookAhead(
      spark,
      names = tables.map(sqlIdent),
      entries = tables.filter(_.catalog.forall(_.equalsIgnoreCase("spark_catalog"))),
      logs = (view.location +: view.properties.get(PublishedTable.Location).toSeq).distinct.map(new Path(_))
    )
  }

  /** Before planning: a query of each relation a refresh in session `spark` reads, which asks for the user's rights to
    * it as every refresh does, and, for each source, a listing of its commits since the version the view last read.
    */
  def planning(spark: SparkSession, name: TableIdentifier, view: MvMetadata, cursors: Map[String, Long]): Unit = ahead {
    if (StatementRelations.lookAhead(spark, view.sourceTables.distinct :+ sqlIdent(name))) StatementSnapshots.admit()
    cursors.foreach { case (source, cursor) =>
      DeltaTableVersion
        .deltaLogOption(spark, source)
        .foreach(StatementSnapshots.lookAhead(_, cursor))
    }
  }

  // A refresh that cannot look ahead looks as one without the cache does.
  private def ahead(look: => Unit): Unit =
    if (StatementSnapshots.remembers)
      try look
      catch { case NonFatal(_) | _: LinkageError => StatementSnapshots.looksAgain() }
}
