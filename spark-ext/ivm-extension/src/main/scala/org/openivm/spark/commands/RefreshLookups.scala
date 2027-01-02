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

/** What a refresh that uses the lookup cache is about to look up one by one, looked up at the same time. Nothing here
  * decides anything: the checks that need an answer find it there, or look it up, and fail, as they do without it.
  */
private[commands] object RefreshLookups {
  import MvCommandHelper._

  /** Under the view's locks: the catalog entries of the view and its sources and the latest commit of every table the
    * checks before planning read, then the relations those checks resolve by name.
    */
  def held(spark: SparkSession, name: TableIdentifier, view: MvMetadata): Unit = ahead {
    val public    = MvCatalog.qualifiedName(spark, name)
    val backing   = if (view.usesBackingDataTable) Seq(dataTableId(public)) else Nil
    val published = view.properties.get(PublishedTable.Table).map(_ => PublishedTable.sibling(spark, view)).toSeq
    val entries = (Seq(public) ++ backing ++ published)
      .filter(_.catalog.forall(_.equalsIgnoreCase("spark_catalog"))) ++ view.sourceTables.flatMap { source =>
      SessionCatalogLookup.sessionIdentifier(spark, spark.sessionState.sqlParser.parseMultipartIdentifier(source))
    }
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
    * it as every refresh does, and, for each source, the commits after the version the view last read and the versions
    * around it.
    */
  def planning(spark: SparkSession, name: TableIdentifier, view: MvMetadata, cursors: Map[String, Long]): Unit = ahead {
    if (StatementRelations.lookAhead(spark, view.sourceTables.distinct :+ sqlIdent(name))) StatementSnapshots.admit()
    cursors.foreach { case (source, cursor) =>
      DeltaTableVersion
        .deltaLogOption(spark, source)
        .foreach(log => StatementSnapshots.lookAhead(log, cursor, Seq(cursor, cursor + 1L)))
    }
  }

  private def ahead(look: => Unit): Unit =
    if (StatementSnapshots.remembers) try look
    catch { case NonFatal(_) | _: LinkageError => () }
}