package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.SparkContext
import org.apache.spark.internal.Logging
import org.apache.spark.sql.{AnalysisException, Row, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.CatalogTableType
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, ShowTables}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.command.{LeafRunnableCommand, ShowTablesCommand, ShowViewsCommand}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.{CreatePublicationLedger, MvCatalog, MvMetadata, SessionCatalogLookup}
import org.openivm.spark.streaming.StreamingDependencyWitness

import java.util.{Locale, UUID}
import java.util.concurrent.ConcurrentHashMap

import scala.util.control.NonFatal

/** The life of the child that an owned view keeps its inner result in (see [[OwnedInnerView]]), apart from its CREATE
  * and its REFRESH.
  *
  * Every attempt to build a view creates a child of a new generation, and the row that publishes the view names it. So
  * whatever stopped or was replaced, a child is current only if the view's row names its generation, and [[settle]]
  * drops the others. The child's own record says whose it is; its name never does.
  */
private[spark] object OwnedInnerLifecycle extends Logging {
  import MvCommandHelper._

  private val Infix     = "__inner_"
  private val ChildName = s"(?i).+$Infix[0-9a-f]{32}__ivm_data(__ivm_data)?".r.pattern
  private val inside    = ThreadLocal.withInitial[java.lang.Boolean](() => false)

  /** The child of `parent` in `generation`, a UUID. Its name sorts after its parent's, as the order of locks needs. */
  def childName(parent: TableIdentifier, generation: String): TableIdentifier = {
    val name = MvCatalog.qualifiedName(SparkSession.active, parent)
    dataTableId(name.copy(table = s"${name.table}$Infix${UUID.fromString(generation).toString.replace("-", "")}"))
  }

  /** What a child takes over from the properties of its parent: how long its parent can still read its changes. */
  def inherited(parent: Map[String, String]): Map[String, String] = {
    val kept = Set("delta.deletedfileretentionduration", "delta.logretentionduration")
    parent.filter { case (key, _) => kept(key.toLowerCase(Locale.ROOT)) }
  }

  /** Whether users don't see `table`, for what only lists names. */
  def hidden(table: String): Boolean = ChildName.matcher(table).matches()

  /** Runs `body`, in which a command of the parent creates or refreshes its child. */
  def internally[A](body: => A): A = {
    val outer = inside.get
    inside.set(true)
    try body
    finally inside.set(outer)
  }

  /** Refuses `statement` on a child, which only commands of its parent run. */
  private[commands] def refuseDirect(spark: SparkSession, name: TableIdentifier, statement: String): Unit =
    if (!inside.get && hidden(name.table))
      MvCatalog.lookupForRelation(spark, name).flatMap(OwnedInnerView.owner).foreach { owner =>
        refuse(s"$statement ${sqlIdent(name)}: it is a part of ${sqlIdent(owner.name)}. Use that view instead.")
      }

  /** Refuses a view `name` that reads the child of another view. */
  def requirePrivate(spark: SparkSession, name: TableIdentifier, reads: Iterable[MvMetadata]): Unit =
    reads.flatMap(read => OwnedInnerView.owner(read)).find(o => key(o.name) != key(spark, name)).foreach { owner =>
      refuse(s"${sqlIdent(name)} cannot read a part of ${sqlIdent(owner.name)}. Read that view instead.")
    }

  private def refuse(message: String): Nothing =
    throw new AnalysisException("_LEGACY_ERROR_TEMP_2273", Map("message" -> message))

  private def key(name: TableIdentifier): String = metaName(name).toLowerCase(Locale.ROOT)

  private def key(spark: SparkSession, name: TableIdentifier): String = key(MvCatalog.qualifiedName(spark, name))

  // What a driver finds when it first looks, as only an earlier one can have left it: the views with a child, and the
  // folders of children. What this driver's own commands leave, they drop themselves.
  private final class Found {
    val folders = new ConcurrentHashMap[String, Seq[Path]]
    var parents = Option.empty[Set[String]]

    /** Whether `parent` had a child, the first time it is asked. */
    def first(spark: SparkSession, parent: String): Boolean = synchronized {
      val left = parents.getOrElse {
        MvCatalog.list(spark).flatMap(view => OwnedInnerView.owner(view)).map(owner => key(owner.name)).toSet
      }
      parents = Some(left - parent)
      left(parent)
    }
  }

  private val found = new java.util.WeakHashMap[SparkContext, Found]()

  private def foundBy(spark: SparkSession): Found =
    found.synchronized(found.computeIfAbsent(spark.sparkContext, (_: SparkContext) => new Found))

  /** What another driver knows of this one's children. */
  private[commands] def forgetForTesting(spark: SparkSession): Unit =
    found.synchronized(found.remove(spark.sparkContext))

  /** Runs `body`, a CREATE or a replacement of `parent`, under its locks. */
  def creating[A](spark: SparkSession, parent: TableIdentifier)(body: => A): A = {
    settle(spark, Seq(parent))
    try {
      val result = body
      settle(spark, Seq(parent))
      result
    } catch {
      case crash: SimulatedReplaceCrash => throw crash
      case failure: Throwable =>
        settle(spark, Seq(parent))
        throw failure
    }
  }

  /** Called by a refresh of `parent` under its locks: the first one of a driver drops what an earlier driver left. */
  def refreshing(spark: SparkSession, parent: TableIdentifier): Unit = quietly(Seq(parent)) {
    val name = MvCatalog.qualifiedName(spark, parent)
    if (foundBy(spark).first(spark, key(name))) settle(spark, Seq(name))
  }

  /** Drops each child of `parents` that is not current. The caller holds the locks of each parent. What can't be
    * dropped stays for the next command of its parent.
    */
  def settle(spark: SparkSession, parents: Seq[TableIdentifier]): Unit = quietly(parents) {
    val names = parents.map(MvCatalog.qualifiedName(spark, _)).filterNot(name => hidden(name.table))
    if (names.nonEmpty) {
      val rows = MvCatalog.list(spark)
      names.foreach(name => quietly(Seq(name))(settle(spark, name, rows)))
    }
  }

  private def settle(spark: SparkSession, name: TableIdentifier, rows: Seq[MvMetadata]): Unit = {
    val registered = for {
      child <- rows
      owner <- OwnedInnerView.owner(child)
      if key(owner.name) == key(name)
    } yield child -> owner
    val folders = unregistered(spark, name, rows)
    if (registered.nonEmpty || folders.nonEmpty)
      current(spark, name).foreach { current =>
        for ((child, owner) <- registered if !current(owner.generation))
          quietly(Seq(child.name)) {
            RefreshMutex.withLocks(mvLockKeys(spark, child.name, Some(child))) {
              MaterializedViewLifecycle.dropOne(spark, child.name, child, UUID.randomUUID().toString)
            }
          }
        for ((folder, tableId, owner) <- folders if !current(owner.generation))
          quietly(Seq(name.copy(table = folder.getName)))(reclaim(spark, name, folder, tableId))
      }
  }

  /** The generations of the children that `name` reads, or None while a stopped swap can still go either way. The table
    * that serves the view names its child as well, also when OpenIVM's state is older than the table.
    */
  private def current(spark: SparkSession, name: TableIdentifier): Option[Set[String]] = {
    val row = MvCatalog.lookupForRelation(spark, name)
    if (row.exists(_.properties.contains(MaterializedViewReplacement.JournalKey))) None
    else {
      val served = Seq(dataTableId(name), name)
        .flatMap(SessionCatalogLookup.tableMetadata(spark, _))
        .filterNot(_.tableType == CatalogTableType.VIEW)
        .map(_.location.toString)
      val tables = (served ++ row.map(_.location)).distinct.flatMap { location =>
        deltaIdentityAt(spark, location)
          .getOrElse(throw new IllegalStateException(s"Cannot read $location"))
          ._2
          .get(OwnedInnerView.GenerationProperty)
      }
      Some((row.flatMap(OwnedInnerView.binding).map(_.owner.generation) ++ tables).toSet)
    }
  }

  // The tables beside `name`'s that say they belong to one of its children, and that no row of `rows` registers.
  private def unregistered(
      spark: SparkSession,
      name: TableIdentifier,
      rows: Seq[MvMetadata]
  ): Seq[(Path, String, OwnedInnerView.Owner)] = {
    val folder = new Path(mvLocation(spark, name)).getParent
    val children = foundBy(spark).folders.computeIfAbsent(
      folder.toString,
      _ => {
        val fs = folder.getFileSystem(spark.sessionState.newHadoopConf())
        if (!fs.exists(folder)) Nil else fs.listStatus(folder).toSeq.map(_.getPath).filter(path => hidden(path.getName))
      }
    )
    val known = rows.map(row => new Path(row.location).getName).toSet
    for {
      path             <- children
      // Only the record in the table decides whose it is. The name spares reading the children of other views.
      if path.getName.toLowerCase(Locale.ROOT).startsWith(name.table.toLowerCase(Locale.ROOT)) && !known(path.getName)
      (id, properties) <- deltaIdentityAt(spark, path.toString)
      tableId          <- id
      owner            <- OwnedInnerView.owner(properties)
      if key(owner.name) == key(name)
    } yield (path, tableId, owner)
  }

  // A CREATE that stopped before it registered the child can have registered its relations.
  private def reclaim(spark: SparkSession, parent: TableIdentifier, folder: Path, tableId: String): Unit = {
    val data = parent.copy(table = folder.getName)
    val view = data.copy(table = data.table.stripSuffix("__ivm_data"))
    if (hidden(view.table) && MvCatalog.wrapsBackingTable(spark, view)) spark.sql(s"DROP VIEW ${sqlIdent(view)}")
    if (SessionCatalogLookup.tableExists(spark, data)) {
      require(registrationResolvesTo(spark, data, folder.toString), s"${sqlIdent(data)} leads elsewhere")
      spark.sql(s"DROP TABLE ${sqlIdent(data)}")
    }
    if (folder.getFileSystem(spark.sessionState.newHadoopConf()).exists(folder))
      removeCreateData(spark, folder.toString, tableId, "true")
    CreatePublicationLedger.forget(spark, folder.toString, tableId)
    if (StreamingDependencyWitness.configured(spark))
      StreamingDependencyWitness.discardMaterializedCreate(spark, folder.toString)
  }

  // Cleaning up never fails the statement it runs in.
  private def quietly(names: Seq[TableIdentifier])(body: => Unit): Unit =
    try body
    catch {
      case NonFatal(error) =>
        val views = names.map(sqlIdent).mkString(", ")
        logWarning(s"[openivm] could not remove what is left of the inner step of $views; a later command does", error)
    }

  /** Leaves the children of views out of `SHOW TABLES` and `SHOW VIEWS`. */
  object Listing extends Rule[LogicalPlan] {
    override def apply(plan: LogicalPlan): LogicalPlan = plan match {
      case _: ShowTables | _: ShowTablesCommand | _: ShowViewsCommand if plan.resolved && !inside.get =>
        VisibleRelationsCommand(plan)
      case _ => plan
    }
  }
}

/** `listing`, whose second column is the name of a relation, without the children of views. */
private[spark] case class VisibleRelationsCommand(listing: LogicalPlan) extends LeafRunnableCommand {
  override val output: Seq[Attribute] = listing.output
  override def run(spark: SparkSession): Seq[Row] =
    OwnedInnerLifecycle
      .internally(StreamingDatasetAccess.ofRows(spark, listing).collect())
      .toSeq
      .filterNot(row => OwnedInnerLifecycle.hidden(row.getString(1)))
}
