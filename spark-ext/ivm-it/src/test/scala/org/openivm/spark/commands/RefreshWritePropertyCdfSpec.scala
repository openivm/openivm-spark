package org.openivm.spark.commands

import io.delta.storage.LocalLogStore
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.Metadata
import org.apache.spark.sql.delta.util.JsonUtils
import org.openivm.spark.common.{CdfWatermarkCatalog, DeltaTableVersion, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Records table properties inside a refresh's own write, as Fabric's adaptive file sizing records
  * `delta.targetFileSize.adaptive` in a write to a table that has none: the next commit to an armed table that carries
  * an OpenIVM projection or input transaction also carries the metadata armed for it.
  */
class RefreshWritePropertyLogStore(conf: Configuration) extends LocalLogStore(conf) {
  override def write(
      path: Path,
      actions: java.util.Iterator[String],
      overwrite: java.lang.Boolean,
      hadoopConf: Configuration
  ): Unit = {
    val lines = Vector.newBuilder[String]
    while (actions.hasNext) lines += actions.next()
    val stamped = RefreshWritePropertyLogStore.stamp(path, lines.result())
    super.write(path, java.util.Arrays.asList(stamped: _*).iterator(), overwrite, hadoopConf)
  }
}

private[commands] object RefreshWritePropertyLogStore {
  private val Commit = """\d+\.json""".r
  private val Owned  = Seq("openivm.projection.", "openivm.inputs.")

  // Table path to the metaData line its next OpenIVM write carries.
  @volatile private var armed = Map.empty[String, String]

  /** Each write that carried armed metadata: its table, version and transaction app ID. */
  @volatile var stamped = Vector.empty[(String, Long, String)]

  def table(location: String): String = new java.io.File(new Path(location).toUri.getPath).getCanonicalPath

  def arm(location: String, metadata: Metadata): Unit = synchronized { armed += table(location) -> metadata.json }

  private def stamp(path: Path, lines: Vector[String]): Vector[String] = synchronized {
    val owner = table(path.getParent.getParent.toString)
    val txn = lines.filter(_.startsWith("{\"txn\"")).map(JsonUtils.mapper.readTree(_).path("txn").path("appId").asText)
    armed.get(owner) match {
      case Some(metadata)
          if Commit.pattern.matcher(path.getName).matches && !lines.exists(_.startsWith("{\"metaData\"")) &&
            txn.exists(id => Owned.exists(id.startsWith)) =>
        armed -= owner
        stamped :+= ((owner, path.getName.stripSuffix(".json").toLong, txn.head))
        lines.head +: metadata +: lines.tail
      case _ => lines
    }
  }
}

/** A writer such as Fabric's adaptive file sizing can record a read-neutral property inside a refresh's own write
  * (#590). The refresh proves that write and records it, whether a projection or a relation-local input wrote it, and a
  * view whose refresh stopped after such a write publishes it on its next refresh. Any other metadata in the write
  * refuses with a typed error that names the commit and the recovery.
  */
class RefreshWritePropertyCdfSpec extends IvmParitySpecBase("refresh-write-property") with CdfMode {
  // The log store adds actions that Delta's own transaction does not see, so every snapshot is read from the log
  // rather than derived from that transaction's checksum, which Delta 4.2 does by default.
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey                                 -> "false",
    FeatureGate.StrictRepairEnabledKey                                   -> "false",
    "spark.databricks.delta.writeChecksumFile.enabled"                   -> "false",
    "spark.databricks.delta.incremental.commit.enabled"                  -> "false",
    "spark.databricks.delta.readProtocolAndMetadataFromChecksum.enabled" -> "false",
    "spark.delta.logStore.file.impl" -> classOf[RefreshWritePropertyLogStore].getName
  )

  private val adaptive = "delta.targetFileSize.adaptive"
  private val feed     = "delta.enableChangeDataFeed"
  private val hash     = "0123456789abcdef0123456789abcdef"
  private val inputs   = " WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')"

  private def meta(mv: String)   = MvCatalog.lookupStored(spark, TableIdentifier(mv)).get
  private def target(mv: String) = DeltaLog.forTable(spark, meta(mv).location)
  private def guarded(mv: String) =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def view(mv: String, options: String = ""): String = {
    sql(s"CREATE TABLE ${mv}_src (id INT, v INT) USING DELTA")
    sql(s"INSERT INTO ${mv}_src VALUES (1,10),(2,20),(3,30)")
    val query = s"SELECT id, v FROM ${mv}_src"
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query$options"
    )
    query
  }

  // The view's next OpenIVM write also records `properties`; returns the metadata that write records.
  private def arm(mv: String, properties: (String, String)*): Metadata = {
    val before = target(mv).update().metadata
    before.configuration.get(adaptive) shouldBe None
    val stamped = before.copy(configuration = before.configuration ++ properties)
    RefreshWritePropertyLogStore.arm(meta(mv).location, stamped)
    stamped
  }

  // The version and transaction app ID of the one write that recorded the metadata armed for `mv`.
  private def written(mv: String): (Long, String) = {
    val table = RefreshWritePropertyLogStore.table(meta(mv).location)
    RefreshWritePropertyLogStore.stamped.collect { case (`table`, version, appId) => version -> appId } match {
      case Seq(only) => only
      case other     => fail(s"expected one write of $mv to record the armed metadata, found $other")
    }
  }

  private def recorded(mv: String, version: Long): Seq[Metadata] =
    target(mv).getChanges(version, failOnDataLoss = true).next()._2.collect { case m: Metadata => m }

  private def causes(failure: Throwable): Seq[Throwable] =
    Iterator.iterate(failure)(_.getCause).takeWhile(_ != null).take(32).toVector

  it("proves a projection's write that records the adaptive file size, and stays incremental") {
    val mv    = "rwp_projection"
    val query = view(mv)
    sql(s"DELETE FROM ${mv}_src WHERE id=2")
    val stamped = arm(mv, adaptive -> "128m")
    guarded(mv) shouldBe "incremental_executed"
    val (version, appId) = written(mv)
    appId should startWith("openivm.projection.")
    recorded(mv, version) shouldBe Seq(stamped)
    meta(mv).lastVersion shouldBe target(mv).update().version
    meta(mv).lastVersion should be >= version
    assertMvCorrect(mv, query)
    sql(s"INSERT INTO ${mv}_src VALUES (4,40)")
    guarded(mv) shouldBe "incremental_executed"
    assertMvCorrect(mv, query)
  }

  it("proves a relation-local input's write that records the adaptive file size, and stays incremental") {
    val mv    = "rwp_inputs"
    val query = view(mv, inputs)
    sql(s"INSERT INTO ${mv}_src VALUES (4,40)")
    val stamped = arm(mv, adaptive -> "128m")
    guarded(mv) shouldBe "incremental_executed"
    val (version, appId) = written(mv)
    appId should startWith("openivm.inputs.")
    recorded(mv, version) shouldBe Seq(stamped)
    meta(mv).lastVersion shouldBe target(mv).update().version
    CdfWatermarkCatalog.get(spark, mv, meta(mv).sourceTables.head) shouldBe
      Some(DeltaTableVersion.requireLatest(spark, s"${mv}_src"))
    assertMvCorrect(mv, query)
    sql(s"INSERT INTO ${mv}_src VALUES (5,50)")
    guarded(mv) shouldBe "incremental_executed"
    assertMvCorrect(mv, query)
  }

  it("refuses a projection's write that changes another property, naming the commit and the recovery") {
    val mv = "rwp_refused"
    view(mv)
    sql(s"DELETE FROM ${mv}_src WHERE id=2")
    val before = meta(mv)
    val was    = target(mv).update().metadata.configuration.getOrElse(feed, "unset")
    arm(mv, adaptive -> "128m", feed -> "false")
    val failure = intercept[Exception](guarded(mv))
    val refusal = causes(failure).collectFirst { case refused: DeltaInputRefresh.UnprovenTarget => refused }
    refusal.map(_.reason) shouldBe Some("projection_output_unproven")
    val (version, appId) = written(mv)
    appId should startWith("openivm.projection.")
    val message = refusal.get.getMessage
    message should startWith(s"${DeltaInputRefresh.TargetUnproven}: Unproven projection output for ")
    message should include(s"version $version of its Delta table (this refresh's ")
    message should include(s"$feed: $was -> false)")
    message should not include (s"$adaptive:")
    message should include(s"ALTER MATERIALIZED VIEW ${TableIdentifier(mv)} SET REFRESH POLICY FULL")
    message should include(s"the view still records version ${before.lastVersion}")
    meta(mv) shouldBe before
    target(mv).update().version should be >= version
  }

  it("publishes a relation-local input's write that recorded the adaptive file size after its refresh stopped") {
    val mv    = "rwp_stopped"
    val query = view(mv, inputs)
    sql(s"INSERT INTO ${mv}_src VALUES (4,40)")
    val before  = meta(mv)
    val stamped = arm(mv, adaptive -> "128m")
    val stopped = intercept[Exception] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new IllegalStateException("stopped"))(guarded(mv))
    }
    causes(stopped).map(_.getMessage).mkString("\n") should include("stopped")
    val (version, appId) = written(mv)
    appId should startWith("openivm.inputs.")
    recorded(mv, version) shouldBe Seq(stamped)
    meta(mv) shouldBe before
    val head = target(mv).update().version
    head should be >= version
    guarded(mv) should (be("incremental_executed") or be("no_pending_deltas"))
    meta(mv).lastVersion shouldBe head
    mvDataVersion(mv) shouldBe head
    CdfWatermarkCatalog.get(spark, mv, before.sourceTables.head) shouldBe
      Some(DeltaTableVersion.requireLatest(spark, s"${mv}_src"))
    assertMvCorrect(mv, query)
    sql(s"INSERT INTO ${mv}_src VALUES (5,50)")
    guarded(mv) shouldBe "incremental_executed"
    assertMvCorrect(mv, query)
  }
}
