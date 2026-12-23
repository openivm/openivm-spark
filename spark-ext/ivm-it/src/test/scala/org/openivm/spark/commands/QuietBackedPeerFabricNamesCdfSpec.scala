package org.openivm.spark.commands

import java.io.File

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Fabric run 8 (#321). A lakehouse reports each view under a database name that the namespace its catalog row was
  * published in does not spell. A physical view over a backed peer still acknowledges VACUUM on its own table when
  * it has no pending change: the peer's public view is the one its row published, whatever database name the
  * catalog reports for it. A view or table put at the peer's name must still be refused.
  */
class QuietBackedPeerFabricNamesCdfSpec extends IvmParitySpecBase("quiet-backed-peer-fabric-names") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.extensions" -> Seq(
      "io.delta.sql.DeltaSparkSessionExtension",
      "org.openivm.spark.OpenIvmSparkExtensions",
      classOf[FabricNameEncodingExtension].getName
    ).mkString(","),
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val hash  = "0123456789abcdef0123456789abcdef"
  private val props = s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash')"

  /** The database names a lakehouse reports, and whether it gives the view its own folder. The internal name is
    * `default%contoso%lakehouse%qbf_f1` in lowercase base32hex, the encoding a lakehouse names its databases with.
    */
  private val forms: Seq[(String, String => String, Boolean)] = Seq(
    ("an encoded database", db => s"__fabric_encoded__${db}_7d1f", false),
    ("an internal lakehouse database", _ => "chimcobldhq2aorfdpq6usrf4lm62qr5d1nnasr54lom4pivcoog", true),
    (
      "a OneLake schema path",
      db =>
        "delta.abfss://11111111-1111-1111-1111-111111111111@test-onelake.dfs.fabric.microsoft.com/" +
          s"22222222-2222-2222-2222-222222222222/Tables/$db/",
      false
    )
  )

  private def guarded(mv: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def meta(mv: String): MvMetadata =
    MvCatalog.lookupStored(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get

  /** VACUUM commits VACUUM START and VACUUM END only. Returns the version after them. */
  private def vacuum(mv: String): Long = {
    val before = mvDataVersion(mv)
    val lite   = if (spark.version.startsWith("4.")) " LITE" else ""
    spark.newSession().sql(s"VACUUM delta.`${meta(mv).location}`$lite RETAIN 168 HOURS").collect()
    mvDataVersion(mv) shouldBe before + 2L
    before + 2L
  }

  private def reporting[A](db: String, reported: String, folder: Boolean)(body: => A): A = {
    spark.conf.set(FabricNameEncoding.DatabaseKey, db)
    spark.conf.set(FabricNameEncoding.ReportedKey, reported)
    spark.conf.set(FabricNameEncoding.FolderKey, folder.toString)
    try body
    finally
      Seq(FabricNameEncoding.DatabaseKey, FabricNameEncoding.ReportedKey, FabricNameEncoding.FolderKey)
        .foreach(spark.conf.unset)
  }

  /** `db.down`, a physical view over the backed aggregate `db.peer`, with VACUUM logged on its own table. Returns
    * its expected rows and the version after VACUUM.
    */
  private def published(db: String): (String, Long) = {
    sql(s"CREATE DATABASE $db")
    sql(s"CREATE TABLE $db.src (id INT, g STRING, v INT) USING DELTA")
    sql(s"INSERT INTO $db.src VALUES (1,'a',10),(2,'b',20),(3,'a',30),(4,'c',5)")
    val body = s"SELECT g, SUM(v) AS amount, COUNT(*) AS n FROM $db.src WHERE v > 0 GROUP BY g"
    sql(s"CREATE MATERIALIZED VIEW $db.peer $props AS $body")
    meta(s"$db.peer").usesBackingDataTable shouldBe true
    meta(s"$db.peer").name.database shouldBe Some(db)
    sql(s"CREATE MATERIALIZED VIEW $db.down $props AS SELECT g, amount FROM $db.peer WHERE amount > 5")
    meta(s"$db.down").usesBackingDataTable shouldBe false
    (s"SELECT g, amount FROM ($body) WHERE amount > 5", vacuum(s"$db.down"))
  }

  forms.zipWithIndex.foreach { case ((form, reported, folder), i) =>
    it(s"acknowledges VACUUM while the lakehouse reports the quiet peer under $form") {
      val db              = s"qbf_f$i"
      val (expected, end) = published(db)
      val down            = s"$db.down"
      reporting(db, reported(db), folder) {
        guarded(down) shouldBe "no_pending_deltas"
        meta(down).lastVersion shouldBe end
        assertMvCorrect(down, expected)
      }
      sql(s"INSERT INTO $db.src VALUES (5,'b',40),(6,'d',8)")
      sql(s"DELETE FROM $db.src WHERE id = 3")
      guarded(s"$db.peer") shouldBe "incremental_executed"
      guarded(down) shouldBe "incremental_executed"
      assertMvCorrect(down, expected)
    }
  }

  /** Every form is refused before any write, and each refusal leaves the view's row as it was. */
  private def refusesUnderEveryForm(db: String)(refused: RuntimeException => Unit): Unit = {
    val down   = s"$db.down"
    val before = meta(down)
    forms.foreach { case (form, reported, folder) =>
      withClue(s"$form: ") {
        reporting(db, reported(db), folder) {
          refused(intercept[RuntimeException](guarded(down)))
          meta(down) shouldBe before
        }
      }
    }
  }

  it("refuses a filtered view put at the quiet peer's name under every reported database") {
    val db = "qbf_filter"
    published(db)
    val text = spark.sessionState.catalog.getTableMetadata(TableIdentifier("peer", Some(db))).viewText.get
    sql(s"ALTER VIEW $db.peer AS SELECT * FROM ($text) WHERE g <> 'a'")
    refusesUnderEveryForm(db) { failure =>
      failure shouldBe an[IllegalArgumentException]
      failure.getMessage should (include(s"Cannot verify the committed CDF source $db.peer") or include(
        s"CDF source '$db.peer' must be a whole Delta relation or a verified public MV projection"
      ))
    }
  }

  it("refuses a table put at the quiet peer's name under every reported database") {
    val db = "qbf_table"
    published(db)
    val dataDir = mvDataLocation(s"$db.peer")
    sql(s"DROP VIEW $db.peer")
    spark.sql(s"CREATE TABLE $db.peer USING DELTA LOCATION '$dataDir'").collect()
    refusesUnderEveryForm(db) { failure =>
      failure shouldBe an[IllegalStateException]
      failure.getMessage should include(
        s"Materialized view `$db`.`peer` no longer resolves to its registered Delta table"
      )
    }
  }
}
