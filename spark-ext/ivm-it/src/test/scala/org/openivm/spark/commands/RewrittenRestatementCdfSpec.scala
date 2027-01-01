package org.openivm.spark.commands

import java.io.File

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.actions.AddCDCFile
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class RewrittenRestatementCdfSpec extends IvmParitySpecBase("rewritten-restatement") with CdfMode {
  private def tables = new File(warehouseDir, "Tables").toURI.toString.stripSuffix("/")

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StrictRepairEnabledKey   -> "false",
    "spark.openivm.managedTablesRoot"    -> tables
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  for ((predicate, suffix) <- Seq("EXISTS" -> "exists", "NOT EXISTS" -> "anti", "IN" -> "in")) {
    it(s"recognizes the authored $predicate on publication, replacement, and after missing change data") {
      val db = s"rr807_$suffix"
      sql(s"CREATE DATABASE $db LOCATION '$tables/$db'")
      val left  = s"$db.rr807_a"
      val right = s"$db.rr807_b"
      sql(s"CREATE TABLE $left(k INT, v INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
      sql(s"CREATE TABLE $right(k INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
      sql(s"INSERT INTO $left VALUES (1,10),(2,20),(3,30)")
      sql(s"INSERT INTO $right VALUES (1),(3)")
      val clause =
        if (predicate == "IN") s"a.k IN (SELECT b.k FROM $right b)"
        else s"$predicate (SELECT 1 FROM $right b WHERE b.k = a.k)"
      val body        = s"SELECT a.k, a.v FROM $left a WHERE $clause"
      val view        = s"$db.rr807_mv"
      val published   = s"$db.rr807_p"
      val publicTable = s"$db.rr807_copy"
      def ddl(name: String, extra: String = "") =
        s"CREATE MATERIALIZED VIEW IF NOT EXISTS $name TBLPROPERTIES (" +
          s"'${MaterializedViewLifecycle.QueryHashKey}'='$hash'$extra) REFRESH POLICY INCREMENTAL STRICT AS $body"
      val pub = ddl(published, s",'openivm.publish.table'='$publicTable','openivm.publish.replace'='true'")
      def outcome(statement: String): String = sql(statement).head().getAs[String]("outcome")
      outcome(pub) shouldBe "create_executed"
      assertMvCorrect(publicTable, body)
      def id(name: String)   = spark.sessionState.sqlParser.parseTableIdentifier(name)
      def meta(name: String) = MvCatalog.lookup(spark, id(name)).get
      meta(published).properties(MaterializedViewReplacement.AuthoredQueryKey) shouldBe body
      meta(published).querySql should not be body
      outcome(pub) shouldBe "create_already_exists"
      // Older catalogs only have the executed body.
      MvCatalog.updateProperties(
        spark,
        id(published),
        meta(published).properties - MaterializedViewReplacement.AuthoredQueryKey
      )
      outcome(pub) shouldBe "create_already_exists"
      intercept[Exception](sql(pub + " AND a.k = 1")).getMessage should include("differs")
      assertMvCorrect(publicTable, body)

      val create = ddl(view)
      outcome(create) shouldBe "create_executed"
      val replace = create.replace("CREATE MATERIALIZED VIEW IF NOT EXISTS", "CREATE OR REPLACE MATERIALIZED VIEW")
      sql(replace)
      assertMvCorrect(view, body)
      sql(s"UPDATE $left SET v = v + 100")
      val snapshot = DeltaTableVersion.requireSnapshot(spark, left)
      val log      = snapshot.deltaLog
      val cdc = log.getChanges(snapshot.version, failOnDataLoss = true).next()._2.collect { case file: AddCDCFile =>
        new File(new Path(log.dataPath, file.path).toUri)
      }
      cdc should not be empty
      cdc.foreach(_.delete() shouldBe true)
      intercept[Exception](sql(s"REFRESH MATERIALIZED VIEW $view")).getMessage should include(
        "cdf_change_data_unavailable"
      )
      val rebuilt = sql(create).head()
      rebuilt.getAs[String]("outcome") shouldBe "full_refresh_executed"
      rebuilt.getAs[String]("reason") shouldBe "cdf_rebaseline"
      assertMvCorrect(view, body)
    }
  }
}
