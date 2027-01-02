package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.util.Try

class MissingSettingsCdfSpec extends IvmParitySpecBase("missing-settings") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash     = "0123456789abcdef0123456789abcdef"
  private val settings = WindowPartitionKeys.SettingsKeys :+ ClockedCdf.Property

  Seq(
    "projection" -> "SELECT id,k,upper(s) AS u FROM SRC",
    "aggregate"  -> "SELECT k,SUM(v) AS total FROM SRC GROUP BY k",
    "window"     -> "SELECT id,k,ROW_NUMBER() OVER (PARTITION BY k ORDER BY v,id) AS n FROM SRC",
    "outer"      -> "SELECT a.id,b.s FROM SRC a LEFT JOIN SRC b ON a.v=b.id"
  ).foreach { case (kind, body) =>
    it(s"#834 rebuilds a $kind view once that an older build created without its SQL settings") {
      val (src, mv) = (s"msg_${kind}_src", s"msg_${kind}_mv")
      val query     = body.replace("SRC", src)
      val ddl =
        s"CREATE MATERIALIZED VIEW IF NOT EXISTS $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'=" +
          s"'$hash') REFRESH POLICY INCREMENTAL STRICT AS $query"
      sql(s"CREATE TABLE $src(id INT,k INT,v INT,s STRING) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1,1,10,'a'),(2,1,1,'b'),(3,2,2,NULL)")
      sql(ddl)
      val id   = spark.sessionState.sqlParser.parseTableIdentifier(mv)
      def meta = MvCatalog.lookup(spark, id).get
      def age(): Unit =
        MvCatalog.updateProperties(spark, meta.name, meta.properties -- settings)
      def probe = sql(s"SHOW OPENIVM REFRESH ELIGIBILITY $mv EXPECT QUERY HASH '$hash'").head()
      def refresh() =
        sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

      Seq[() => Unit](() => sql(ddl), () => sql(s"REFRESH MATERIALIZED VIEW $mv FULL")).zipWithIndex.foreach {
        case (repair, i) =>
          age()
          sql(s"INSERT INTO $src VALUES (${10 * i + 4},2,1,'c')")
          probe.getAs[String]("status") shouldBe "lifecycle_required"
          probe.getAs[String]("reason") shouldBe "sql_settings_missing"
          val before = mvDataVersion(mv)
          intercept[WindowPartitionKeys.Unproven](refresh()).getMessage should include("an older build created")
          mvDataVersion(mv) shouldBe before
          repair()
          assertMvCorrect(mv, query)
          probe.getAs[String]("status") shouldBe "eligible"
          sql(s"INSERT INTO $src VALUES (${10 * i + 5},1,3,'d')")
          refresh() shouldBe "incremental_executed"
          assertMvCorrect(mv, query)
      }
    }
  }

  it("records the SQL settings of every kind of view it creates or rebuilds") {
    sql("CREATE TABLE msg_all(id INT,k INT,v INT,s STRING,d DATE) USING DELTA")
    sql("CREATE TABLE msg_dim(k INT,name STRING) USING DELTA")
    sql("INSERT INTO msg_all VALUES (1,1,10,'a',current_date()),(2,1,1,'b',current_date()),(3,2,2,NULL,NULL)")
    sql("INSERT INTO msg_dim VALUES (1,'one'),(3,'three')")
    val kinds = Seq(
      "SELECT id,k FROM msg_all WHERE v>1",
      "SELECT COUNT(*) AS n,SUM(v) AS total FROM msg_all",
      "SELECT k,COUNT(*) AS n,MIN(v) AS lo,MAX(v) AS hi FROM msg_all GROUP BY k",
      "SELECT k,AVG(v) AS a FROM msg_all GROUP BY k",
      "SELECT k,COUNT(DISTINCT s) AS n FROM msg_all GROUP BY k",
      "SELECT k,SUM(v) AS total FROM msg_all GROUP BY k HAVING SUM(v)>1",
      "SELECT DISTINCT k FROM msg_all",
      "SELECT k,MAX_BY(s,v) AS s FROM msg_all GROUP BY k",
      "SELECT a.id,b.name FROM msg_all a JOIN msg_dim b ON a.k=b.k",
      "SELECT a.id,b.name FROM msg_all a LEFT JOIN msg_dim b ON a.k=b.k",
      "SELECT a.k,b.name,SUM(a.v) AS total FROM msg_all a LEFT JOIN msg_dim b ON a.k=b.k GROUP BY a.k,b.name",
      "SELECT id FROM msg_all a WHERE EXISTS (SELECT 1 FROM msg_dim b WHERE a.k=b.k)",
      "SELECT id FROM msg_all a WHERE NOT EXISTS (SELECT 1 FROM msg_dim b WHERE a.k=b.k)",
      "SELECT id AS x FROM msg_all UNION ALL SELECT k AS x FROM msg_dim",
      "SELECT id,ROW_NUMBER() OVER (PARTITION BY k ORDER BY v,id) AS n FROM msg_all",
      "SELECT id,SUM(v) OVER (PARTITION BY k ORDER BY id) AS n FROM msg_all",
      "SELECT id,k FROM (SELECT *,ROW_NUMBER() OVER (PARTITION BY k ORDER BY v,id) AS n FROM msg_all) t WHERE n=1",
      "SELECT id,v FROM msg_all WHERE d>=date_sub(current_date(),7)",
      "SELECT id,v FROM msg_all ORDER BY v DESC,id LIMIT 2",
      "SELECT 1 AS x"
    )
    val created = kinds.zipWithIndex.flatMap { case (body, i) =>
      val ddl = s"CREATE MATERIALIZED VIEW IF NOT EXISTS msg_kind_$i TBLPROPERTIES (" +
        s"'${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT AS $body"
      Try(sql(ddl)).toOption.map { _ =>
        val id   = spark.sessionState.sqlParser.parseTableIdentifier(s"msg_kind_$i")
        def meta = MvCatalog.lookup(spark, id).get
        withClue(s"$body: ") {
          WindowPartitionKeys.lacksSettings(meta) shouldBe false
          val version = mvDataVersion(s"msg_kind_$i")
          sql(ddl)
          mvDataVersion(s"msg_kind_$i") shouldBe version
          sql(s"REFRESH MATERIALIZED VIEW msg_kind_$i FULL")
          WindowPartitionKeys.lacksSettings(meta) shouldBe false
        }
        meta.refreshTypeName
      }
    }
    info(created.groupBy(identity).map { case (k, v) => s"$k=${v.size}" }.toSeq.sorted.mkString(","))
    created.size should be >= 16
  }
}
