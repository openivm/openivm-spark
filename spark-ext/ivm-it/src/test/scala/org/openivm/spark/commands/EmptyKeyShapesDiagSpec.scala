package org.openivm.spark.commands

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.util.{Failure, Success, Try}

class EmptyKeyShapesDiagSpec extends IvmParitySpecBase("empty-key-shapes") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"                                      -> "UTC",
    "spark.databricks.delta.properties.defaults.enableChangeDataFeed" -> "true",
    FeatureGate.StateSyncAsyncEnabledKey                              -> "false"
  )
  private val sub = " WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')"
  private val shapes = Seq[(String, String, String, String)](
    ("sum", "k", "", "SELECT COUNT(*) AS n, SUM(v) AS total, k FROM P_s GROUP BY k"),
    ("having", "k", "", "SELECT COUNT(*) AS n, SUM(v) AS total, k FROM P_s GROUP BY k HAVING COUNT(*) > 0"),
    ("sublatest", "k", "", "SELECT id, v, k FROM (SELECT id, v, k, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC, id DESC) AS rn FROM P_s SUB) WHERE rn = 1"),
    ("subproj", "k", "", "SELECT id, v, UPPER(w) AS w, k FROM P_s SUB"),
    ("subsum", "k", "", "SELECT COUNT(*) AS n, SUM(v) AS total, k FROM P_s SUB GROUP BY k"),
    ("skiplatest", "k", "", "SELECT id, v, k FROM (SELECT id, v, k, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC, id DESC) AS rn FROM P_s SKIP) WHERE rn = 1"),
    ("skipproj", "k", "", "SELECT id, v, UPPER(w) AS w, k FROM P_s SKIP"),
    ("skipsum", "k", "", "SELECT COUNT(*) AS n, SUM(v) AS total, k FROM P_s SKIP GROUP BY k"),
    ("union", "k", "", "SELECT COUNT(*) AS n, SUM(v) AS total, k FROM (SELECT v, k FROM P_s UNION ALL SELECT v, k FROM P_t) u GROUP BY k"),
    ("published", "k", "PUB", "SELECT COUNT(*) AS n, SUM(v) AS total, k FROM P_s GROUP BY k"),
    ("publishedjoin", "k", "PUB", "SELECT COUNT(*) AS n, SUM(s.v) AS total, s.k FROM P_s s JOIN P_d d ON s.j = d.j GROUP BY s.k")
  )
  private val nights = Seq[(String, String => Unit)](
    "insert" -> (p => sql(s"INSERT INTO ${p}_s VALUES (11,1,'a','x','',DATE'2026-12-01'),(12,2,'b','y',NULL,DATE'2026-12-01'),(13,3,'c','x','k',DATE'2026-12-01')")),
    "insert2" -> (p => sql(s"INSERT INTO ${p}_s VALUES (21,50,'a','x','',DATE'2026-12-01'),(22,60,'b','y',NULL,DATE'2026-12-01')")),
    "toempty" -> (p => sql(s"UPDATE ${p}_s SET k = '' WHERE id = 13")),
    "fromempty" -> (p => sql(s"UPDATE ${p}_s SET k = 'k' WHERE id = 1")),
    "delempty" -> (p => sql(s"DELETE FROM ${p}_s WHERE k = ''"))
  )
  shapes.foreach { case (name, parts, options, query) =>
    it(s"diag $name") {
      val p    = s"eks_$name"
      val body = query.replace(" SUB", sub).replace(" SKIP", " WITH ('changeFeedMode'='cdf','skipChangeCommits'='true')").replace("P_", p + "_")
      sql(s"CREATE TABLE ${p}_s (id INT, v INT, w STRING, j STRING, k STRING, d DATE) USING DELTA")
      sql(s"CREATE TABLE ${p}_t (v INT, k STRING) USING DELTA")
      sql(s"CREATE TABLE ${p}_d (j STRING, label STRING) USING DELTA")
      sql(s"INSERT INTO ${p}_s VALUES (1,10,'a','x','',DATE'2026-12-01'),(2,20,'b','y',NULL,DATE'2026-12-01'),(3,30,'c','x','k',DATE'2026-12-01')")
      sql(s"INSERT INTO ${p}_t VALUES (5,''),(6,'k')")
      sql(s"INSERT INTO ${p}_d VALUES ('x','X'),('y','Y')")
      val out = Try(sql(s"CREATE MATERIALIZED VIEW ${p}_mv ${if (options == "PUB") s"TBLPROPERTIES ('openivm.publish.table'='${p}_pub') " else ""}PARTITIONED BY ($parts) REFRESH POLICY INCREMENTAL STRICT AS $body")) match {
        case Failure(e) => Seq("CREATE refused: " + Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).map(x => String.valueOf(x.getMessage).replace('\n', ' ').take(200)).mkString(" <- "))
        case Success(_) =>
          nights.map { case (night, run) =>
            run(p); ExactTextCdf.forgetProofsForTesting()
            Try(refreshMv(s"${p}_mv")) match {
              case Failure(e) => s"$night=REFUSED(${Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).map(_.getMessage).toSeq.last.take(140).replace('\n', ' ')})"
              case Success(_) =>
                val want = NetProjection.storedPartitions(spark.sql(body.replace(sub, "").replace(" WITH ('changeFeedMode'='cdf','skipChangeCommits'='true')", "")), parts.split(", ").toSet)
                val held = spark.table(s"${p}_mv").selectExpr(want.columns.toSeq: _*)
                val (a, b) = (held.exceptAll(want).collect().mkString, want.exceptAll(held).collect().mkString)
                if (a.isEmpty && b.isEmpty) s"$night=ok" else s"$night=WRONG(extra $a missing $b)"
            }
          }
      }
      println(s"DIAGSHAPE $name: ${out.mkString(" ; ")}")
    }
  }
}

