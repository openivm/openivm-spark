package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.Cast
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.openivm.SparkSessionAccess
import org.apache.spark.sql.types.BinaryType
import org.openivm.spark.common.SqlSettingsDigestInput
import org.openivm.spark.optimizer.{TextScanGuard, TextStatistics}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Text that OpenIVM's own plans compare with a column stays exact where Delta's statistics record bytes that aren't
  * valid UTF-8 as U+FFFD, and where Spark pushes such bytes into Parquet (#562). Users' queries keep their plans.
  */
class TextScanGuardCdfSpec extends IvmParitySpecBase("text-scan-guard") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.databricks.delta.stats.collect"               -> "true",
    "spark.databricks.delta.dataSkipping.numIndexedCols" -> "32"
  )

  private def text(hex: String): String = s"CAST(X'$hex' AS STRING)"

  private val Grin = text("F09F9880")

  private def byteCasts(plan: LogicalPlan): Int =
    plan.map(_.expressions.map(_.collect { case c: Cast if c.dataType == BinaryType => c }.size).sum).sum

  private def owned[A](body: SparkSession => A): A = SparkSessionAccess.withIsolatedSession(spark)(body)

  private def ids(session: SparkSession, query: String): Seq[Int] =
    session.sql(query).collect().map(_.getInt(0)).toSeq.sorted

  // One file holding X'80' and 'é': Delta records its lowest key as U+FFFD, which sorts above 'é'.
  private def lowest(table: String): Unit = {
    sql(s"CREATE TABLE $table (k STRING, id INT) USING DELTA")
    sql(s"INSERT INTO $table VALUES (${text("80")}, 1), (${text("C3A9")}, 2)")
  }

  describe("Plans OpenIVM runs itself") {
    it("read the rows a non-ASCII value matches in a file whose lowest key isn't valid UTF-8") {
      lowest("tsg_low")
      val query = s"SELECT id FROM tsg_low WHERE k = ${text("C3A9")}"
      owned { session =>
        ids(session, query) shouldBe Seq(2)
        byteCasts(session.sql(query).queryExecution.optimizedPlan) shouldBe 1
      }
    }

    it("read the rows of a value that isn't valid UTF-8 from Delta and Parquet tables") {
      lowest("tsg_bad")
      sql("CREATE TABLE tsg_bad_pq (k STRING, id INT) USING PARQUET")
      sql(s"INSERT INTO tsg_bad_pq VALUES (${text("80")}, 1), (${text("C3A9")}, 2)")
      owned { session =>
        Seq("tsg_bad", "tsg_bad_pq").foreach { table =>
          withClue(s"$table: ")(ids(session, s"SELECT id FROM $table WHERE k = ${text("80")}") shouldBe Seq(1))
        }
      }
    }

    it("cover negations, IN lists, prefixes and ranges") {
      // One file holding X'FF' and U+1F600: Delta records its highest key as U+FFFD, which sorts below U+1F600.
      sql("CREATE TABLE tsg_high (k STRING, id INT) USING DELTA")
      sql(s"INSERT INTO tsg_high VALUES (${text("FF")}, 1), ($Grin, 2)")
      owned { session =>
        ids(session, s"SELECT id FROM tsg_high WHERE NOT (k = $Grin)") shouldBe Seq(1)
        ids(session, s"SELECT id FROM tsg_high WHERE k IN ($Grin, 'zz')") shouldBe Seq(2)
        ids(session, s"SELECT id FROM tsg_high WHERE startswith(k, $Grin)") shouldBe Seq(2)
        ids(session, s"SELECT id FROM tsg_high WHERE k >= $Grin") shouldBe Seq(1, 2)
      }
    }

    it("keep ASCII values, and non-ASCII values over clean statistics, pushed into the scan") {
      lowest("tsg_ascii")
      sql("CREATE TABLE tsg_clean (k STRING, id INT) USING DELTA")
      sql(s"INSERT INTO tsg_clean VALUES (${text("C3A9")}, 1), (${text("C3BC")}, 2)")
      owned { session =>
        byteCasts(session.sql("SELECT id FROM tsg_ascii WHERE k = 'k1'").queryExecution.optimizedPlan) shouldBe 0
        byteCasts(
          session.sql(s"SELECT id FROM tsg_clean WHERE k = ${text("C3A9")}").queryExecution.optimizedPlan
        ) shouldBe 0
      }
    }

    it("check each table version's statistics once per column") {
      lowest("tsg_once")
      val query  = s"SELECT id FROM tsg_once WHERE k = ${text("C3A9")}"
      val before = TextStatistics.probes.get()
      owned { session =>
        ids(session, query)
        ids(session, query)
      }
      TextStatistics.probes.get() - before shouldBe 1
      sql("INSERT INTO tsg_once VALUES ('k2', 3)")
      owned(ids(_, query))
      TextStatistics.probes.get() - before shouldBe 2
    }
  }

  describe("Queries users and dbt run") {
    it("keep their plans in a session with OpenIVM enabled") {
      lowest("tsg_user")
      val query = s"SELECT id FROM tsg_user WHERE k = ${text("C3A9")} OR k IN (${text("80")}, 'zz')"
      owned(session => byteCasts(session.sql(query).queryExecution.optimizedPlan)) should be > 0
      val planned = spark.sql(query).queryExecution.optimizedPlan
      val unguarded =
        try {
          spark.conf.set("spark.sql.optimizer.excludedRules", classOf[TextScanGuard].getName)
          spark.sql(query).queryExecution.optimizedPlan
        } finally spark.conf.unset("spark.sql.optimizer.excludedRules")
      byteCasts(planned) shouldBe 0
      planned.sameResult(unguarded) shouldBe true
    }

    it("see the same settings digest as OpenIVM's own session clones") {
      owned(session => SqlSettingsDigestInput(session)) shouldBe SqlSettingsDigestInput(spark)
    }
  }
}
