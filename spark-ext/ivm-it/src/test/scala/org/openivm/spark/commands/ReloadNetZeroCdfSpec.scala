package org.openivm.spark.commands

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A reload that deletes an input's rows and inserts the same rows again, as an in-place seed reload does, changes no
  * view that reads the input. Its readers consume it without a commit and their cursors advance, whether the input has
  * a change data feed or is read from its Delta log (#459).
  */
class ReloadNetZeroCdfSpec extends IvmParitySpecBase("reload-net-zero") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey                               -> "false",
    "spark.databricks.delta.properties.defaults.enableDeletionVectors" -> "true"
  )

  private val hash = "0123456789abcdef0123456789abcdef"
  private val rows = "('a', 'A1', 1), ('a', 'A2', 2), ('b', 'B1', 1), ('c', 'C1', 1)"

  private def readers(p: String): Seq[(String, String)] = Seq(
    s"${p}_proj" -> s"SELECT k, name, ts FROM ${p}_seed",
    s"${p}_latest" -> (s"SELECT k, name, ts FROM (SELECT k, name, ts, ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts " +
      s"DESC, STRUCT(*)) AS rn FROM ${p}_seed) x WHERE rn = 1"),
    s"${p}_count" -> s"SELECT k, COUNT(*) AS n FROM ${p}_seed GROUP BY k",
    s"${p}_join"  -> s"SELECT f.id, f.amount, s.name FROM ${p}_facts f JOIN ${p}_seed s ON f.k = s.k"
  )

  /** A seed, with a change data feed or without, and its readers. */
  private def seeded(p: String, feed: Boolean): Seq[(String, String)] = {
    sql(s"CREATE TABLE ${p}_facts (id INT, k STRING, amount INT) USING DELTA")
    sql(s"INSERT INTO ${p}_facts VALUES (1, 'a', 10), (2, 'b', 20), (3, 'c', 30)")
    spark.sql(
      s"CREATE TABLE ${p}_seed (k STRING, name STRING, ts INT) USING DELTA " +
        s"TBLPROPERTIES ('delta.enableChangeDataFeed' = '$feed')"
    )
    spark.sql(s"INSERT INTO ${p}_seed VALUES $rows")
    readers(p).foreach { case (view, query) =>
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      )
    }
    readers(p)
  }

  private def outcome(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def reload(p: String, values: String): Unit = {
    spark.sql(s"DELETE FROM ${p}_seed")
    spark.sql(s"INSERT INTO ${p}_seed VALUES $values")
  }

  private def consumesWithoutCommit(p: String, feed: Boolean): Unit = {
    val views = seeded(p, feed)
    Seq("first", "second").foreach { round =>
      reload(p, rows)
      views.foreach { case (view, query) =>
        withClue(s"$view, $round identical reload: ") {
          val before = mvDataVersion(view)
          outcome(view) shouldBe "cdf_net_zero_skip"
          mvDataVersion(view) shouldBe before
          outcome(view) shouldBe "no_pending_deltas"
          assertMvCorrect(view, query)
        }
      }
    }
    spark.sql(s"DELETE FROM ${p}_seed WHERE name = 'A1'")
    spark.sql(s"INSERT INTO ${p}_seed VALUES ('a', 'A3', 3), ('d', 'D1', 1)")
    sql(s"INSERT INTO ${p}_facts VALUES (4, 'd', 40)")
    views.foreach { case (view, query) =>
      withClue(s"$view after a change: ") {
        val before = mvDataVersion(view)
        outcome(view) shouldBe "incremental_executed"
        mvDataVersion(view) should be > before
        assertMvCorrect(view, query)
      }
    }
  }

  it("commits nothing for the readers of a change-feed input that a reload leaves unchanged") {
    consumesWithoutCommit("rnz_a", feed = true)
  }

  it("commits nothing for the readers of a Delta-log input that a reload leaves unchanged") {
    consumesWithoutCommit("rnz_b", feed = false)
  }

  it("writes the readers of an input that a reload changes") {
    Seq("rnz_c" -> true, "rnz_d" -> false).foreach { case (p, feed) =>
      val views = seeded(p, feed)
      reload(p, rows.replace("('b', 'B1', 1)", "('e', 'B1', 1)"))
      views.foreach { case (view, query) =>
        withClue(s"$view: ") {
          outcome(view) shouldBe "incremental_executed"
          assertMvCorrect(view, query)
        }
      }
    }
  }
}
