package org.openivm.spark.commands

import java.io.File
import java.net.URI

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

/** A view `p` that other views read is rewritten by a refresh-policy switch or a FULL refresh after Delta stopped
  * serving the version of `p` its readers last read: log cleanup at the rewrite's checkpoint after a month without a
  * commit, VACUUM, or on Spark 4.1 age beyond `delta.deletedFileRetentionDuration` alone. Every view has dbt's
  * three-part name and every refresh is dbt's guarded one.
  */
abstract class UpstreamRewriteHistoryScenarios(slug: String) extends IvmParitySpecBase(slug) {
  self: IvmParityMode =>
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"         -> "UTC",
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  protected def dbt(name: String): String = s"spark_catalog.default.$name"

  protected def meta(mv: String) = {
    val parts = spark.sessionState.sqlParser.parseMultipartIdentifier(mv)
    MvCatalog.lookup(spark, TableIdentifier(parts.last, parts.init.lastOption)).get
  }

  protected def refresh(mv: String): (String, String) = {
    val row = sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getAs[String]("outcome") -> row.getAs[String]("reason")
  }

  /** With `checkpointed`, every commit to a table `body` creates writes a checkpoint, as Delta's default interval
    * makes every tenth one do, so log cleanup can follow any commit.
    */
  protected def checkpointing[A](checkpointed: Boolean)(body: => A): A = {
    val interval = "spark.databricks.delta.properties.defaults.checkpointInterval"
    if (checkpointed) spark.conf.set(interval, "1")
    try body
    finally spark.conf.unset(interval)
  }

  /** dbt's query-hash CREATE. */
  protected def create(mv: String, policy: String, query: String, checkpointed: Boolean = false): Unit =
    checkpointing(checkpointed)(
      sql(
        s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY $policy AS $query"
      )
    )

  private def logDir(mv: String) = new File(new URI(meta(mv).location + "/_delta_log"))

  protected def oldestCommit(mv: String): Long =
    logDir(mv).listFiles().map(_.getName).collect { case n if n.matches("\\d{20}\\.json") => n.take(20).toLong }.min

  // With in-commit timestamps off, Delta dates a commit by its log files.
  protected def age(mv: String, days: Int): Unit = {
    val dated = System.currentTimeMillis() - days * 24L * 3600 * 1000
    logDir(mv).listFiles().filter(_.isFile).foreach(file => file.setLastModified(dated) shouldBe true)
    DeltaLog.clearCache()
  }

  /** VACUUM of `mv`'s table without retention, standing in for one after the 7-day default. */
  protected def vacuum(mv: String): Unit = {
    val maintenance = spark.newSession()
    maintenance.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    maintenance.sql(s"VACUUM delta.`${meta(mv).location}` RETAIN 0 HOURS").collect()
  }

  protected def source(prefix: String): String = {
    val src = s"${prefix}_src"
    sql(s"CREATE TABLE $src (id INT, k STRING, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 'a', 10), (2, 'a', 20), (3, 'b', 30), (4, 'c', 5)")
    src
  }

  protected def change(src: String, round: Int): Unit =
    if (round == 1) {
      sql(s"INSERT INTO $src VALUES (11, 'b', 7), (12, 'd', 40)")
      sql(s"UPDATE $src SET v = v + 1 WHERE id = 2")
      sql(s"DELETE FROM $src WHERE id = 4")
    } else {
      sql(s"INSERT INTO $src VALUES (21, 'a', 3), (22, 'e', 9)")
      sql(s"DELETE FROM $src WHERE id = 11")
    }

  protected def upstream(src: String): String =
    s"SELECT k, SUM(v) AS s, COUNT(*) AS n FROM ${dbt(src)} WHERE v > 0 GROUP BY k"

  protected def totals(src: String): String = s"SELECT COUNT(*) AS m, SUM(s) AS t FROM (${upstream(src)})"

  protected def messages(body: => Any): String =
    Iterator
      .iterate(intercept[Throwable](body))(_.getCause)
      .takeWhile(_ != null)
      .map(e => Option(e.getMessage).getOrElse(""))
      .mkString("\n")
}

/** In CDF mode a reader's range across its upstream's policy switch, and every range after a switch to AUTO gave the
  * upstream a HAVING filter, diffs the upstream's public rows at both ends instead of reading its change feed (#347).
  */
class UpstreamPolicySwitchHistoryCdfSpec
    extends UpstreamRewriteHistoryScenarios("upstream-policy-switch-history")
    with CdfMode {

  /** `p` with an AUTO reader that has a grandchild and an INCREMENTAL STRICT reader, both caught up. */
  private def readers(prefix: String, policy: String, checkpointed: Boolean) = {
    val src = source(prefix)
    val p   = dbt(s"${prefix}_p")
    val dn  = dbt(s"${prefix}_dn")
    val ds  = dbt(s"${prefix}_ds")
    val gc  = dbt(s"${prefix}_gc")
    create(p, policy, upstream(src), checkpointed)
    create(dn, "AUTO", s"SELECT * FROM $p")
    create(ds, "INCREMENTAL STRICT", s"SELECT * FROM $p")
    create(gc, "AUTO", s"SELECT COUNT(*) AS m, SUM(s) AS t FROM $dn")
    Seq(dn, ds, gc).foreach(view => refresh(view)._1 shouldBe "no_pending_deltas")
    (src, p, dn, ds, gc)
  }

  /** The AUTO reader recomputes and its grandchild follows. The STRICT reader refuses, naming the upstream and a
    * remedy, which works. Every view then stays incremental and exact through the next change.
    */
  private def rebaselined(src: String, p: String, dn: String, ds: String, gc: String): Unit = {
    refresh(p)
    assertMvCorrect(p, upstream(src))
    refresh(dn) shouldBe ("full_refresh_executed" -> "cdf_rebaseline")
    assertMvCorrect(dn, upstream(src))
    refresh(gc)
    assertMvCorrect(gc, totals(src))
    val refused = messages(refresh(ds))
    refused should include("INCREMENTAL STRICT refuses a full refresh")
    refused should include(s"${p.split('.').last}: policy_layout_unavailable")
    refused should include("SET REFRESH POLICY INCREMENTAL so a refresh can recompute it")
    sql(s"ALTER MATERIALIZED VIEW $ds SET REFRESH POLICY INCREMENTAL")
    refresh(ds)
    sql(s"ALTER MATERIALIZED VIEW $ds SET REFRESH POLICY INCREMENTAL STRICT")
    assertMvCorrect(ds, upstream(src))
    change(src, 2)
    Seq(p, dn, ds, gc).foreach(refresh)
    Seq(p, dn, ds).foreach(assertMvCorrect(_, upstream(src)))
    assertMvCorrect(gc, totals(src))
  }

  it("recomputes readers across a FULL to AUTO switch once log cleanup removed the version they read") {
    val (src, p, dn, ds, gc) = readers("upsh_fa", "FULL", checkpointed = true)
    age(p, 31)
    change(src, 1)
    sql(s"ALTER MATERIALIZED VIEW $p SET REFRESH POLICY AUTO")
    oldestCommit(p) should be > 0L
    rebaselined(src, p, dn, ds, gc)
  }

  it("recomputes readers across an AUTO to FULL switch once log cleanup removed the version they read") {
    val (src, p, dn, ds, gc) = readers("upsh_af", "AUTO", checkpointed = true)
    age(p, 31)
    change(src, 1)
    sql(s"ALTER MATERIALIZED VIEW $p SET REFRESH POLICY FULL")
    oldestCommit(p) should be > 0L
    rebaselined(src, p, dn, ds, gc)
  }

  it("recomputes readers across a switch once VACUUM removed the files of the version they read") {
    val (src, p, dn, ds, gc) = readers("upsh_va", "FULL", checkpointed = false)
    change(src, 1)
    sql(s"ALTER MATERIALIZED VIEW $p SET REFRESH POLICY AUTO")
    vacuum(p)
    rebaselined(src, p, dn, ds, gc)
  }

  it("keeps readers incremental across a switch of a view that had no commit for a week") {
    val (src, p, dn, ds, gc) = readers("upsh_wk", "FULL", checkpointed = false)
    age(p, 8)
    change(src, 1)
    sql(s"ALTER MATERIALIZED VIEW $p SET REFRESH POLICY AUTO")
    refresh(p)
    Seq(dn, ds).foreach { view =>
      refresh(view)._1 shouldBe "incremental_executed"
      assertMvCorrect(view, upstream(src))
    }
    refresh(gc)
    assertMvCorrect(gc, totals(src))
    change(src, 2)
    Seq(p, dn, ds, gc).foreach(refresh)
    Seq(p, dn, ds).foreach(assertMvCorrect(_, upstream(src)))
    assertMvCorrect(gc, totals(src))
  }

  it("recomputes a reader after the policy-switch recovery of a view its own log cleanup stopped") {
    Seq("AUTO", "INCREMENTAL STRICT").zipWithIndex.foreach { case (policy, i) =>
      val src    = source(s"upsh_rc$i")
      val u      = dbt(s"upsh_rc${i}_u")
      val dn     = dbt(s"upsh_rc${i}_dn")
      val scalar = s"SELECT COUNT(*) AS n, SUM(v) AS s FROM ${dbt(src)}"
      create(u, policy, scalar, checkpointed = true)
      create(dn, "AUTO", s"SELECT * FROM $u")
      refresh(dn)._1 shouldBe "no_pending_deltas"
      age(u, 31)
      change(src, 1)
      // Log cleanup at this refresh's checkpoint removes the version `dn` read, and can stop `u` (#337).
      scala.util.Try(refresh(u))
      sql(s"ALTER MATERIALIZED VIEW $u SET REFRESH POLICY FULL")
      refresh(u)
      sql(s"ALTER MATERIALIZED VIEW $u SET REFRESH POLICY $policy")
      assertMvCorrect(u, scalar)
      refresh(dn) shouldBe ("full_refresh_executed" -> "cdf_rebaseline")
      assertMvCorrect(dn, scalar)
      change(src, 2)
      Seq(u, dn).foreach(refresh)
      Seq(u, dn).foreach(assertMvCorrect(_, scalar))
    }
  }

  /** A HAVING view switched from FULL to AUTO behind a caught-up AUTO reader, which then reads every range of it
    * through its filter.
    */
  private def havingReader(prefix: String, checkpointed: Boolean) = {
    val src  = source(prefix)
    val p    = dbt(s"${prefix}_p")
    val dn   = dbt(s"${prefix}_dn")
    val body = s"SELECT k, SUM(v) AS s, COUNT(*) AS n FROM ${dbt(src)} WHERE v > 0 GROUP BY k HAVING SUM(v) > 8"
    create(p, "FULL", body, checkpointed)
    create(dn, "AUTO", s"SELECT k, s, n FROM $p")
    checkpointing(checkpointed)(sql(s"ALTER MATERIALIZED VIEW $p SET REFRESH POLICY AUTO"))
    refresh(dn)
    RefreshPolicyTransition.isWrapped(meta(p)) shouldBe true
    change(src, 2)
    incremental(p, dn, body)
    (src, p, dn, body)
  }

  private def incremental(p: String, dn: String, body: String): Unit = {
    refresh(p)
    refresh(dn)._1 shouldBe "incremental_executed"
    assertMvCorrect(dn, body)
  }

  it("keeps a reader of a HAVING view incremental after the view had no commit for a week") {
    val (src, p, dn, body) = havingReader("upsh_hw", checkpointed = false)
    age(p, 8)
    change(src, 1)
    incremental(p, dn, body)
  }

  it("recomputes a reader of a HAVING view once log cleanup or VACUUM removed the version it read") {
    Seq(true, false).foreach { cleanup =>
      val (src, p, dn, body) = havingReader(if (cleanup) "upsh_hl" else "upsh_hv", cleanup)
      if (cleanup) age(p, 31)
      change(src, 1)
      refresh(p)
      if (cleanup) oldestCommit(p) should be > 0L else vacuum(p)
      refresh(dn) shouldBe ("full_refresh_executed" -> "cdf_rebaseline")
      assertMvCorrect(dn, body)
      sql(s"INSERT INTO $src VALUES (31, 'b', 2), (32, 'f', 9)")
      incremental(p, dn, body)
    }
  }
}

/** In intercept mode a full rewrite of a view with readers diffs its public rows before and after the write for
  * them (#346).
  */
class UpstreamFullRewriteHistorySpec
    extends UpstreamRewriteHistoryScenarios("upstream-full-rewrite-history")
    with InterceptMode {

  /** `p` with an AUTO reader that has a grandchild, both caught up. */
  private def reader(prefix: String, policy: String, checkpointed: Boolean) = {
    val src = source(prefix)
    val p   = dbt(s"${prefix}_p")
    val dn  = dbt(s"${prefix}_dn")
    val gc  = dbt(s"${prefix}_gc")
    create(p, policy, upstream(src), checkpointed)
    create(dn, "AUTO", s"SELECT * FROM $p")
    create(gc, "AUTO", s"SELECT COUNT(*) AS m, SUM(s) AS t FROM $dn")
    Seq(dn, gc).foreach(view => refresh(view)._1 shouldBe "no_pending_deltas")
    (src, p, dn, gc)
  }

  private def exact(src: String, p: String, dn: String, gc: String): Unit = {
    Seq(dn, gc).foreach(refresh)
    Seq(p, dn).foreach(assertMvCorrect(_, upstream(src)))
    assertMvCorrect(gc, totals(src))
  }

  it("refreshes a FULL view with a reader after log cleanup removed the version it started from") {
    val (src, p, dn, gc) = reader("ufrh_rf", "FULL", checkpointed = true)
    age(p, 31)
    change(src, 1)
    refresh(p)
    oldestCommit(p) should be > 0L
    exact(src, p, dn, gc)
    change(src, 2)
    refresh(p)
    exact(src, p, dn, gc)
    Seq(gc, dn, p).foreach(view => sql(s"DROP MATERIALIZED VIEW $view"))
  }

  it("switches a view with a reader to AUTO and back after log cleanup removed the version it started from") {
    val (src, p, dn, gc) = reader("ufrh_sw", "FULL", checkpointed = true)
    age(p, 31)
    change(src, 1)
    sql(s"ALTER MATERIALIZED VIEW $p SET REFRESH POLICY AUTO")
    oldestCommit(p) should be > 0L
    exact(src, p, dn, gc)
    age(p, 31)
    change(src, 2)
    sql(s"ALTER MATERIALIZED VIEW $p SET REFRESH POLICY FULL")
    exact(src, p, dn, gc)
  }

  it("refreshes and switches a view with a reader that had no commit for a week") {
    val (src, p, dn, gc) = reader("ufrh_wk", "FULL", checkpointed = false)
    age(p, 8)
    change(src, 1)
    refresh(p)
    exact(src, p, dn, gc)
    age(p, 8)
    change(src, 2)
    sql(s"ALTER MATERIALIZED VIEW $p SET REFRESH POLICY AUTO")
    exact(src, p, dn, gc)
  }
}
