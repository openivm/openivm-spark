package org.openivm.spark.commands

import java.io.File
import java.nio.file.Files
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.{col, explode, greatest, lit, sequence, sum}
import org.apache.spark.sql.delta.actions.{AddCDCFile, AddFile, RemoveFile}
import org.openivm.spark.common.{CdfWatermarkCatalog, DeltaTableVersion, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}
import scala.util.Try

abstract class Idle635(kind: String, scenario: String)
    extends IvmParitySpecBase("i635" + kind + scenario)
    with CdfMode {
  private val prefix        = "i635" + kind + scenario
  private val db            = prefix + "_db"
  private val view          = prefix + "_mv"
  private val lhs           = db + ".lhs"
  private val b             = db + ".rhs"
  private val hash          = "0123456789abcdef0123456789abcdef"
  private val dv            = scenario == "dv" || scenario.contains("copyon")
  private val dvMaintenance = scenario == "dv"
  private val skip          = scenario.startsWith("skip")
  private val schemaCut     = scenario.startsWith("skipschema")
  private val gapAppend     = scenario.contains("append")
  private val logLoss       = scenario.contains("unread")
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.databricks.delta.properties.defaults.enableChangeDataFeed" -> "true",
    "spark.sql.session.timeZone"                                      -> "UTC",
    "spark.openivm.catalogPreservesColumnCase"                        -> "true",
    "spark.openivm.rocksdb.multiProcess"                              -> "false",
    FeatureGate.StateSyncAsyncEnabledKey                              -> "false",
    FeatureGate.RetainedCopyEnabledKey                                -> scenario.contains("copyon").toString
  )
  private def snap(name: String) = DeltaTableVersion.requireSnapshot(spark, name)
  private def query(left: String, right: String): String = kind match {
    case "group" =>
      s"SELECT s.k AS sk, SUM(s.v) AS total, SUM(l.v) AS right_total, COUNT(*) AS n FROM $left s INNER JOIN $right l ON s.k=l.k GROUP BY s.k"
    case _ =>
      val join = if (kind == "left") "LEFT" else "INNER"
      s"SELECT s.k AS sk,s.v AS amount,l.v AS label FROM $left s $join JOIN $right l ON s.k=l.k"
  }
  private def marksFor(name: String) = {
    val m = MvCatalog.lookup(spark, TableIdentifier(name)).get
    CdfWatermarkCatalog.getAll(spark, MvCommandHelper.metaName(m.name), m.sourceTables)
  }
  private def marks = marksFor(view)
  private def refresh(tag: String, expected: String): String = {
    val outcome = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS")
      .head()
      .getAs[String]("outcome")
    assertMvCorrect(view, expected)
    if (tag == "after_rebuild") assert(outcome == "incremental_executed")
    outcome
  }
  private def seed(t: String): Unit = {
    sql(
      s"CREATE TABLE $t(uid INT,k INT,v INT) USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors'='$dv'${if (logLoss) ", 'delta.checkpointInterval'='12'"
        else ""})"
    ).collect()
    sql(s"INSERT INTO $t VALUES (1,1,10),(2,1,10),(3,2,20),(4,NULL,40),(5,3,30),(6,5,50)").collect()
    sql(s"INSERT INTO $t VALUES (7,7,70),(8,8,80),(9,9,90),(10,9,90)").collect()
    if (dv) sql(s"DELETE FROM $t WHERE uid=7").collect()
    for (i <- (if (dv) 4 else 3) to 9) sql(s"ALTER TABLE $t SET TBLPROPERTIES ('probe.seed'='$i')").collect()
    assert(snap(t).version == 9L)
    if (dv) assert(!snap(t).allFiles.where("deletionVector IS NOT NULL").isEmpty)
  }
  private def age(t: String): Unit = {
    val old = System.currentTimeMillis() - 31L * 86400000L
    new File(snap(t).deltaLog.logPath.toUri)
      .listFiles()
      .filter(f => f.isFile && !f.getName.startsWith("."))
      .foreach(f => assert(f.setLastModified(old)))
  }
  private def changed(t: String, step: Int): Unit = {
    val left = t == lhs
    val rows = step match {
      case 10 if left => "(1,2,11,0),(3,2,20,1),(11,4,44,0),(4,1,41,0)"
      case 10         => "(1,4,111,0),(3,2,20,1),(11,6,66,0),(4,1,140,0)"
      case 11 if left => "(2,NULL,22,0),(5,3,30,1),(3,2,21,0)"
      case 11         => "(2,4,222,0),(5,3,30,1),(3,2,121,0)"
      case 12 if left => "(3,1,31,0),(6,5,50,1),(5,3,33,0)"
      case 12         => "(3,NULL,131,0),(6,5,50,1),(5,3,133,0)"
    }
    sql(s"""MERGE INTO $t AS t USING (SELECT * FROM VALUES $rows AS x(uid,k,v,d)) AS x ON t.uid=x.uid
        WHEN MATCHED AND x.d=1 THEN DELETE
        WHEN MATCHED THEN UPDATE SET k=x.k,v=x.v
        WHEN NOT MATCHED THEN INSERT (uid,k,v) VALUES (x.uid,x.k,x.v)""").collect()
    assert(snap(t).version == step.toLong)
  }
  private def confirm(t: String, end: Long): Unit = {
    val log = snap(t).deltaLog
    assert(!new File(new File(log.logPath.toUri), "00000000000000000009.json").exists())
    intercept[Exception](log.getSnapshotAt(9L))
    val changes = log.getChanges(10L, failOnDataLoss = true).toList
    assert(changes.map(_._1) == (10L to end).toList)
    if (dvMaintenance) {
      assert(changes.flatMap(_._2).forall {
        case f: AddFile    => !f.dataChange
        case f: RemoveFile => !f.dataChange
        case _             => true
      })
      assert(snap(t).allFiles.where("deletionVector IS NOT NULL").isEmpty)
    } else {
      val feed = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", 10L)
        .option("endingVersion", end)
        .load(log.dataPath.toString)
      val types = feed.select("_commit_version", "_change_type").distinct().collect().groupBy(_.getLong(0))
      for (i <- 10L to (if (schemaCut) 11 else end))
        assert(types(i).map(_.getString(1)).toSet == Set("insert", "delete", "update_preimage", "update_postimage"))
    }
  }
  it("checks the exact bag and repeated refresh across an expired join cut") {
    sql(s"CREATE DATABASE $db").collect()
    if (skip) spark.conf.set(FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey, db)
    seed(lhs); seed(b)
    val body   = query(lhs, b)
    val policy = if (scenario.endsWith("auto")) "AUTO" else "INCREMENTAL STRICT"
    def create(name: String): Unit = {
      sql(
        s"CREATE MATERIALIZED VIEW $name TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') REFRESH POLICY $policy AS $body"
      ).collect()
    }
    create(view)
    val refreshProbe = view + "_r"; val cineProbe = view + "_c"
    if (schemaCut) { create(refreshProbe); create(cineProbe) }
    def freezeFrame(df: DataFrame, name: String): Unit =
      spark.createDataFrame(spark.sparkContext.parallelize(df.collect().toSeq), df.schema).createOrReplaceTempView(name)
    def freeze(expected: String, name: String): Unit = freezeFrame(spark.sql(expected), name)
    def mergedCopy(seed: String, current: String): DataFrame = {
      val accepted = spark
        .sql(s"SELECT k,v FROM $seed")
        .withColumn("_accepted", lit(1L))
        .withColumn("_current", lit(0L))
      val snapshot = spark
        .sql(s"SELECT k,v FROM $current")
        .withColumn("_accepted", lit(0L))
        .withColumn("_current", lit(1L))
      accepted
        .unionByName(snapshot)
        .groupBy("k", "v")
        .agg(sum(col("_accepted")).as("_accepted"), sum(col("_current")).as("_current"))
        .withColumn("_copies", greatest(col("_accepted"), col("_current")))
        .withColumn("_copy", explode(sequence(lit(1L), col("_copies"))))
        .select("k", "v")
    }
    val leftSeed  = prefix + "_left_seed"
    val rightSeed = prefix + "_right_seed"
    if (schemaCut) { freeze(s"SELECT k,v FROM $lhs", leftSeed); freeze(s"SELECT k,v FROM $b", rightSeed) }
    val before = spark.sql(body)
    spark
      .createDataFrame(spark.sparkContext.parallelize(before.collect().toSeq), before.schema)
      .createOrReplaceTempView(prefix + "_prior")
    val prior = s"SELECT * FROM ${prefix}_prior"
    assertMvCorrect(view, body)
    age(lhs); age(b); DeltaLog.clearCache()
    refresh("idle", body)
    val old     = marks
    val version = mvDataVersion(view)
    val end     = if (dvMaintenance || scenario == "one") 10 else 12
    if (schemaCut) {
      changed(lhs, 10); changed(b, 10)
      if (gapAppend) {
        sql(s"INSERT INTO $lhs VALUES (30,909,17),(31,909,17)").collect()
        sql(s"INSERT INTO $b VALUES (30,909,19)").collect()
      } else { changed(lhs, 11); changed(b, 11) }
      sql(s"ALTER TABLE $lhs ADD COLUMNS (unused INT)").collect()
      sql(s"ALTER TABLE $b ADD COLUMNS (unused INT)").collect()
    } else if (dv) {
      sql(s"OPTIMIZE $lhs").collect()
      sql(s"REORG TABLE $b APPLY (PURGE)").collect()
    } else for (i <- 10 to end) { changed(lhs, i); changed(b, i) }
    DeltaLog.clearCache()
    if (schemaCut && (gapAppend || logLoss)) {
      Seq(lhs, b).foreach { t =>
        val log = snap(t).deltaLog
        assert(snap(t).version == 12L)
        assert(log.getChanges(10L, failOnDataLoss = true).map(_._1).toList == List(10L, 11L, 12L))
        if (logLoss) {
          val dir = new File(log.logPath.toUri)
          assert(dir.listFiles().exists(_.getName.startsWith("00000000000000000012.checkpoint")))
          for (v <- 0L to 11L) Files.deleteIfExists(new File(dir, f"$v%020d.json").toPath)
          DeltaLog.clearCache()
          assert(snap(t).version == 12L)
          intercept[Exception](snap(t).deltaLog.getSnapshotAt(9L))
          assert(Try(snap(t).deltaLog.getChanges(10L, failOnDataLoss = true).toList).isFailure)
        } else intercept[Exception](log.getSnapshotAt(9L))
      }
    } else { confirm(lhs, end); confirm(b, end) }
    if (scenario == "missing") {
      val log = snap(b).deltaLog
      val file = log
        .getChanges(11L, failOnDataLoss = true)
        .next()
        ._2
        .collectFirst { case c: AddCDCFile =>
          new File(new Path(log.dataPath, c.path).toUri)
        }
        .get
      val held = new File(file.getParentFile, file.getName + ".hold")
      assert(file.renameTo(held))
      try {
        val failure = intercept[IllegalStateException](refreshMv(view))
        assert(failure.getMessage.contains("cdf_change_data_unavailable"))
        assert(marks == old && mvDataVersion(view) == version)
        assertMvCorrect(view, prior)
      } finally assert(held.renameTo(file))
    }
    def cutFor(name: String) =
      MvCatalog.lookup(spark, TableIdentifier(name)).get.properties(org.openivm.spark.common.DeltaSourcePolicy.Property)
    def cut    = cutFor(view)
    val oldCut = if (skip) Some(cut) else None
    def bagDiff(expected: String, name: String = view): (Vector[String], Vector[String]) = {
      val want    = spark.sql(expected)
      val got     = spark.table(name).select(want.columns.head, want.columns.tail.toIndexedSeq: _*)
      val missing = want.exceptAll(got).toJSON.collect().sorted.toVector
      val extra   = got.exceptAll(want).toJSON.collect().sorted.toVector
      (missing, extra)
    }
    def bag(label: String, expected: String, name: String = view): Boolean = {
      val (missing, extra) = bagDiff(expected, name)
      missing.isEmpty && extra.isEmpty
    }
    if (schemaCut) {
      val issues                                  = scala.collection.mutable.ArrayBuffer.empty[String]
      def check(ok: Boolean, label: String): Unit = if (!ok) { issues += label; () }
      def expected(seed: String, t: String): String = {
        val old = s"SELECT k,v FROM $seed"
        if (gapAppend) s"$old UNION ALL SELECT k,v FROM $t WHERE k=909"
        else old
      }
      val expectLeft = prefix + "_expect_l"; val expectRight = prefix + "_expect_r"
      if (logLoss && scenario.contains("copyon")) {
        freezeFrame(mergedCopy(leftSeed, lhs), expectLeft)
        freezeFrame(mergedCopy(rightSeed, b), expectRight)
      } else {
        freeze(expected(leftSeed, lhs), expectLeft)
        freeze(expected(rightSeed, b), expectRight)
      }
      val accepted = query(expectLeft, expectRight)
      for (
        (stage, probe, statement) <- List(
          (
            "implicit_refresh",
            refreshProbe,
            s"REFRESH MATERIALIZED VIEW $refreshProbe EXPECT QUERY HASH '$hash' IF EXISTS"
          ),
          (
            "implicit_cine",
            cineProbe,
            s"CREATE MATERIALIZED VIEW IF NOT EXISTS $cineProbe TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') REFRESH POLICY $policy AS $body"
          )
        )
      ) {
        val c = cutFor(probe); val v = mvDataVersion(probe); val m = marksFor(probe)
        assert(m.size == 2 && m.values.forall(_ == 9L))
        val result = Try(sql(statement).collect())
        val chain =
          result.failed.toOption.toList.flatMap(e => Iterator.iterate(e)(_.getCause).takeWhile(_ != null).toList)
        if (stage == "implicit_cine" && logLoss && scenario.contains("copyon")) {
          val (missingCine, extraCine) = bagDiff(accepted, probe)
          val after                    = cutFor(probe)
          check(
            result.isSuccess && missingCine.isEmpty && extraCine.isEmpty && marksFor(probe).size == 2 &&
              marksFor(probe).values.forall(_ == 12L) && mvDataVersion(probe) > v && c != after,
            s"retained-copy CINE did not re-cut exactly: missing=${missingCine.mkString(",")} " +
              s"extra=${extraCine.mkString(",")}"
          )
          val sources = new com.fasterxml.jackson.databind.ObjectMapper().readTree(after).path("sources")
          check(
            sources.size() == 2 && (0 until sources.size()).forall(i =>
              sources.get(i).path("resumed").path("accepted_rows").asText() == "merged_copy"
            ),
            "retained-copy CINE did not record merged_copy for both inputs"
          )
        } else {
          val exact = bag(stage + "_ledger", prior, probe)
          check(
            marksFor(probe) == m && mvDataVersion(probe) == v && c == cutFor(probe) && exact,
            stage + " changed the v9 cut or target"
          )
          check(
            chain.exists(_.isInstanceOf[org.openivm.spark.common.OpenIvmInputRebaselineRequiredException]) && chain
              .exists(e =>
                Option(e.getMessage)
                  .exists(_.contains(s"ALTER MATERIALIZED VIEW $probe RESUME INPUTS FROM CURRENT SNAPSHOT"))
              ),
            stage + " missing typed RESUME remedy"
          )
        }
      }
      val result = Try(sql(s"ALTER MATERIALIZED VIEW $view RESUME INPUTS FROM CURRENT SNAPSHOT").collect())
      if (logLoss && !scenario.contains("copyon")) {
        val chain =
          result.failed.toOption.toList.flatMap(e => Iterator.iterate(e)(_.getCause).takeWhile(_ != null).toList)
        check(
          chain.exists(_.isInstanceOf[org.openivm.spark.common.OpenIvmInputRebaselineRequiredException]) && chain
            .exists(e => Option(e.getMessage).exists(_.contains("no retained input copy"))) && chain
            .exists(e => Option(e.getMessage).exists(_.contains(s"DROP MATERIALIZED VIEW $view"))),
          "unreadable gap without a retained copy did not name the required recovery"
        )
        check(
          result.isFailure && marks == old && mvDataVersion(view) == version && oldCut.contains(cut) && bag(
            "RESUME_REFUSED",
            prior
          ),
          "RESUME without an accepted input copy changed rows or cursors"
        )
      } else {
        val (missingResume, extraResume) = bagDiff(accepted)
        check(
          missingResume.isEmpty && extraResume.isEmpty,
          s"explicit resume differs from accepted-input oracle: missing=${missingResume.mkString(",")} " +
            s"extra=${extraResume.mkString(",")}"
        )
        assert(result.isSuccess, result.failed.toOption.map(_.toString).getOrElse(""))
        check(marks.size == 2 && marks.values.forall(_ == 12L), "RESUME did not move both marks to v12")
        val sources = new com.fasterxml.jackson.databind.ObjectMapper().readTree(cut).path("sources")
        check(sources.size() == 2, "missing input entries")
        (0 until sources.size()).foreach { i =>
          val entry = sources.get(i); val resumed = entry.path("resumed")
          check(
            entry.path("version").asLong(-1) == 12L && resumed.path("from_version").asLong(-1) == 9L,
            "receipt lacks v9 to v12 cut"
          )
          if (logLoss) {
            val versions = resumed.path("unread_skipped_versions")
            val unread   = (0 until versions.size()).map(i => versions.get(i).asLong())
            check(
              resumed.path("accepted_rows").asText() == "merged_copy" && unread.contains(10L) && unread.contains(
                11L
              ) && resumed.path("unread_skipped_commits").asLong() == unread.size.toLong,
              "incorrect merged_copy history receipt"
            )
          } else
            check(
              resumed.path("accepted_rows").asText().nonEmpty && resumed
                .path("unread_skipped_commits")
                .asLong(-1) == 0L,
              "incorrect readable-gap receipt"
            )
        }
        sql(s"INSERT INTO $lhs VALUES (40,1,27,NULL)").collect()
        val lNext = prefix + "_next_l"; val rNext = prefix + "_next_r"
        if (logLoss) {
          freezeFrame(mergedCopy(leftSeed, lhs), lNext)
          freezeFrame(mergedCopy(rightSeed, b), rNext)
        } else {
          freeze(s"SELECT * FROM $expectLeft UNION ALL SELECT k,v FROM $lhs WHERE uid=40", lNext)
          freeze(s"SELECT * FROM $expectRight", rNext)
        }
        val nextQuery      = query(lNext, rNext)
        val resumedVersion = mvDataVersion(view)
        val followUp       = Try(refresh("after_rebuild", nextQuery))
        check(followUp.isSuccess, followUp.failed.toOption.map(_.toString).getOrElse("follow-up refresh failed"))
        val (missingNext, extraNext) = bagDiff(nextQuery)
        check(
          missingNext.isEmpty && extraNext.isEmpty && marks.size == 2 && marks.get(lhs).contains(13L) && marks
            .get(b)
            .contains(12L) && mvDataVersion(view) > resumedVersion,
          s"follow-up cut incorrect: missing=${missingNext.mkString(",")} extra=${extraNext.mkString(",")}"
        )
      }
      assert(issues.isEmpty, issues.mkString("; "))
    } else if (skip) {
      val result = Try(refresh("post", prior))
      assert(bag("POST_LEDGER", prior))
      if (result.isFailure) {
        assert(marks == old && mvDataVersion(view) == version)
      } else {
        assert(marks.size == 2 && marks.values.forall(_ == 12L) && mvDataVersion(view) == version)
        assert(result.get == "noop_fast_exit")
      }
      if (result.isSuccess) refresh("repeat", prior)
    } else {
      refresh("post", body)
      assert(marks.size == 2 && marks.values.forall(_ == end.toLong))
      refresh("repeat", body)
      sql(s"INSERT INTO $lhs VALUES (30,9,17)").collect()
      sql(s"INSERT INTO $b VALUES (30,9,19)").collect()
      refresh("next", body)
    }
  }
}
class Idle635LeftMixedSpec       extends Idle635("left", "mixed")
class Idle635InnerMixedSpec      extends Idle635("inner", "mixed")
class Idle635GroupMixedSpec      extends Idle635("group", "mixed")
class Idle635LeftOneSpec         extends Idle635("left", "one")
class Idle635InnerOneSpec        extends Idle635("inner", "one")
class Idle635GroupOneSpec        extends Idle635("group", "one")
class Idle635LeftDvSpec          extends Idle635("left", "dv")
class Idle635InnerDvSpec         extends Idle635("inner", "dv")
class Idle635GroupDvSpec         extends Idle635("group", "dv")
class Idle635LeftMissingSpec     extends Idle635("left", "missing")
class Idle635InnerMissingSpec    extends Idle635("inner", "missing")
class Idle635GroupMissingSpec    extends Idle635("group", "missing")
class Idle635LeftAutoSpec        extends Idle635("left", "auto")
class Idle635LeftSkipSpec        extends Idle635("left", "skip")
class Idle635InnerAutoSpec       extends Idle635("inner", "auto")
class Idle635InnerSkipSpec       extends Idle635("inner", "skip")
class Idle635GroupAutoSpec       extends Idle635("group", "auto")
class Idle635GroupSkipSpec       extends Idle635("group", "skip")
class Idle635LeftSkipAutoSpec    extends Idle635("left", "skipauto")
class Idle635InnerSkipAutoSpec   extends Idle635("inner", "skipauto")
class Idle635GroupSkipAutoSpec   extends Idle635("group", "skipauto")
class Idle635LeftSchemaSpec      extends Idle635("left", "skipschema")
class Idle635InnerSchemaSpec     extends Idle635("inner", "skipschema")
class Idle635GroupSchemaSpec     extends Idle635("group", "skipschema")
class Idle635LeftSchemaAutoSpec  extends Idle635("left", "skipschemaauto")
class Idle635InnerSchemaAutoSpec extends Idle635("inner", "skipschemaauto")
class Idle635GroupSchemaAutoSpec extends Idle635("group", "skipschemaauto")

class Idle635GroupSchemaAppendSpec extends Idle635("group", "skipschemaappend")

class Idle635GroupSchemaAppendAutoSpec extends Idle635("group", "skipschemaappendauto")

class Idle635GroupSchemaUnreadSpec extends Idle635("group", "skipschemaunread")

class Idle635GroupSchemaUnreadAutoSpec extends Idle635("group", "skipschemaunreadauto")

class Idle635LeftSchemaAppendSpec extends Idle635("left", "skipschemaappend")

class Idle635LeftSchemaAppendAutoSpec extends Idle635("left", "skipschemaappendauto")

class Idle635LeftSchemaUnreadSpec extends Idle635("left", "skipschemaunread")

class Idle635LeftSchemaUnreadAutoSpec extends Idle635("left", "skipschemaunreadauto")

class Idle635InnerSchemaAppendSpec extends Idle635("inner", "skipschemaappend")

class Idle635InnerSchemaAppendAutoSpec extends Idle635("inner", "skipschemaappendauto")

class Idle635InnerSchemaUnreadSpec extends Idle635("inner", "skipschemaunread")

class Idle635InnerSchemaUnreadAutoSpec extends Idle635("inner", "skipschemaunreadauto")

class Idle635GroupSchemaUnreadCopyOnSpec extends Idle635("group", "skipschemaunreadcopyon")

class Idle635GroupSchemaUnreadCopyOnAutoSpec extends Idle635("group", "skipschemaunreadcopyonauto")

class Idle635LeftSchemaUnreadCopyOnSpec extends Idle635("left", "skipschemaunreadcopyon")

class Idle635LeftSchemaUnreadCopyOnAutoSpec extends Idle635("left", "skipschemaunreadcopyonauto")

class Idle635InnerSchemaUnreadCopyOnSpec extends Idle635("inner", "skipschemaunreadcopyon")

class Idle635InnerSchemaUnreadCopyOnAutoSpec extends Idle635("inner", "skipschemaunreadcopyonauto")

class Idle635GroupSchemaCopyOnSpec           extends Idle635("group", "skipschemacopyon")
class Idle635GroupSchemaAppendCopyOnAutoSpec extends Idle635("group", "skipschemaappendcopyonauto")
