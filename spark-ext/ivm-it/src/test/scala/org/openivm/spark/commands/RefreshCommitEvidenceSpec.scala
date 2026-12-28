package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{ChangeWatermark, DeltaCommitClassifier, DeltaTableVersion, MvMetadata, StagingCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.File
import java.sql.Timestamp

class RefreshCommitEvidenceSpec extends IvmParitySpecBase("refresh-commit-evidence") with CdfMode {
  private val tagKey = "spark.databricks.delta.commitInfo.userMetadata"

  it("proves a stated source interval only with positive evidence for both of its bounds") {
    val source  = "default.rce_source"
    val missing = "default.rce_missing"
    sql(s"CREATE TABLE $source(id INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1)")
    val current = DeltaTableVersion.latestOption(spark, source).get
    val target  = new File(warehouseDir, "rce_target").getAbsolutePath
    spark.range(1).write.format("delta").save(target)

    // Appends one commit tagged by a refresh that started from the target's head and inspects it as unacknowledged.
    def proves(sources: Seq[String], cursors: Map[String, Long], ends: String): Boolean = {
      val log  = DeltaLog.forTable(spark, target)
      val base = log.update()
      val meta = MvMetadata(
        TableIdentifier("rce_view", Some("default")),
        "SELECT 1",
        0,
        "TEST",
        base.version,
        sources,
        "",
        target,
        new Timestamp(0L),
        Map(MvMetadata.TargetDeltaTableIdKey -> base.metadata.id)
      )
      val binding = RefreshCommitEvidence.binding(meta, cursors)
      spark.conf.set(tagKey, s"${DeltaCommitClassifier.RefreshCommit};b=$binding;x=$ends")
      try spark.range(1).write.format("delta").mode("append").save(target)
      finally spark.conf.unset(tagKey)
      RefreshCommitEvidence.provenBase(spark, meta, binding, cursors, log.update()).isDefined
    }

    val cases = Seq(
      "bounded"                -> proves(Seq(source), Map(source -> 0L), current.toString),
      "no interval stated"     -> proves(Seq(source), Map(source -> 0L), ""),
      "ends before its cursor" -> proves(Seq(source), Map(source -> current), (current - 1L).toString),
      "ends after the source"  -> proves(Seq(source), Map(source -> 0L), (current + 1L).toString),
      "no acknowledged cursor" -> proves(Seq(source), Map.empty, current.toString),
      "unreadable source"      -> proves(Seq(missing), Map(missing -> 0L), "1")
    )
    cases shouldBe Seq(
      "bounded"                -> true,
      "no interval stated"     -> true,
      "ends before its cursor" -> false,
      "ends after the source"  -> false,
      "no acknowledged cursor" -> false,
      "unreadable source"      -> false
    )
  }

  it("proves a later refresh only when it started from the state the refresh before it published") {
    val source = "default.rce_chain_source"
    sql(s"CREATE TABLE $source(id INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1)")
    sql(s"INSERT INTO $source VALUES (2)")
    val current = DeltaTableVersion.latestOption(spark, source).get

    // A refresh from the recorded state consumes the source up to version 1; a second one then commits as `second`.
    def chain(name: String, foreignBetween: Boolean = false)(second: (MvMetadata, Long) => (String, String)) = {
      val target = new File(warehouseDir, s"rce_chain_$name").getAbsolutePath
      spark.range(1).write.format("delta").save(target)
      val log = DeltaLog.forTable(spark, target)
      def append(tag: String): Long = {
        spark.conf.set(tagKey, tag)
        try spark.range(1).write.format("delta").mode("append").save(target)
        finally spark.conf.unset(tagKey)
        log.update().version
      }
      val base = log.update()
      val meta = MvMetadata(
        TableIdentifier("rce_chain", Some("default")),
        "SELECT 1",
        0,
        "TEST",
        base.version,
        Seq(source),
        "",
        target,
        new Timestamp(0L),
        Map(MvMetadata.TargetDeltaTableIdKey -> base.metadata.id)
      )
      val cursors = Map(source -> 0L)
      val binding = RefreshCommitEvidence.binding(meta, cursors)
      val first   = append(s"${DeltaCommitClassifier.RefreshCommit};b=$binding;x=1")
      if (foreignBetween) append("")
      val (next, ends) = second(meta, first)
      append(s"${DeltaCommitClassifier.RefreshCommit};b=$next;x=$ends")
      RefreshCommitEvidence.provenBase(spark, meta, binding, cursors, log.update()).isDefined
    }
    def published(meta: MvMetadata, version: Long, extra: Map[String, String] = Map.empty): MvMetadata =
      meta.copy(
        lastVersion = version,
        properties = meta.properties ++ extra ++
          MvMetadata.changeWatermarkProperties(Map(source -> ChangeWatermark.DeltaVersion(1L)))
      )
    def from(state: MvMetadata, cursor: Long, ends: Long = current) =
      RefreshCommitEvidence.binding(state, Map(source -> cursor)) -> ends.toString

    val cases = Seq(
      "follows"                -> chain("follows")((meta, v) => from(published(meta, v), 1L)),
      "foreign commit between" -> chain("foreign", foreignBetween = true)((meta, v) => from(published(meta, v), 1L)),
      "unpublished property"   -> chain("property")((meta, v) => from(published(meta, v, Map("k" -> "v")), 1L)),
      "cursor not advanced"    -> chain("cursor")((meta, v) => from(published(meta, v), 0L)),
      "other recorded version" -> chain("version")((meta, v) => from(published(meta, v + 1L), 1L)),
      "ends before its cursor" -> chain("ends")((meta, v) => from(published(meta, v), 1L, 0L))
    )
    cases shouldBe Seq(
      "follows"                -> true,
      "foreign commit between" -> false,
      "unpublished property"   -> false,
      "cursor not advanced"    -> false,
      "other recorded version" -> false,
      "ends before its cursor" -> false
    )
  }

  it("proves a later intercept refresh only from the consumed cut and token it states") {
    val source = "default.rce_intercept_source"
    val token  = StagingCatalog.CompletedRefreshTokenKey

    // A refresh from the recorded state, bound to the consumed cut `cut-0`, commits; a second one then commits with
    // the binding and stated fields that `second` returns.
    def chain(name: String)(second: (MvMetadata, Long) => (String, String)): Boolean = {
      val target = new File(warehouseDir, s"rce_intercept_$name").getAbsolutePath
      spark.range(1).write.format("delta").save(target)
      val log = DeltaLog.forTable(spark, target)
      def append(tag: String): Long = {
        spark.conf.set(tagKey, tag)
        try spark.range(1).write.format("delta").mode("append").save(target)
        finally spark.conf.unset(tagKey)
        log.update().version
      }
      val base = log.update()
      val meta = MvMetadata(
        TableIdentifier("rce_intercept", Some("default")),
        "SELECT 1",
        0,
        "TEST",
        base.version,
        Seq(source),
        "",
        target,
        new Timestamp(0L),
        Map(MvMetadata.TargetDeltaTableIdKey -> base.metadata.id, token -> "t0")
      )
      val binding        = RefreshCommitEvidence.binding(meta, Map.empty, Some("cut-0"))
      val first          = append(s"${DeltaCommitClassifier.RefreshCommit};b=$binding;x=;c=cut-0;t=t0")
      val (next, stated) = second(meta, first)
      append(s"${DeltaCommitClassifier.RefreshCommit};b=$next;x=$stated")
      RefreshCommitEvidence.provenBase(spark, meta, binding, Map.empty, log.update()).isDefined
    }
    def published(meta: MvMetadata, version: Long, extra: Map[String, String] = Map.empty): MvMetadata =
      meta.copy(lastVersion = version, properties = meta.properties ++ extra + (token -> "t1"))
    def from(state: MvMetadata) = RefreshCommitEvidence.binding(state, Map.empty, Some("cut-1"))

    val cases = Seq(
      "states its start"       -> chain("follows")((meta, v) => from(published(meta, v)) -> ";c=cut-1;t=t1"),
      "states no cut"          -> chain("uncut")((meta, v) => from(published(meta, v)) -> ";t=t1"),
      "states another cut"     -> chain("cut")((meta, v) => from(published(meta, v)) -> ";c=cut-2;t=t1"),
      "states another token"   -> chain("token")((meta, v) => from(published(meta, v)) -> ";c=cut-1;t=t2"),
      "other recorded version" -> chain("version")((meta, v) => from(published(meta, v + 1L)) -> ";c=cut-1;t=t1"),
      "unpublished property" -> chain("property") { (meta, v) =>
        from(published(meta, v, Map("k" -> "v"))) -> ";c=cut-1;t=t1"
      }
    )
    cases shouldBe Seq(
      "states its start"       -> true,
      "states no cut"          -> false,
      "states another cut"     -> false,
      "states another token"   -> false,
      "other recorded version" -> false,
      "unpublished property"   -> false
    )
  }

  it("binds a start state without what a refresh records for its planning before it publishes") {
    val cursors = Map("default.rce_planning_source" -> 1L)
    val meta = MvMetadata(
      TableIdentifier("rce_planning", Some("default")),
      "SELECT 1",
      0,
      "TEST",
      3L,
      cursors.keys.toSeq,
      "",
      new File(warehouseDir, "rce_planning").getAbsolutePath,
      new Timestamp(0L),
      Map("k" -> "v")
    )
    def bound(properties: (String, String)*) =
      RefreshCommitEvidence.binding(meta.copy(properties = meta.properties ++ properties), cursors)
    bound(
      s"${MvMetadata.CompileCachePrefix}:fingerprint:tier:sql" -> "SELECT 1",
      MvMetadata.LastCostModelHintKey                          -> "incremental",
      RecomputeDiff.ProgramMsProperty                          -> "5@1",
      RecomputeDiff.RecomputeMsProperty                        -> "7"
    ) shouldBe bound()
    bound("k" -> "w") should not be bound()
  }
}
