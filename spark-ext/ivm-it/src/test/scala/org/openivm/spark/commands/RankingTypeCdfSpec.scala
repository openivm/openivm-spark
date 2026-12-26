package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.{DataType, LongType}
import org.openivm.spark.common.{FeatureGate, MvCatalog, PublicOutputNames, RefreshPolicy}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A view stores each numeric column a ranking function feeds at the type Spark gives its definition, though OpenIVM's
  * compiler types ranking functions BIGINT (#468, #480), and a view an earlier build stored such a column for at the
  * compiler's type rebuilds once.
  */
class RankingTypeCdfSpec extends IvmParitySpecBase("ranking-type") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StatePathKey             -> s"$warehouseDir/state"
  )

  private val hash   = "0123456789abcdef0123456789abcdef"
  private val streak = "seq - ROW_NUMBER() OVER (PARTITION BY a, b ORDER BY seq, STRUCT(*))"

  private def ident(view: String)          = spark.sessionState.sqlParser.parseTableIdentifier(view)
  private def meta(view: String)           = MvCatalog.lookup(spark, ident(view)).get
  private def backing(view: String)        = DeltaLog.forTable(spark, new Path(meta(view).location)).update()
  private def backingVersion(view: String) = backing(view).version

  private def ddl(view: String, policy: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    )

  private def refresh(view: String): (String, String) = {
    val row = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getAs[String]("outcome") -> row.getAs[String]("reason")
  }

  private def seed(src: String): Unit = {
    sql(s"CREATE TABLE $src (a STRING, b STRING, seq INT, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES ('x','p',1,10),('x','p',2,11),('x','p',4,12),('x','q',1,13),('y','p',3,14)")
  }

  /** Each column of the definition, with the type Spark gives it, the public view's and the type the table stores. */
  private def types(view: String, query: String): Seq[(String, DataType, DataType, DataType)] = {
    val stored = backing(view).schema
    val public = spark.table(view).schema
    val names  = PublicOutputNames.of(meta(view).properties)
    spark.sql(query).schema.fields.toSeq.map { f =>
      (f.name, f.dataType, public(f.name).dataType, stored(names.physical(f.name)).dataType)
    }
  }

  private def typedAsDefined(view: String, query: String): Unit =
    withClue(s"$view: ")(types(view, query).foreach { case (column, defined, public, stored) =>
      (column, public, stored) shouldBe ((column, defined, defined))
    })

  /** Leaves `view` as a build before #480 did: its table stores `grp` at the BIGINT OpenIVM's compiler gives it, and its
    * public view casts it back.
    */
  private def storedByEarlierBuild(view: String): Unit = {
    val current = meta(view)
    val visible = spark.table(view).schema
    spark.read
      .format("delta")
      .load(current.location)
      .withColumn("grp", col("grp").cast(LongType))
      .write
      .format("delta")
      .mode("overwrite")
      .option("overwriteSchema", "true")
      .save(current.location)
    val older = current.copy(lastVersion = backingVersion(view))
    MvCatalog.upsert(spark, older)
    RefreshPolicyTransition.publishView(spark, ident(view), older, visible)
    backing(view).schema("grp").dataType shouldBe LongType
  }

  it("stores each column a ranking function feeds at Spark's type through refreshes, under every policy") {
    val src = "rts_runs"
    seed(src)
    val shapes = Seq(
      "rts_streak" -> s"SELECT a, b, seq, $streak AS grp FROM $src",
      "rts_next"   -> s"SELECT a, b, seq, RANK() OVER (PARTITION BY a ORDER BY seq) + 1 AS r1 FROM $src",
      "rts_episodes" -> (
        s"SELECT a, b, grp, COUNT(*) AS n, MIN(seq) AS first_seq FROM (SELECT a, b, seq, $streak AS grp FROM $src) " +
          "GROUP BY a, b, grp"
      ),
      "rts_keyed" -> (
        s"SELECT a, b, grp, seq, LAG(seq) OVER (PARTITION BY a, b, grp ORDER BY seq) AS prev FROM " +
          s"(SELECT a, b, seq, $streak AS grp FROM $src)"
      ),
      "rts_widened" -> s"SELECT a, b, seq, CAST($streak AS BIGINT) AS grp FROM $src"
    )
    val policies = Seq("AUTO" -> "a", "INCREMENTAL" -> "i", "INCREMENTAL STRICT" -> "s")
    val views    = for ((view, query) <- shapes; (policy, tag) <- policies) yield (s"${view}_$tag", policy, query)
    views.foreach { case (view, policy, query) => ddl(view, policy, query) }
    views.foreach { case (view, _, query) =>
      typedAsDefined(view, query)
      assertMvCorrect(view, query)
    }
    Seq(
      s"INSERT INTO $src VALUES ('x','p',3,15),('y','p',4,16),('y','q',9,17)",
      s"UPDATE $src SET seq = 5 WHERE a = 'x' AND b = 'p' AND seq = 1",
      s"DELETE FROM $src WHERE b = 'q'"
    ).foreach { change =>
      sql(change)
      views.foreach { case (view, _, query) =>
        withClue(s"$view after $change: ") {
          refresh(view)._1 shouldBe "incremental_executed"
          typedAsDefined(view, query)
          assertMvCorrect(view, query)
        }
      }
    }
  }

  it("rebuilds once a view an earlier build stored such a column for at BIGINT, and refuses STRICT until then") {
    val src = "rtr_runs"
    seed(src)
    // An output stored under another name keeps the view on a backing table, as such a view's type drift did.
    val query =
      s"SELECT a, b, grp, COUNT(*) AS n, MIN(seq) AS `first-seq` FROM (SELECT a, b, seq, $streak AS grp FROM $src) " +
        "GROUP BY a, b, grp"
    val views = Seq("rtr_auto" -> "AUTO", "rtr_incremental" -> "INCREMENTAL", "rtr_strict" -> "INCREMENTAL STRICT")
    views.foreach { case (view, policy) => ddl(view, policy, query) }
    sql(s"INSERT INTO $src VALUES ('x','p',3,15)")
    views.foreach { case (view, _) => refresh(view)._1 shouldBe "incremental_executed" }
    views.foreach { case (view, _) => storedByEarlierBuild(view) }

    sql(s"INSERT INTO $src VALUES ('y','p',4,16)")
    views.foreach { case (view, policy) =>
      withClue(s"$view: ") {
        if (policy == "INCREMENTAL STRICT") {
          val before  = (backingVersion(view), meta(view).lastVersion)
          val refused = intercept[AnalysisException](refresh(view))
          refused.getMessage should include(RecordedProjection.ErrorClass)
          refused.getMessage should include("stores `grp` as BIGINT where Spark gives INT")
          val remedy = s"REFRESH MATERIALIZED VIEW `$view` FULL"
          refused.getMessage should include(remedy)
          (backingVersion(view), meta(view).lastVersion) shouldBe before
          sql(remedy)
          meta(view).refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
        } else refresh(view) shouldBe ("full_refresh_executed" -> RecordedProjection.Reason)
        typedAsDefined(view, query)
        assertMvCorrect(view, query)
      }
    }
    sql(s"DELETE FROM $src WHERE seq = 2")
    views.foreach { case (view, _) =>
      withClue(s"$view after the rebuild: ") {
        refresh(view)._1 shouldBe "incremental_executed"
        typedAsDefined(view, query)
        assertMvCorrect(view, query)
      }
    }
  }
}
