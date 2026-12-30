package org.openivm.spark.commands

import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class GroupedLookupReplaySpec extends IvmParitySpecBase("grouped-lookup-replay") with CdfMode {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.shuffle.partitions"       -> "8",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  it("does not require two legal orders of summing a unique group to produce the same bits") {
    sql("CREATE TABLE glr_ordered (k STRING, tag INT, v DOUBLE) USING DELTA")
    sql("""INSERT INTO glr_ordered SELECT /*+ COALESCE(1) */ 'g',
          |IF(id=0,0,1),IF(id=0,1E16D,1D) FROM range(0,17,1,1)""".stripMargin)
    val query = """SELECT k,COUNT(DISTINCT tag) n,SUM(v) total,AVG(v) mean
                  |FROM glr_ordered GROUP BY k""".stripMargin
    val expected = spark.sql(query)
    val proof    = FloatingSums.derivation(expected.queryExecution.analyzed).get
    val expanded = StreamingDatasetAccess.ofRows(spark, proof.plan)
    val public   = expected.collect().head.getAs[Double]("total")
    val evidence = expanded
      .select("k", "total", "mean", proof.bounded.head.count, proof.bounded.head.magnitude)
      .collect()
      .head
      .getAs[Double]("total")
    withClue(s"public=$public, evidence=$evidence: ")(public should not equal evidence)
    sql(s"CREATE TABLE glr_held USING DELTA AS $query")
    val held = spark.table("glr_held")
    withClue("the exact CTAS of the definition must prove itself: ") {
      FloatingSums.differs(held, expanded, proof) shouldBe false
    }
    FloatingSums.differs(held.union(held), expanded, proof) shouldBe true
    FloatingSums.differs(held.limit(0), expanded, proof) shouldBe true
    FloatingSums.differs(held.selectExpr("k", "n", "total * 2 AS total", "mean"), expanded, proof) shouldBe true
  }

  it("replays three timings and an average through a four-key grouped lookup after maintenance") {
    sql("""CREATE TABLE glr_stage (run STRING,p STRING, cmd STRING, rev STRING, kind STRING,
          |thread STRING, stamp TIMESTAMP, started TIMESTAMP, finished TIMESTAMP,
          |elapsed DOUBLE, doing DOUBLE, preparing DOUBLE, flags INT) USING DELTA""".stripMargin)
    sql("CREATE TABLE glr_dim (p STRING, pk STRING) USING DELTA")
    sql("INSERT INTO glr_dim VALUES ('proj1','key1'),('proj2','key2')")
    def append(offset: Int): Unit =
      sql(s"""INSERT INTO glr_stage SELECT /*+ REPARTITION(7) */
             |concat('r',cast(floor(id / 31) % 23 AS STRING)),concat('proj',cast(1+(floor(id / 31)%23)%2 AS STRING)),
             |'build','1',cast(id%5 AS STRING),cast(id%11 AS STRING),
             |timestamp_seconds(id),timestamp_seconds(id-1),timestamp_seconds(id+1),
             |sqrt(id+2D)/7D,ln(id+2D)/3D,sqrt(id+3D)/11D,cast(id%3 AS INT)
             |FROM range($offset,${offset + 2900})""".stripMargin).collect()
    append(0)
    val cases = (0 until 12).map { i =>
      val predicate = if (i < 5) s"kind='$i'" else s"flags=${i - 5}"
      s"SUM(CASE WHEN $predicate THEN 1 ELSE 0 END) c$i"
    }
    val columns = (0 until 12).map(i => s"g.c$i").mkString(",")
    val query = s"""WITH src AS (SELECT * FROM glr_stage),
      |g AS (SELECT run,p,cmd,rev,MIN(stamp) stamp,COUNT(*) n,${cases.mkString(",")},
      | SUM(elapsed) elapsed,SUM(doing) doing,SUM(preparing) preparing,AVG(doing) mean,
      | COUNT(DISTINCT thread) threads,MIN(started) first_stamp,MAX(finished) last_stamp
      | FROM src GROUP BY run,p,cmd,rev),
      |d AS (SELECT pk,p FROM glr_dim)
      |SELECT md5(coalesce(g.run,'missing')) run_key,coalesce(d.pk,'-1') project_key,
      |cast(date_format(g.stamp,'yyyyMMdd') AS INT) date_key,g.run,g.cmd,g.rev,
      |g.n,$columns,g.elapsed,g.doing,g.preparing,g.mean,
      |unix_timestamp(g.last_stamp)-unix_timestamp(g.first_stamp) duration,g.threads,
      |CASE WHEN g.c11>0 THEN 1 ELSE 0 END failed,round(g.c5/nullif(g.n,0),4) score,
      |g.first_stamp,g.last_stamp,g.stamp FROM g LEFT JOIN d ON g.p=d.p""".stripMargin
    val target = "glr_fact"
    sql(s"CREATE MATERIALIZED VIEW $target REFRESH POLICY INCREMENTAL STRICT AS $query")
    val meta     = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(target)).get
    val analyzed = spark.sql(meta.querySql).queryExecution.analyzed
    val proof    = FloatingSums.derivation(analyzed).getOrElse(fail(analyzed.treeString))
    proof.bounded.map(_.column.name).toSet shouldBe Set("elapsed", "doing", "preparing", "mean")
    val replay = StreamingDatasetAccess.ofRows(spark, proof.plan)
    val keys   = proof.keys.map(a => replay.col(a.name))
    replay.groupBy(keys: _*).count().where("count <> 1").count() shouldBe 0L
    sql(s"VACUUM delta.`${meta.location}` RETAIN 168 HOURS").collect()
    sql("VACUUM glr_stage RETAIN 168 HOURS").collect()
    sql("VACUUM glr_dim RETAIN 168 HOURS").collect()
    ExactTextCdf.forgetProofsForTesting()
    refreshMv(target)
    append(3000)
    refreshMv(target)
  }
}
