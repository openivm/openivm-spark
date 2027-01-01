package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog

class AnyRowsLimitRecoverySpec extends AnyRowsLimitFixture("any-rows-limit-recovery") {
  it("adopts only the original committed CREATE sample and frontier after driver loss") {
    val src  = new Source("arr_lost_create_src")
    val view = "arr_lost_create_mv"
    src.append("(1,1,true),(2,2,true),(3,3,true),(4,4,true)")
    val cut  = src.version
    val body = s"${src.body(src.ref)} LIMIT 2"
    def run(query: String): Unit =
      sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
    val path     = new Path(MvCommandHelper.mvLocation(spark, TableIdentifier(view)))
    val fs       = path.getFileSystem(spark.sessionState.newHadoopConf())
    val saved    = new Path(path.getParent, view + "-saved")
    def snapshot = DeltaLog.forTable(spark, path).update()
    var identity = ""
    final class Lost extends RuntimeException
    CommandConcurrencyInjection.withAfterCreateDataWrite {
      identity = snapshot.metadata.id
      snapshot.version shouldBe 0L
      fs.rename(path, saved) shouldBe true
      throw new Lost
    } { intercept[Lost](run(body)) }
    stopSpark()
    fs.rename(saved, path) shouldBe true
    DeltaLog.clearCache()
    startSpark(extraSparkConf)
    spark.conf.set(gate, "true")
    val token  = snapshot.metadata.configuration(CreateCommitReceipt.TokenKey)
    val proof  = CreateRecoveryProof.stagedPath(spark, path.toString, token, snapshot.version)
    val hidden = new Path(saved.getParent, view + "-saved-proof")
    fs.rename(proof, hidden) shouldBe true
    try intercept[Exception](run(body))
    finally fs.rename(hidden, proof) shouldBe true
    intercept[Exception](run(s"SELECT v FROM ${src.ref} WHERE NOT live LIMIT 2"))
    snapshot.metadata.id shouldBe identity
    src.append("(5,5,true)")
    val original = spark.read.format("delta").option("versionAsOf", 0L).load(path.toString)
    src.withoutPayload { run(body) }
    snapshot.metadata.id shouldBe identity
    snapshot.version shouldBe 0L
    check(view, 2, src, cut)
    assertBag(spark.table(view).select("v"), original.select("v"))
    refreshMv(view)
    check(view, 2, src, src.version)
  }

  it("rebuilds an uncertified reserved LIMIT only from its original reservation") {
    val src  = new Source("arr_reserved_src")
    val view = "arr_reserved_mv"
    src.append("(1,1,true),(2,1,true)")
    def run(n: Int): Unit =
      sql(
        s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view REFRESH POLICY INCREMENTAL STRICT AS " +
          s"${src.body(src.skip)} LIMIT $n"
      ).collect()
    val path     = new Path(MvCommandHelper.mvLocation(spark, TableIdentifier(view)))
    val fs       = path.getFileSystem(spark.sessionState.newHadoopConf())
    val saved    = new Path(path.getParent, view + "-saved")
    def snapshot = DeltaLog.forTable(spark, path).update()
    final class Lost extends RuntimeException
    CommandConcurrencyInjection.withAfterCreateDataWrite {
      fs.rename(path, saved) shouldBe true
      throw new Lost
    } { intercept[Lost](run(4)) }
    stopSpark()
    fs.rename(saved, path) shouldBe true
    DeltaLog.clearCache()
    startSpark(extraSparkConf)
    spark.conf.set(gate, "true")
    val original = snapshot.metadata.id
    val token    = snapshot.metadata.configuration(CreateCommitReceipt.TokenKey)
    val staged   = CreateRecoveryProof.stagedPath(spark, path.toString, token, snapshot.version)
    fs.delete(staged, false) shouldBe true
    src.append("(3,3,true)")
    intercept[IllegalArgumentException](run(1)).getMessage should include("declaration or generation differs")
    snapshot.metadata.id shouldBe original
    run(4)
    snapshot.metadata.id should not be original
    check(view, 4, src, src.version)
  }

  for (point <- Seq("held", "candidate", "commit", "cascade", "full"))
    it(s"retries from the acknowledged bag after stopping at $point") {
      val src   = new Source(s"arr_${point}_src")
      val view  = s"arr_${point}_mv"
      val child = s"arr_${point}_counts"
      src.append("(1,1,true),(2,1,true)")
      create(view, s"${src.body(src.ref)} LIMIT 2")
      val counts = s"SELECT v, COUNT(*) AS n FROM $view GROUP BY v"
      create(child, counts)
      src.append("(3,3,true),(4,4,true),(5,5,true)")
      refreshMv(view)
      val base = mvDataVersion(view)
      val cut  = frontier(view)
      spark.sql(s"DELETE FROM ${src.ref} WHERE id <= 2")
      def run(): Unit = if (point == "full") sql(s"REFRESH MATERIALIZED VIEW $view FULL").collect() else refreshMv(view)
      final class Stop extends RuntimeException
      intercept[Stop] {
        point match {
          case "commit" | "full" => CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new Stop)(run())
          case "cascade"         => CommandConcurrencyInjection.withBeforeRefreshPublication(throw new Stop)(run())
          case _ =>
            CommandConcurrencyInjection.sampleStage.withValue(Some(label => if (label == point) throw new Stop))(run())
        }
      }
      frontier(view) shouldBe cut
      val staged = point == "held" || point == "candidate"
      val after  = mvDataVersion(view)
      after shouldBe (if (staged) base else base + 1L)
      if (staged) assertBag(spark.table(view).select("v"), backing(view, base))
      refreshMv(view)
      check(view, 2, src, src.version)
      mvDataVersion(view) shouldBe base + 1L
      if (!staged) assertBag(spark.table(view).select("v"), backing(view, after))
      refreshMv(child)
      assertMvCorrect(child, counts)
      refreshMv(view)
      mvDataVersion(view) shouldBe base + 1L
    }
}
