package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.{Alias, Literal, XxHash64}
import org.apache.spark.sql.catalyst.expressions.aggregate.BloomFilterAggregate
import org.apache.spark.sql.catalyst.plans.logical.Aggregate
import org.apache.spark.sql.openivm.{SparkSessionAccess, StreamingDatasetAccess}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Rows the engine reads from a plan's RDD are computed under the session's SQL settings in every stage. */
class SessionSettingsInStagesSpec extends IvmParitySpecBase("session-settings-in-stages") with CdfMode {

  private val limit    = "spark.sql.optimizer.runtime.bloomFilter.maxNumBits"
  private val adaptive = "spark.sql.adaptive.enabled"

  // A filter whose partial and final aggregation run in two stages, and whose size its tasks cap by `limit`.
  private def filter: DataFrame = {
    val keys  = spark.range(0, 5000, 1, 4).selectExpr("id AS k").queryExecution.analyzed
    val bloom = new BloomFilterAggregate(new XxHash64(keys.output), Literal(5000L), Literal(65536L))
    StreamingDatasetAccess.ofRows(spark, Aggregate(Nil, Seq(Alias(bloom.toAggregateExpression(), "f")()), keys))
  }

  private def under(settings: (String, String)*)(body: => Unit): Unit = {
    val saved = settings.map { case (key, _) => key -> spark.conf.getOption(key) }
    settings.foreach { case (key, value) => spark.conf.set(key, value) }
    try body
    finally saved.foreach { case (key, value) => value.fold(spark.conf.unset(key))(spark.conf.set(key, _)) }
  }

  it("builds a key filter of one size in stages that see different size limits") {
    under(limit -> "1024", adaptive -> "true") {
      val keys  = spark.range(0, 5000, 1, 4).selectExpr("id AS k").queryExecution.analyzed
      val bloom = KeyFilter.aggregate(spark.sessionState.conf, new XxHash64(keys.output), Some(5000L), Some(65536L))
      val built = Aggregate(Nil, Seq(Alias(bloom.toAggregateExpression(), "f")()), keys)
      // Read outside a SQL execution, the first stage sees Spark's default limit and the last one the session's.
      StreamingDatasetAccess.ofRows(spark, built).queryExecution.toRdd.map(_.copy()).collect().length shouldBe 1
    }
  }

  it("asks for a key filter of whole blocks, which a split-block filter needs to merge") {
    def bits(wanted: Long): Long =
      KeyFilter
        .aggregate(spark.sessionState.conf, new XxHash64(Seq(Literal(1L))), Some(3000000L), Some(wanted))
        .numBitsExpression
        .eval()
        .asInstanceOf[Number]
        .longValue
    bits(21897846L) shouldBe 21897984L
    bits(21897984L) shouldBe 21897984L
    bits(1L) shouldBe KeyFilter.BlockBits
    // A limit that is not a whole number of blocks is rounded down to them, and one under a block is kept.
    under(limit -> "1000")(bits(21897846L) shouldBe 768L)
    under(limit -> "100")(bits(21897846L) shouldBe 100L)
  }

  Seq("true", "false").foreach { aqe =>
    it(s"merges a filter's two stages under a session that changes its size limit (adaptive $aqe)") {
      under(limit -> "1024", adaptive -> aqe) {
        SparkSessionAccess
          .withSessionSettings(spark)(filter.queryExecution.toRdd.map(_.copy()).collect())
          .length shouldBe 1
      }
    }
  }

  it("runs the stages adaptive execution starts for kept rows under the session's size limit") {
    under(limit -> "1024", adaptive -> "true") {
      SparkSessionAccess.internalRows(filter).map(_.copy()).collect().length shouldBe 1
    }
  }
}
