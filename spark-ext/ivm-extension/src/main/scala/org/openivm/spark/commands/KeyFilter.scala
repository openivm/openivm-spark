package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.expressions.{Expression, Literal}
import org.apache.spark.sql.catalyst.expressions.aggregate.BloomFilterAggregate
import org.apache.spark.sql.internal.SQLConf

/** The aggregate that builds a runtime filter over hashed keys.
  *
  * Each task caps the filter's sizes by the limits it sees: its session's, or Spark's defaults when its job carries no
  * SQL settings. Two stages of the aggregate that see different limits build filters of different sizes, which cannot
  * be merged. Sizes under both limits are the same in every task.
  *
  * A runtime whose filter is made of fixed blocks (Fabric's `BlockSplitBloomFilterImpl`) fails the same merge, in
  * any session, for a bit size that is not a whole number of blocks. The size asked for is a whole number of
  * [[BlockBits]], which any implementation takes.
  */
private[commands] object KeyFilter {

  /** The bits of one block of a split-block filter. */
  val BlockBits = 256L

  def aggregate(
      conf: SQLConf,
      hash: Expression,
      items: Option[Long] = None,
      bits: Option[Long] = None
  ): BloomFilterAggregate = {
    val maxItems = math.min(
      conf.getConf(SQLConf.RUNTIME_BLOOM_FILTER_MAX_NUM_ITEMS),
      SQLConf.RUNTIME_BLOOM_FILTER_MAX_NUM_ITEMS.defaultValue.get
    )
    val maxBits = math.min(
      conf.getConf(SQLConf.RUNTIME_BLOOM_FILTER_MAX_NUM_BITS),
      SQLConf.RUNTIME_BLOOM_FILTER_MAX_NUM_BITS.defaultValue.get
    )
    val wantedItems = items.getOrElse(conf.getConf(SQLConf.RUNTIME_BLOOM_FILTER_EXPECTED_NUM_ITEMS))
    val wantedBits  = bits.getOrElse(conf.getConf(SQLConf.RUNTIME_BLOOM_FILTER_NUM_BITS))
    // Up to whole blocks, and down to them where the limit is not one.
    val blocks = math.max(1L, math.min((wantedBits + BlockBits - 1L) / BlockBits, maxBits / BlockBits))
    new BloomFilterAggregate(
      hash,
      Literal(math.max(1L, math.min(wantedItems, maxItems))),
      Literal(if (maxBits < BlockBits) math.max(1L, math.min(wantedBits, maxBits)) else blocks * BlockBits)
    )
  }
}
