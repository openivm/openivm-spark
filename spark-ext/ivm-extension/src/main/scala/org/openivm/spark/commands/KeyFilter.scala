package org.openivm.spark.commands

import org.apache.spark.broadcast.Broadcast
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Alias, Expression, Not, XxHash64}
import org.apache.spark.sql.catalyst.expressions.codegen.CodegenFallback
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Deduplicate,
  Distinct,
  Filter,
  LogicalPlan,
  Project,
  SetOperation,
  Window
}
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{
  ArrayType,
  BinaryType,
  BooleanType,
  ByteType,
  DataType,
  DateType,
  DecimalType,
  DoubleType,
  FloatType,
  IntegerType,
  LongType,
  MapType,
  ShortType,
  StringType,
  StructType,
  TimestampNTZType,
  TimestampType
}
import org.apache.spark.util.sketch.BloomFilter

/** The hash of a key as [[KeyFilter]] tests it. It is OpenIVM's own expression, so no native engine runs any part of it:
  * the hashes the filter holds and the hashes it tests come from the same code.
  */
private[commands] final case class KeyHash(children: Seq[Expression]) extends Expression with CodegenFallback {
  @transient private lazy val hash           = new XxHash64(children)
  override def nullable: Boolean             = false
  override def dataType: DataType            = LongType
  override def eval(input: InternalRow): Any = hash.eval(input)
  override def prettyName: String            = "openivm_key_hash"
  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): KeyHash =
    copy(children = newChildren)
}

/** Whether a row's key can be one of the keys whose [[KeyHash]] `bloom` holds. It never rejects one of them. */
private[commands] final case class KeyFilter(bloom: Broadcast[BloomFilter], children: Seq[Expression])
    extends Expression
    with CodegenFallback {
  @transient private lazy val hash   = new XxHash64(children)
  @transient private lazy val filter = bloom.value
  override def nullable: Boolean     = false
  override def dataType: DataType    = BooleanType
  override def eval(input: InternalRow): Any =
    filter.mightContainLong(hash.eval(input).asInstanceOf[Long])
  override def prettyName: String = "openivm_key_filter"
  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): KeyFilter =
    copy(children = newChildren)
}

/** True for each key `bloom` holds, and a failure of the query for any other. A join reads its keys through this, so a
  * [[KeyFilter]] of the same keys keeps the rows of every key the join reads, even keys computed again after a lost
  * cached block: keys that differ from those the filter was built from stop the query instead of losing their rows.
  */
private[commands] final case class KeyHeld(bloom: Broadcast[BloomFilter], children: Seq[Expression])
    extends Expression
    with CodegenFallback {
  @transient private lazy val hash   = new XxHash64(children)
  @transient private lazy val filter = bloom.value
  // Never a constraint Catalyst could copy onto the other input of the join, where it would fail on rows it filters.
  override lazy val deterministic: Boolean = false
  override def nullable: Boolean           = false
  override def dataType: DataType          = BooleanType
  override def eval(input: InternalRow): Any =
    if (filter.mightContainLong(hash.eval(input).asInstanceOf[Long])) true
    else throw new IllegalStateException("A repair joins a key its key filter does not hold")
  override def prettyName: String = "openivm_key_held"
  override protected def withNewChildrenInternal(newChildren: IndexedSeq[Expression]): KeyHeld =
    copy(children = newChildren)
}

private[commands] object KeyFilter {
  type Held = Broadcast[BloomFilter]

  /** The keys a key filter holds at most, at about a byte each. */
  val MaxKeys = 4000000L

  /** The keys a key filter is sized for at least, so that the filter of a few keys passes almost no other key. */
  private val MinSizedKeys = 1000000L

  /** Whether a filter of `key` can test `probe`: the same type at any nullability, one whose equal values hash equally,
    * and no CHAR or VARCHAR column, which Spark pads before it compares, so equal values can differ in bytes.
    */
  def matches(probe: Expression, key: Expression): Boolean =
    sameType(probe.dataType, key.dataType) && hashable(key.dataType) && unpadded(probe) && unpadded(key)

  private def unpadded(e: Expression): Boolean =
    e.references.forall(a => CharVarcharUtils.getRawType(a.metadata).isEmpty)

  /** Whether equal keys of `dataType` always hash equally. Signed zeros and NaN payloads compare equal with different
    * bits, and a collated string can equal another with different bytes.
    */
  def hashable(dataType: DataType): Boolean = dataType match {
    case StringType | BinaryType | BooleanType | ByteType | ShortType | IntegerType | LongType | DateType |
        TimestampType | TimestampNTZType =>
      true
    case _: DecimalType     => true
    case struct: StructType => struct.fields.forall(f => hashable(f.dataType))
    case array: ArrayType   => hashable(array.elementType)
    case _                  => false
  }

  /** Whether keys of types `a` and `b` that compare equal hash equally: the same types at any nullability. */
  def sameType(a: DataType, b: DataType): Boolean = (a, b) match {
    case (x: StructType, y: StructType) =>
      x.length == y.length && x.fields.zip(y.fields).forall { case (f, g) => sameType(f.dataType, g.dataType) }
    case (x: ArrayType, y: ArrayType) => sameType(x.elementType, y.elementType)
    case _                            => a == b
  }

  /** Whether Spark compares values of `dataType` by something other than their bytes: it normalizes floating-point zeros
    * and NaNs, compares a collated string by its collation and sorts a map's entries.
    */
  private def normalized(dataType: DataType): Boolean = dataType match {
    case FloatType | DoubleType => true
    case string: StringType     => string != StringType
    case _: MapType             => true
    case struct: StructType     => struct.fields.exists(f => normalized(f.dataType))
    case array: ArrayType       => normalized(array.elementType)
    case _                      => false
  }

  /** Whether a filter of keys can move below every group, window partition and set operation of `plan`. One that
    * normalizes its values returns one value for rows whose values differ, so a key derived above it need not be the key
    * of each row below it, and a filter there would drop rows of a kept group.
    */
  def keepsValues(plan: LogicalPlan): Boolean = !plan.exists {
    case a: Aggregate    => a.groupingExpressions.exists(e => normalized(e.dataType))
    case w: Window       => w.partitionSpec.exists(e => normalized(e.dataType))
    case d: Distinct     => d.output.exists(a => normalized(a.dataType))
    case d: Deduplicate  => d.keys.exists(a => normalized(a.dataType))
    case s: SetOperation => s.output.exists(a => normalized(a.dataType))
    case _               => false
  }

  /** Records in the refresh profile that `site` leaves its input unfiltered, and why. */
  def skipped(site: String, reason: String): Unit =
    RefreshProfile.appendActiveStep("key_filter", s"site=$site;used=false;reason=$reason")

  /** A Bloom filter of the `count` keys that `columns` of `keys` hold, at 1% false positives or fewer. It is tested
    * against every one of those keys before any row is, and a filter that rejects one fails the refresh: it would drop
    * that key's rows. The refresh profile records it for `site`.
    */
  def of(spark: SparkSession, keys: LogicalPlan, columns: Seq[Expression], count: Long, site: String): Held = {
    val start  = System.nanoTime()
    val bloom  = BloomFilter.create(math.max(count, MinSizedKeys), 0.01)
    val hashes = Project(Seq(Alias(KeyHash(columns), "openivm_key_hash")()), keys)
    StreamingDatasetAccess.ofRows(spark, hashes).queryExecution.toRdd.map(_.getLong(0)).collect().foreach(bloom.putLong)
    val held     = spark.sparkContext.broadcast(bloom)
    val rejected = StreamingDatasetAccess.ofRows(spark, Filter(Not(KeyFilter(held, columns)), keys)).limit(1).collect()
    if (rejected.nonEmpty) throw new IllegalStateException("The key filter of a repair rejects one of its keys")
    RefreshProfile.appendActiveStep(
      "key_filter",
      s"site=$site;used=true;keys=$count;bytes=${bloom.bitSize() / 8}",
      (System.nanoTime() - start) / 1000000L
    )
    held
  }
}
