package org.openivm.spark.optimizer

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{
  Add,
  Alias,
  And,
  Ascii,
  Attribute,
  AttributeSet,
  BitwiseGet,
  Cast,
  Coalesce,
  EqualNullSafe,
  EqualTo,
  Expression,
  ExpressionSet,
  In,
  InSet,
  IntegralDivide,
  Literal,
  NamedExpression,
  Not,
  Pmod,
  PredicateHelper,
  Remainder,
  Substring,
  XxHash64
}
import org.apache.spark.sql.catalyst.plans.{Cross, ExistenceJoin, Inner, LeftAnti, LeftOuter, LeftSemi, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, Join, LogicalPlan, Project, UnaryNode, Union}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.JOIN
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.types.{
  ArrayType,
  BinaryType,
  BooleanType,
  ByteType,
  DataType,
  DateType,
  DecimalType,
  IntegerType,
  LongType,
  ShortType,
  StringType,
  StructType,
  TimestampNTZType,
  TimestampType
}
import org.openivm.spark.common.FeatureGate

import scala.collection.mutable

/** A slice write tests each key column by its hash (#810). Catalyst pushes such a test onto the join input that holds
  * the column, but only constraint propagation, which bounded write planning turns off, carries it across an equality
  * of the join to the column of the other input: that input then computes every key. This carries a key test across an
  * equality of two columns of one type whose equal values are the same bytes, onto an input whose rows failing it
  * could only have matched rows that fail it too, which the test already removed: either input of an inner join, the
  * optional input of an outer, semi, anti or existence join. The other input can hold values no row of the first holds,
  * so only a test that cannot fail moves: the hash of the bare column against literals, as a slice write writes it. A
  * cast inside the hash or any expression around it stays on the rows it was written for. A test reaches an input at
  * most once, so this reaches a fixed point. With constraint propagation on, Spark carries the tests itself.
  */
final class KeyTestTransfer(session: SparkSession) extends Rule[LogicalPlan] with PredicateHelper {
  import KeyTestTransfer._

  override def apply(plan: LogicalPlan): LogicalPlan =
    if (
      !FeatureGate.enabled(session) || session.sessionState.conf.constraintPropagationEnabled || plan.isStreaming ||
      !plan.containsPattern(JOIN)
    ) plan
    else {
      val known = new java.util.IdentityHashMap[LogicalPlan, Seq[Expression]]()
      def tests(node: LogicalPlan): Seq[Expression] =
        Option(known.get(node)).getOrElse {
          val derived = derive(node, tests)
          known.put(node, derived)
          derived
        }
      plan.transformUpWithPruning(_.containsPattern(JOIN)) { case j @ Join(left, right, joinType, Some(condition), _) =>
        val equal = splitConjunctivePredicates(condition)
          .flatMap {
            case EqualTo(a: Attribute, b: Attribute)       => Some(a -> b)
            case EqualNullSafe(a: Attribute, b: Attribute) => Some(a -> b)
            case _                                         => None
          }
          .flatMap { case (a, b) =>
            if (left.outputSet.contains(a) && right.outputSet.contains(b)) Some(a -> b)
            else if (left.outputSet.contains(b) && right.outputSet.contains(a)) Some(b -> a)
            else None
          }
          .filter { case (a, b) => sameBytes(a, b) }
        val intoRight = joinType match {
          case Inner | Cross | LeftOuter | LeftSemi | LeftAnti | ExistenceJoin(_) => copies(tests(left), equal, right)
          case _                                                                  => Nil
        }
        val intoLeft = joinType match {
          case Inner | Cross | RightOuter => copies(tests(right), equal.map(_.swap), left)
          case _                          => Nil
        }
        if (intoLeft.isEmpty && intoRight.isEmpty) j
        else j.copy(left = filtered(left, intoLeft), right = filtered(right, intoRight))
      }
    }

  // The tests `found` holds for, renamed across `equal` to the columns of `into`, where no test of their hashes is yet.
  private def copies(found: Seq[Expression], equal: Seq[(Attribute, Attribute)], into: LogicalPlan): Seq[Expression] =
    if (found.isEmpty || equal.isEmpty) Nil
    else {
      val present = mutable.Set.empty[Any]
      into.foreach {
        case Filter(condition, _) => splitConjunctivePredicates(condition).flatMap(payload).foreach(present += _)
        case _                    => ()
      }
      for {
        test       <- found
        (from, to) <- equal
        if test.references.contains(from)
        copy = test.transform { case a: Attribute if a.semanticEquals(from) => to }
        hashes <- payload(copy)
        if present.add(hashes)
      } yield copy
    }

  private def filtered(plan: LogicalPlan, tests: Seq[Expression]): LogicalPlan =
    if (tests.isEmpty) plan else Filter(tests.reduce(And), plan)
}

private[optimizer] object KeyTestTransfer extends PredicateHelper {

  /** Whether `e` tests one column by its hash, as a slice write tests each of its key columns. */
  def isKeyTest(e: Expression): Boolean = payload(e).isDefined

  /** The hashes a key test holds, its literal set or its map of bits, and whether it rejects them. Spark tests a set of
    * one hash by equality, and drops the coalesce of a test that cannot be NULL.
    */
  def payload(e: Expression): Option[Any] = e match {
    case Not(Coalesce(Seq(test, Literal(false, BooleanType)))) => hashes(test).map(true -> _)
    case Not(test)                                             => hashes(test).map(true -> _)
    case test                                                  => hashes(test).map(false -> _)
  }

  private def hashes(e: Expression): Option[Any] = e match {
    case In(Hashed(_), list) if list.nonEmpty && list.forall(_.isInstanceOf[Literal]) =>
      Some(list.map(_.asInstanceOf[Literal].value).toSet)
    case InSet(Hashed(_), set)             => Some(set)
    case EqualTo(Hashed(_), hash: Literal) => Some(Set(hash.value))
    case EqualTo(hash: Literal, Hashed(_)) => Some(Set(hash.value))
    case Bits(bytes)                       => Some(bytes.toSeq)
    case _                                 => None
  }

  // The hash of a column as it is.
  private object Hashed {
    def unapply(e: Expression): Option[Attribute] = e match {
      case XxHash64(Seq(a: Attribute), _) => Some(a)
      case _                              => None
    }
  }

  /** The map of bits a slice write tests more hashes than a literal list holds by: bit `slot % 7` of byte `slot DIV 7`
    * of the map, where `slot` is the column's hash modulo the map's seven bits per byte. Then the slot fits an INT, the
    * byte the map and the bit the word, so the test evaluates without error for every value of the column.
    */
  private object Bits {
    def unapply(e: Expression): Option[Array[Byte]] = e match {
      case EqualTo(Widened(get: BitwiseGet), Whole(1)) =>
        (get.left, get.right) match {
          case (Ascii(Text(Substring(Literal(bytes: Array[Byte], BinaryType), Offset(a, m), Whole(1)))), Bit(b, n))
              if a.semanticEquals(b) && m == n && m == 7L * bytes.length =>
            Some(bytes)
          case _ => None
        }
      case _ => None
    }
  }

  // The one-based byte `slot DIV 7` of the map.
  private object Offset {
    def unapply(e: Expression): Option[(Attribute, Long)] = e match {
      case add: Add =>
        (add.left, add.right) match {
          case (AsInt(byte: IntegralDivide), Whole(1)) =>
            (byte.left, byte.right) match {
              case (Widened(Slot(a, m)), Whole(7)) => Some(a -> m)
              case _                               => None
            }
          case _ => None
        }
      case _ => None
    }
  }

  // The bit `slot % 7` of the byte.
  private object Bit {
    def unapply(e: Expression): Option[(Attribute, Long)] = e match {
      case bit: Remainder =>
        (bit.left, bit.right) match {
          case (Widened(Slot(a, m)), Whole(7)) => Some(a -> m)
          case _                               => None
        }
      case _ => None
    }
  }

  // The hash of a column modulo a positive INT, which fits an INT.
  private object Slot {
    def unapply(e: Expression): Option[(Attribute, Long)] = e match {
      case AsInt(slot: Pmod) =>
        (slot.left, slot.right) match {
          case (Hashed(a), Whole(m)) if m > 0 && m <= Int.MaxValue => Some(a -> m)
          case _                                                   => None
        }
      case _ => None
    }
  }

  private object AsInt {
    def unapply(e: Expression): Option[Expression] = e match {
      case c: Cast if c.dataType == IntegerType => Some(c.child)
      case _                                    => None
    }
  }

  private object Text {
    def unapply(e: Expression): Option[Expression] = e match {
      case c: Cast if c.dataType.isInstanceOf[StringType] && c.child.dataType == BinaryType => Some(c.child)
      case _                                                                                => None
    }
  }

  // An integral value without the casts that only widen it, which cannot fail.
  private object Widened {
    private val integral          = Seq[DataType](ByteType, ShortType, IntegerType, LongType)
    private def rank(t: DataType) = integral.indexOf(t)
    def unapply(e: Expression): Some[Expression] = e match {
      case c: Cast if rank(c.child.dataType) >= 0 && rank(c.child.dataType) <= rank(c.dataType) => unapply(c.child)
      case _                                                                                    => Some(e)
    }
  }

  private object Whole {
    def unapply(e: Expression): Option[Long] = e match {
      case Literal(v: Byte, ByteType)   => Some(v.toLong)
      case Literal(v: Short, ShortType) => Some(v.toLong)
      case Literal(v: Int, IntegerType) => Some(v.toLong)
      case Literal(v: Long, LongType)   => Some(v)
      case _                            => None
    }
  }

  /** The key tests every row of `plan` passes, over its output. */
  def derive(plan: LogicalPlan, tests: LogicalPlan => Seq[Expression]): Seq[Expression] =
    ExpressionSet(plan match {
      case Filter(condition, child) => splitConjunctivePredicates(condition).filter(isKeyTest) ++ tests(child)
      case Project(list, child)     => through(list, tests(child), plan.outputSet)
      case a: Aggregate             => through(a.aggregateExpressions, tests(a.child), plan.outputSet)
      case j: Join =>
        j.joinType match {
          case Inner | Cross                                      => tests(j.left) ++ tests(j.right)
          case LeftOuter | LeftSemi | LeftAnti | ExistenceJoin(_) => tests(j.left)
          case RightOuter                                         => tests(j.right)
          case _                                                  => Nil
        }
      case u: Union if u.children.nonEmpty =>
        val first = u.children.head
        tests(first).flatMap { test =>
          val i = first.output.indexWhere(a => test.references.contains(a))
          val everywhere = i >= 0 && u.children.tail.forall { c =>
            val expected = rename(test, first.output(i), c.output(i))
            tests(c).exists(_.semanticEquals(expected))
          }
          if (everywhere) Some(rename(test, first.output(i), u.output(i))) else None
        }
      case u: UnaryNode => tests(u.child).filter(_.references.subsetOf(u.outputSet))
      case _            => Nil
    }).toSeq

  // A test of a column a projection or grouping keeps, under each name it keeps it by.
  private def through(list: Seq[NamedExpression], found: Seq[Expression], output: AttributeSet): Seq[Expression] = {
    val aliases = list.collect { case a: Alias if !a.child.foldable && a.child.references.nonEmpty => a }
    found.flatMap { test =>
      val renamed = aliases
        .map(a => test.transformUp { case e if e.semanticEquals(a.child) => a.toAttribute })
        .filterNot(_.fastEquals(test))
      (test +: renamed).filter(t => t.references.subsetOf(output) && isKeyTest(t))
    }
  }

  private def rename(test: Expression, from: Attribute, to: Attribute): Expression =
    test.transform { case a: Attribute if a.semanticEquals(from) => to }

  /** Whether equal values of `a` and `b` are the same bytes, so any test of one holds for the other. */
  def sameBytes(a: Attribute, b: Attribute): Boolean =
    sameType(a.dataType, b.dataType) && exact(a.dataType) &&
      CharVarcharUtils.getRawType(a.metadata).isEmpty && CharVarcharUtils.getRawType(b.metadata).isEmpty

  // Floating-point zeros and NaNs, collations and maps compare equal in other bytes.
  private def exact(dataType: DataType): Boolean = dataType match {
    case StringType | BinaryType | BooleanType | ByteType | ShortType | IntegerType | LongType | DateType |
        TimestampType | TimestampNTZType =>
      true
    case _: DecimalType     => true
    case struct: StructType => struct.fields.forall(f => exact(f.dataType))
    case array: ArrayType   => exact(array.elementType)
    case _                  => false
  }

  private def sameType(a: DataType, b: DataType): Boolean = (a, b) match {
    case (x: StructType, y: StructType) =>
      x.length == y.length && x.fields.zip(y.fields).forall { case (f, g) => sameType(f.dataType, g.dataType) }
    case (x: ArrayType, y: ArrayType) => sameType(x.elementType, y.elementType)
    case _                            => a == b
  }
}
