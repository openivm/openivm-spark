package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.expressions.{AttributeReference, EqualNullSafe, EqualTo}
import org.apache.spark.sql.catalyst.plans.{ExistenceJoin, LeftOuter}
import org.apache.spark.sql.catalyst.plans.logical.{Distinct, Join, JoinHint, LocalRelation}
import org.apache.spark.sql.types.{DoubleType, StringType}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

class DistinctMembershipSpec extends AnyFunSpec with Matchers {
  private val x    = AttributeReference("x", StringType)()
  private val k    = AttributeReference("k", StringType, nullable = false)()
  private val join = Join(LocalRelation(x), Distinct(LocalRelation(k)), LeftOuter, Some(EqualTo(k, x)), JoinHint.NONE)

  it("preserves the outer key identity and nullability for reversed equality") {
    val result = NestedLeftJoinAffectedKeys.membershipJoin(join).get
    result.output shouldBe join.output
    result.output.last.nullable shouldBe true
    result.collect { case Join(_, _, ExistenceJoin(_), _, _) => 1 } should have size 1
    result.exists(_.isInstanceOf[Distinct]) shouldBe false
  }

  it("keeps joins with multiplicity, payload, null-safe equality or floating point representatives") {
    val y = AttributeReference("y", DoubleType)()
    val d = AttributeReference("d", DoubleType)()
    Seq(
      join.copy(right = LocalRelation(k)),
      join.copy(right = Distinct(LocalRelation(k, d))),
      join.copy(condition = Some(EqualNullSafe(x, k))),
      join.copy(left = LocalRelation(y), right = Distinct(LocalRelation(d)), condition = Some(EqualTo(y, d)))
    ).foreach { shape =>
      NestedLeftJoinAffectedKeys.membershipJoin(shape) shouldBe None
    }
  }
}
