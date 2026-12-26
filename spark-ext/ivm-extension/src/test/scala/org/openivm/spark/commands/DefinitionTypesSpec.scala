package org.openivm.spark.commands

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.types.{DecimalType, LongType, StringType, StructField, StructType}
import org.openivm.spark.common.PublicOutputNames
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

class DefinitionTypesSpec extends AnyFunSpec with Matchers {

  private val published = StructType(Seq(StructField("g", StringType), StructField("m", DecimalType(16, 6))))

  private def stored(average: DecimalType) =
    StructType(
      Seq(
        StructField("g", StringType),
        StructField("m", average),
        StructField("openivm_sum_m", DecimalType(22, 2)),
        StructField("openivm_count_m", LongType)
      )
    )

  it("refuses a table that stores a public column narrower or wider than its definition gives it (#491)") {
    DefinitionTypes.requireStored("v", stored(DecimalType(16, 6)), published, PublicOutputNames(Nil))
    Seq(DecimalType(14, 6) -> "can't hold each of its values", DecimalType(18, 6) -> "can round or overflow").foreach {
      case (average, loss) =>
        val refused = intercept[AnalysisException](
          DefinitionTypes.requireStored("v", stored(average), published, PublicOutputNames(Nil))
        ).getMessage
        refused should include(DefinitionTypes.ErrorClass)
        refused should include(s"`m` as ${average.sql} where its definition gives DECIMAL(16,6)")
        refused should include(loss)
    }
  }
}
