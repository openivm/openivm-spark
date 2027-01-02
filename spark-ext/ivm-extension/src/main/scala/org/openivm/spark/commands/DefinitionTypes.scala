package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.expressions.Cast
import org.apache.spark.sql.types.{DataType, StructType}
import org.openivm.spark.common.PublicOutputNames

/** The column types a view takes from its definition once its sources' types change (#476, #491).
  *
  * A rebuild that adopts its sources' new types records the projection a CREATE of its definition over the sources'
  * current columns records, keeps the view's public columns, their names and order, and publishes each at the type that
  * CREATE gives it, a column the view derives from hidden ones, such as an exact DECIMAL `AVG`, included. A backing
  * table's public view casts a column the table stores at another type, as CREATE's does. A view's own table has no
  * such view, so it must store each column at exactly that type: a narrower one computes a value of the definition's
  * type as NULL, and a wider one stores values the definition rounds or can't hold. A rebuild that can't store or
  * publish what a CREATE would refuses before it writes, and the view keeps its rows and types.
  */
private[commands] object DefinitionTypes {

  /** The error class of a refresh that refuses to store or publish a column at another type than its definition's. */
  val ErrorClass = "MATERIALIZED_VIEW_COLUMN_TYPE_CHANGE_REFUSED"

  def reordered(spark: SparkSession, computed: StructType, stored: StructType): Option[StructType] = {
    val resolver = spark.sessionState.conf.resolver
    val matches = computed.fields.map { output =>
      stored.fields.filter(field => resolver(output.name, field.name)) match {
        case Array(field) if DataType.equalsIgnoreNullability(output.dataType, field.dataType) => Some(field)
        case _                                                                                 => None
      }
    }
    val ordered = matches.flatten
    if (
      ordered.length == computed.length && ordered.length == stored.length && ordered.distinct.length == stored.length &&
      ordered.map(_.name).toSeq != stored.fieldNames.toSeq
    ) Some(StructType(ordered))
    else None
  }

  /** `public`, the public columns of `view`, each at the type its definition `querySql`, analyzed over the sources'
    * current columns, gives the column at its position. The stored definition uses `names`' physical output names.
    */
  def published(
      spark: SparkSession,
      view: String,
      querySql: String,
      public: StructType,
      names: PublicOutputNames
  ): StructType = {
    val defined = spark.sql(querySql).schema
    val matches = defined.length == public.length &&
      defined.fields.zip(public.fields).forall { case (output, column) =>
        output.name.equalsIgnoreCase(names.physical(column.name))
      }
    if (!matches)
      throw refusal(view, s"its definition outputs ${listed(defined)} where the view has ${listed(public)}")
    StructType(public.fields.zip(defined.fields).map { case (column, output) =>
      column.copy(dataType = output.dataType)
    })
  }

  /** Refuses `stored`, the columns a rebuild of `view`'s own table writes, when it holds a column of `published` at
    * another type than `published` gives it.
    */
  def requireStored(view: String, stored: StructType, published: StructType, names: PublicOutputNames): Unit =
    published.fields.foreach { column =>
      val physical = names.physical(column.name)
      stored.fields.filter(_.name.equalsIgnoreCase(physical)) match {
        case Array(held) if DataType.equalsIgnoreNullability(held.dataType, column.dataType) => ()
        case Array(held) =>
          val loss =
            if (Cast.canUpCast(column.dataType, held.dataType)) "which a cast to it can round or overflow"
            else "which can't hold each of its values"
          throw refusal(
            view,
            s"its table would store `${column.name}` as ${held.dataType.sql} where its definition gives " +
              s"${column.dataType.sql}, $loss"
          )
        case _ => throw refusal(view, s"its table holds no single column `$physical` for `${column.name}`")
      }
    }

  private def listed(schema: StructType): String =
    schema.fields.map(field => s"`${field.name}` ${field.dataType.sql}").mkString("(", ", ", ")")

  /** The refusal of a refresh that can't rebuild `view` in place as a CREATE of its definition would, for `why`. */
  def refusal(view: String, why: String): AnalysisException =
    new AnalysisException(
      "_LEGACY_ERROR_TEMP_2273",
      Map(
        "message" -> (s"$ErrorClass: A refresh refuses to rebuild $view with its sources' current column types: $why. " +
          s"DROP MATERIALIZED VIEW $view and CREATE it again. With readers, review the dependent list before CASCADE: " +
          "it discards retained-only history. The view keeps its " +
          "rows and types.")
      )
    )
}
