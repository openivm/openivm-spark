package org.openivm.spark.commands

import java.nio.charset.StandardCharsets.UTF_8
import java.util.Base64

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.analysis.CTESubstitution
import org.apache.spark.sql.catalyst.expressions.{UnresolvedWindowExpression, WindowExpression}
import org.openivm.spark.common.{RefreshPolicy, RewriteLineage}

/** Authored call offsets and column identifiers are a recipe, never executable SQL taken from a target table. */
private[commands] final case class StrictWindowBinding(
    owner: String,
    authored: String,
    offsets: Set[Int],
    resultHash: String,
    recovery: Option[(String, String)] = None,
    orders: Seq[String] = Nil,
    groupedOrders: Seq[String] = Nil,
    columns: Map[Int, Seq[String]] = Map.empty
) {
  def value: String = {
    val base = Seq(owner, offsets.toSeq.sorted.mkString(","), resultHash).mkString(":")
    if (columns.isEmpty) base
    else
      base + ":" + columns.toSeq
        .sortBy(_._1)
        .map { case (at, names) =>
          (at.toString +: names.map(StrictWindowBinding.encode)).mkString(".")
        }
        .mkString(",")
  }
  def recoveryValue: String = s"$value:${StrictWindowBinding.encode(authored)}"
}

private[commands] object StrictWindowBinding {
  val Property = "_ivm_strict_window_order_v1"

  private def encode(text: String): String = Base64.getUrlEncoder.withoutPadding.encodeToString(text.getBytes(UTF_8))

  private def sameAuthored(left: String, right: String): Boolean =
    left == right || (!left.contains("${") && !right
      .contains("${") && MaterializedViewReplacement.sameQueryText(left, right))

  private def read(value: String, owner: String, authored: String): StrictWindowBinding = {
    val parts = value.split(":", -1)
    require((parts.length == 3 || parts.length == 4) && parts(0) == owner, "Invalid STRICT window binding")
    val offsets = if (parts(1).isEmpty) Set.empty[Int] else parts(1).split(",", -1).map(_.toInt).toSet
    val columns = parts
      .lift(3)
      .toSeq
      .flatMap(_.split(",", -1))
      .map { record =>
        val names = record.split("\\.", -1)
        require(names.length >= 2, "Invalid STRICT window fields")
        names.head.toInt -> names.tail.toVector.map(s => new String(Base64.getUrlDecoder.decode(s), UTF_8))
      }
      .toMap
    val binding = StrictWindowBinding(owner, authored, offsets, parts(2), columns = columns)
    require(
      binding.value == value && offsets.forall(i => i >= 0 && i < authored.length) &&
        (columns.isEmpty || columns.keySet == offsets) && columns.values.forall(s => s.distinct == s),
      "Invalid STRICT window binding"
    )
    binding
  }

  private def recovery(value: String, owner: String, submitted: String): Option[StrictWindowBinding] = {
    if (!value.startsWith(owner + ":")) None
    else {
      val at       = value.lastIndexOf(':')
      val authored = new String(Base64.getUrlDecoder.decode(value.substring(at + 1)), UTF_8)
      if (!sameAuthored(authored, submitted)) None
      else {
        val binding = read(value.substring(0, at), owner, authored)
        require(binding.recoveryValue == value, "Invalid STRICT window recovery binding")
        Some(binding)
      }
    }
  }

  def prepare(spark: SparkSession, cmd: CreateMaterializedViewCommand): CreateMaterializedViewCommand = {
    require(!cmd.properties.keys.exists(_.equalsIgnoreCase(Property)), s"Reserved CREATE property $Property")
    val submitted = cmd.originalQueryText
    if (
      !Incrementalization.checksDeterminism || cmd.refreshPolicy != RefreshPolicy.IncrementalStrict || cmd.windowOrder.nonEmpty ||
      (!submitted.toUpperCase(java.util.Locale.ROOT).contains("OVER") && !StrictGroupedOrder.mayContain(submitted)) ||
      CTESubstitution(cmd.query).collectWithSubqueries {
        case p if p.expressions.exists(_.exists {
              case _: WindowExpression | _: UnresolvedWindowExpression => true
              case e                                                   => StrictGroupedOrder.writtenPicker(e)
            }) =>
          true
      }.isEmpty
    ) return cmd

    import MvCommandHelper._
    val owner = RewriteLineage.sha256Utf8(DeltaInputPlan.mvKey(spark, cmd.name))
    val meta  = DeltaInputs.lifecycleRegistration(spark, cmd.name)
    def withSql(sql: String, binding: Option[StrictWindowBinding]): CreateMaterializedViewCommand =
      cmd.copy(
        query = if (sql == submitted) cmd.query else spark.sessionState.sqlParser.parsePlan(sql),
        originalQueryText = sql,
        windowOrder = binding,
        authoredQueryText = cmd.authoredQueryText.orElse(binding.map(_.authored).filter(_ != sql))
      )

    val saved = meta match {
      case Some(row) =>
        val authored = row.properties.getOrElse(MaterializedViewReplacement.AuthoredQueryKey, row.querySql)
        if (!sameAuthored(submitted, authored)) None
        else
          row.properties.get(Property) match {
            case None        => return withSql(authored, None)
            case Some(value) => Some(read(value, owner, authored))
          }
      case None =>
        // Either layout can contain another table. The stamp supplies only a validated column recipe in the
        // author's own query. Under lock the actual target generation and CREATE proof must still match.
        val hints = Seq(cmd.name, dataTableId(cmd.name)).flatMap { id =>
          val path = mvLocation(spark, id)
          for {
            (Some(tableId), props) <- deltaIdentityAt(spark, path).toSeq
            if props.get(CreateRecoveryWatermarksMarker).exists(Set("pending", "true"))
            value   <- props.get(Property).toSeq
            binding <- recovery(value, owner, submitted)
          } yield binding.copy(recovery = Some(path -> tableId))
        }
        require(hints.size <= 1, "Ambiguous STRICT window CREATE recovery")
        hints.headOption
    }
    val authored = saved.fold(submitted)(_.authored)
    val legacy   = saved.exists(b => b.offsets.nonEmpty && b.columns.isEmpty)
    val columns = saved
      .map { b =>
        if (!legacy) b.columns
        else
          // Public output aliases change querySql, not the stamped pre-mapping digest. Recover only names;
          // replay below must still reproduce the original digest.
          meta
            .map(m => StrictWindowOrder.legacyColumns(spark, authored, m.querySql, b.offsets))
            .getOrElse(Map.empty)
      }
      .getOrElse(Map.empty[Int, Seq[String]])
    val result =
      StrictWindowOrder.inspect(spark, authored, cmd.refreshPolicy, saved.map(_.offsets), columns, legacy = legacy)
    val sql     = result.sql
    val offsets = result.offsets
    val hash    = RewriteLineage.sha256Utf8(sql)
    saved.foreach { b =>
      require(offsets == b.offsets && hash == b.resultHash, "Cannot reproduce the original STRICT window order")
    }
    // An empty mask is a decision too: losing an upstream key must not introduce a new edit on replay.
    withSql(
      sql,
      Some(
        saved
          .getOrElse(StrictWindowBinding(owner, authored, offsets, hash, columns = result.columns))
          .copy(orders = result.orders, groupedOrders = result.groupedOrders)
      )
    )
  }
}
