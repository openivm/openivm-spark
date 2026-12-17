package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  AttributeMap,
  AttributeReference,
  CaseWhen,
  CreateArray,
  CreateNamedStruct,
  Explode,
  Expression,
  GetStructField,
  IsNotNull,
  KnownNotNull,
  Literal
}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{
  Filter,
  Generate,
  LeafNode,
  LogicalPlan,
  Project,
  SubqueryAlias,
  Union,
  View
}
import org.apache.spark.sql.catalyst.expressions.{
  And,
  Cast,
  EqualNullSafe,
  EqualTo,
  GreaterThan,
  GreaterThanOrEqual,
  IsNull,
  LessThan,
  LessThanOrEqual,
  Or,
  ReplicateRows
}
import org.apache.spark.sql.delta.commands.cdc.CDCReader
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{
  BooleanType,
  ByteType,
  DataType,
  IntegerType,
  LongType,
  Metadata,
  ShortType,
  StringType
}

import scala.util.control.NonFatal

private[commands] object SharedProjectionUnion {

  /** Keep the emitted program's schema and bag apply. Only replace repeated
    * branch scans and their source-side consolidation with signed output rows.
    */
  def fromSignedInput(compiled: DataFrame, original: LogicalPlan, source: String): Option[DataFrame] = try {
    val weight = "openivm_multiplicity"
    val fields = compiled.schema.fields.toSeq
    if (
      !fields.lastOption.exists(f => f.name == weight && f.dataType == IntegerType) ||
      !fields.dropRight(1).forall(f => CdfNetChangeGrouping.lossless(f.dataType))
    ) return None
    val input = InlineCTE(alwaysInline = true)(original)
    compact(input)
      .flatMap(
        AppendOnlyProjection.signedProjection(compiled.sparkSession, _, Seq(source), requireLosslessInput = true)
      )
      .filter { shared =>
        shared.columns.lastOption.contains(weight) &&
        shared.schema.fields.toSeq.dropRight(1).map(f => f.name -> f.dataType) ==
          fields.dropRight(1).map(f => f.name -> f.dataType)
      }
      .map(_.withColumn(weight, col(weight).cast(IntegerType)))
  } catch { case NonFatal(_) => None }

  /** Repair reads are already bound to their source snapshot. Keep the
    * key lookup and the two-sided write intact, but scan shared inputs once.
    */
  def shareReads(rows: DataFrame): Option[DataFrame] = try {
    val plan = rows.queryExecution.analyzed
    if (!plan.deterministic || !plan.output.forall(a => CdfNetChangeGrouping.lossless(a.dataType))) None
    else compact(plan).map(StreamingDatasetAccess.ofRows(rows.sparkSession, _)).filter(_.schema == rows.schema)
  } catch { case NonFatal(_) => None }

  /** Share only literal copies of an arm backed by the same already-bound native CDF relation. */
  def shareCheckedCdfCopies(rows: DataFrame, checkedInputs: Seq[DataFrame]): Option[DataFrame] = try {
    def safe(expression: Expression): Boolean = expression match {
      case _: Attribute => true
      case literal: Literal =>
        literal.value == null || (literal.dataType match {
          case BooleanType | ByteType | ShortType | IntegerType | LongType | StringType => true
          case _                                                                        => false
        })
      case cast: Cast =>
        cast.child.isInstanceOf[Literal] && cast.child.dataType == IntegerType && cast.dataType == LongType
      case _: Alias | _: And | _: Or | _: EqualTo | _: EqualNullSafe | _: GreaterThan | _: GreaterThanOrEqual |
          _: LessThan | _: LessThanOrEqual | _: IsNull | _: IsNotNull =>
        expression.children.forall(safe)
      case _ => false
    }

    @scala.annotation.tailrec
    def feed(plan: LogicalPlan): Option[CDCReader.DeltaCDFRelation] = plan match {
      case p: Project if p.projectList.forall(safe) => feed(p.child)
      case f: Filter if safe(f.condition)           => feed(f.child)
      case a: SubqueryAlias                         => feed(a.child)
      case l: LogicalRelation =>
        l.relation match {
          case r: CDCReader.DeltaCDFRelation if r.startingVersion.nonEmpty && r.endingVersion.nonEmpty => Some(r)
          case _                                                                                       => None
        }
      case _ => None
    }

    val plan = rows.queryExecution.analyzed
    def share(node: LogicalPlan): Option[LogicalPlan] = node match {
      case p: Project if p.projectList.forall(safe) => share(p.child).map(child => p.copy(child = child))
      case a: SubqueryAlias                         => share(a.child).map(child => a.copy(child = child))
      case union: Union if !union.byName && !union.allowMissingCol =>
        def flatten(node: LogicalPlan): Seq[LogicalPlan] = node match {
          case u: Union if !u.byName && !u.allowMissingCol => u.children.flatMap(flatten)
          case other                                       => Seq(other)
        }

        val allowed = new java.util.IdentityHashMap[CDCReader.DeltaCDFRelation, java.lang.Boolean]()
        checkedInputs.foreach(input => feed(input.queryExecution.analyzed).foreach(allowed.put(_, true)))
        val arms = flatten(union)
        if (!arms.forall(_.output.map(_.dataType) == union.output.map(_.dataType))) return None

        type ArmKey = (LogicalPlan, Seq[(DataType, Boolean, Metadata)])
        val groups =
          new java.util.IdentityHashMap[CDCReader.DeltaCDFRelation, scala.collection.mutable.Map[ArmKey, Int]]()
        val copies  = scala.collection.mutable.Map.empty[Int, Int]
        val removed = scala.collection.mutable.Set.empty[Int]
        arms.zipWithIndex.foreach { case (arm, i) =>
          feed(arm).filter(allowed.containsKey).foreach { relation =>
            val prior = Option(groups.get(relation)).getOrElse {
              val first = scala.collection.mutable.Map.empty[ArmKey, Int]
              groups.put(relation, first)
              first
            }
            val key  = arm.canonicalized -> arm.output.map(a => (a.dataType, a.nullable, a.metadata))
            val kept = prior.getOrElseUpdate(key, i)
            if (kept != i) {
              copies.update(kept, copies.getOrElse(kept, 1) + 1)
              removed += i
            }
          }
        }
        if (copies.isEmpty) None
        else {
          val kept = arms.zipWithIndex.collect {
            case (arm, i) if !removed(i) =>
              copies.get(i).fold(arm) { n =>
                val fields    = arm.output
                val generated = fields.map(_.newInstance())
                val repeated = Generate(
                  ReplicateRows(Literal(n.toLong) +: fields),
                  fields.indices,
                  outer = false,
                  None,
                  generated,
                  arm
                )
                val restored = generated.zip(fields).map { case (value, original) =>
                  Alias(value, original.name)(
                    exprId = original.exprId,
                    qualifier = original.qualifier,
                    explicitMetadata = Some(original.metadata)
                  )
                }
                Project(restored, repeated)
              }
          }
          Some(if (kept.size == 1) kept.head else union.copy(children = kept))
        }
      case _ => None
    }
    share(plan).map(StreamingDatasetAccess.ofRows(rows.sparkSession, _)).filter(_.schema == rows.schema)
  } catch { case NonFatal(_) => None }

  /** Emit each matching projection from one scan of an identical signed input.
    * Nullable structs represent branches with a false or NULL filter. A
    * non-null struct still represents a row when all its fields are NULL.
    */
  private def compact(input: LogicalPlan): Option[LogicalPlan] = {
    var changed = false
    val compacted = input.transformDown {
      case union: Union if !union.byName && !union.allowMissingCol =>
        combine(union) match {
          case Some(replacement) =>
            changed = true
            replacement
          case None => union
        }
    }
    if (changed) Some(compacted) else None
  }

  private final case class Arm(input: LogicalPlan, values: Seq[Expression], predicate: Expression)

  private def combine(union: Union): Option[LogicalPlan] = {
    def flatten(node: LogicalPlan): Seq[LogicalPlan] = node match {
      case child: Union if !child.byName && !child.allowMissingCol => child.children.flatMap(flatten)
      case other                                                   => Seq(other)
    }

    val branches = flatten(union)
    // One generator replaces several independent filtered reads, at the cost of a
    // row-local conditional for each arm. Leave a pair of reads to Spark.
    if (branches.size < 3) return None
    val arms = branches.collect { case Project(values, Filter(predicate, input)) =>
      Arm(
        input,
        values.map {
          case a: Alias     => a.child
          case a: Attribute => a
          case other        => other
        },
        predicate
      )
    }
    if (arms.size != branches.size) return None
    val common = arms.head.input
    if (
      common.exists {
        case leaf: LeafNode             => !leaf.expressions.forall(AppendOnlyProjection.rowLocal)
        case projection: Project        => !projection.projectList.forall(AppendOnlyProjection.rowLocal)
        case filter: Filter             => !AppendOnlyProjection.rowLocal(filter.condition)
        case _: SubqueryAlias | _: View => false
        case _                          => true
      }
    ) return None

    // Spark 3.5 inlines repeat CTE references with extra alias and identity
    // projection layers. Compare the data below those layers and preserve the
    // original positional attributes when binding each filter and projection.
    @scala.annotation.tailrec
    def withoutForwarding(plan: LogicalPlan): LogicalPlan = plan match {
      case alias: SubqueryAlias => withoutForwarding(alias.child)
      case project: Project
          if project.projectList.size == project.child.output.size &&
            project.projectList.zip(project.child.output).forall {
              case (a: Attribute, input)           => a.exprId == input.exprId
              case (Alias(a: Attribute, _), input) => a.exprId == input.exprId
              case _                               => false
            } =>
        withoutForwarding(project.child)
      case other => other
    }

    val schema = union.output.map(_.dataType)
    val shared = withoutForwarding(common)
    if (
      !arms.forall { arm =>
        withoutForwarding(arm.input).sameResult(shared) && arm.values.map(_.dataType) == schema &&
        (arm.predicate +: arm.values).forall { e =>
          AppendOnlyProjection.rowLocal(e) && e.references.subsetOf(arm.input.outputSet)
        }
      }
    ) return None

    val aligned = arms.map { arm =>
      val bindings                          = AttributeMap(arm.input.output.zip(common.output))
      def rebind(e: Expression): Expression = e.transform { case a: Attribute => bindings.getOrElse(a, a) }
      arm.copy(values = arm.values.map(rebind), predicate = rebind(arm.predicate))
    }
    val differing = schema.indices.filter(i => !aligned.tail.forall(_.values(i).semanticEquals(aligned.head.values(i))))
    // Keep common columns out of the generated structs. If the filters are the
    // only difference, the tag alone still emits one row for each matching arm.
    val array = CreateArray(aligned.map { arm =>
      val fields = differing.zipWithIndex.flatMap { case (original, field) =>
        Seq(Literal(s"value_$field"), arm.values(original))
      }
      val payload = CreateNamedStruct(if (fields.isEmpty) Seq(Literal("match"), Literal(true)) else fields)
      CaseWhen(Seq(arm.predicate -> payload))
    })
    val generator = Explode(array)
    val field     = generator.elementSchema.head
    val emitted   = AttributeReference(field.name, field.dataType, field.nullable, field.metadata)()
    val expanded  = Generate(generator, Nil, false, None, Seq(emitted), common)
    val result = union.output.zipWithIndex.map { case (output, i) =>
      val ordinal = differing.indexOf(i)
      val value   = if (ordinal >= 0) GetStructField(emitted, ordinal) else aligned.head.values(i)
      Alias(if (output.nullable) value else KnownNotNull(value), output.name)(
        exprId = output.exprId,
        qualifier = output.qualifier,
        explicitMetadata = Some(output.metadata)
      )
    }
    Some(Project(result, Filter(IsNotNull(emitted), expanded)))
  }
}
