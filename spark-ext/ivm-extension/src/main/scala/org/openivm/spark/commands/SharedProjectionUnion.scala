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
  Distinct,
  Filter,
  Generate,
  LeafNode,
  LogicalPlan,
  Project,
  SubqueryAlias,
  Union,
  View
}
import org.apache.spark.sql.delta.actions.CommitInfo
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.IntegerType
import org.openivm.spark.common.{CdfChangeBatch, CdfChangePropagation, DeltaCommitClassifier}
import org.openivm.spark.common.DeltaCommits._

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

  /** After a parent replaces a group, the change feed can have too many distinct
    * row keys for a predicate. Use the parent's grouping columns as a hint only.
    * Values still come from both CDF images. Projecting a proven key onto fewer
    * columns is safe because the same complete groups are replaced on both sides.
    */
  def replacementGroups(
      keys: DataFrame,
      batch: CdfChangeBatch,
      source: CdfChangePropagation.ResolvedSource
  ): Option[DataFrame] = {
    if (
      !batch.hasBaseline || batch.startVersionExclusive >= source.version || batch.endVersionInclusive != source.version
    )
      return None
    val input = keys.queryExecution.analyzed match {
      case Distinct(child) if child.output.size > 1 => child
      case _                                        => return None
    }
    // UnionRepairKeys names each projection after the child output. A child
    // can reuse a parent's column name for a different expression.
    val branches = input match {
      case u: Union => u.children
      case other    => Seq(other)
    }
    def directInEveryArm(index: Int, name: String): Boolean = branches.forall {
      case Project(columns, _) =>
        columns(index) match {
          case Alias(a: Attribute, _) => a.name == name
          case _                      => false
        }
      case _ => false
    }
    // Delta can compact the files in the next commit. Use the first write
    // only to choose columns. The key relation still contains the entire
    // version range, even if a later commit actually changed other groups.
    val first = batch.startVersionExclusive + 1
    val commit = source.log.commits(first, failOnDataLoss = true).take(1).collectFirst {
      case (version, actions) if version == first => actions
    }
    for {
      actions <- commit
      info <- actions.collectFirst {
        case write: CommitInfo
            if write.operation == "WRITE" &&
              write.userMetadata.map(DeltaCommitClassifier.marker).contains(DeltaCommitClassifier.WindowCdfCommit) =>
          write
      }
      predicate <- info.operationParameters.get("predicate")
      // Only select attributes already proved safe by UnionRepairKeys. Never
      // execute expressions from the log or assume the parent key is unique.
      group = input.output.zipWithIndex.collect {
        case (a, i) if predicate.contains(s"`${a.name.replace("`", "``")}`") && directInEveryArm(i, a.name) => a
      }
      if group.nonEmpty && group.size < input.output.size
    } yield StreamingDatasetAccess.ofRows(keys.sparkSession, Distinct(Project(group, input)))
  }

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
