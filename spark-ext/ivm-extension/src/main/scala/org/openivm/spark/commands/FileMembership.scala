package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project, SubqueryAlias}
import org.apache.spark.sql.delta.Snapshot
import org.apache.spark.sql.delta.files.{TahoeBatchFileIndex, TahoeLogFileIndex}
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.util.CollectionAccumulator
import org.openivm.spark.common.{RewriteLineage, WindowStateCatalog}

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

/** Negative proofs for one ordered repair. Delta supplies the live files at
  * every cut; a bucket collision can only admit an extra file.
  */
private[commands] final class FileMembership(spark: SparkSession, view: String, source: CdfCreateSnapshots.Source) {
  import FileMembership._

  private var publish: () => String = () => "mode=fallback;reason=predicate"

  def scan(child: LogicalPlan, part: Attribute, condition: Expression): LogicalPlan = {
    def fallback(reason: String): LogicalPlan = {
      publish = () => s"mode=fallback;reason=$reason"
      child
    }
    try {
      val probe          = buckets(condition, part).getOrElse(return fallback("predicate"))
      val (leaf, column) = direct(child, part).getOrElse(return fallback("projection"))
      val relation = leaf.relation match {
        case r: HadoopFsRelation if !leaf.isStreaming && r.partitionSchema.isEmpty => r
        case _                                                                     => return fallback("relation")
      }
      val snap = relation.location match {
        case log: TahoeLogFileIndex if log.partitionFilters.isEmpty && log.versionToUse.contains(source.version) =>
          log.getSnapshot
        case batch: TahoeBatchFileIndex =>
          batch.snapshot match {
            case s: Snapshot if batch.addFiles.size == s.numOfFiles => s
            case _                                                  => return fallback("snapshot")
          }
        case _ => return fallback("snapshot")
      }
      if (
        snap.version != source.version || snap.metadata.id != source.tableId ||
        snap.deltaLog.dataPath != new Path(source.dataPath) || snap.schema != source.schema
      )
        return fallback("identity")
      if (snap.numOfFiles > WindowStateCatalog.MaxMembershipFiles || snap.sizeInBytes > MaxBytes)
        return fallback("budget")

      val raw   = condition.transformUp { case a: Attribute if a.exprId == part.exprId => column }
      val files = snap.filesForScan(Seq(raw), true).files
      if (files.size < 2) return fallback("native")
      if (
        files.exists(f => f.deletionVector != null || !f.path.matches("[A-Za-z0-9._-]{1,256}\\.parquet")) ||
        files.map(_.path).distinct.size != files.size
      ) return fallback("layout")
      if (
        files.exists(!_.numLogicalRecords.exists(n => n > 0 && n <= MaxRows)) ||
        files.map(_.numLogicalRecords.get).sum > MaxRows
      ) return fallback("budget")

      val lineage = RewriteLineage.sha256Utf8(
        Seq(
          source.tableId,
          source.dataPath,
          snap.metadata.schemaString,
          column.name,
          FullSourceSnapshot.settings(spark)
        ).mkString("\u0000")
      )
      val ids = files.map { f =>
        RewriteLineage.sha256Utf8(s"$lineage:${f.path}:${f.size}:${f.modificationTime}:${f.numLogicalRecords.get}")
      }
      val saved    = WindowStateCatalog.fileMasks(spark, view, source.version)
      val known    = saved.filter { case (id, _) => ids.contains(id) }
      val selected = files.indices.filter(i => known.get(ids(i)).forall(bits => (bits & probe) != 0L))
      val dense    = known.nonEmpty && (selected.size == files.size || selected.size > 8)
      val mode     = if (dense) "dense" else if (known.isEmpty) "build" else "reuse"
      val detail =
        s"mode=$mode;files=${files.size};covered=${known.size};selected=${if (dense) files.size else selected.size}"
      publish = () => s"$detail;learned=0"
      if (dense) return child

      val index = new TahoeBatchFileIndex(
        spark,
        "openivm_file_membership",
        selected.map(files),
        snap.deltaLog,
        snap.deltaLog.dataPath,
        snap
      )
      val narrowed = child.transformUp {
        case r: LogicalRelation if r eq leaf => r.copy(relation = relation.copy(location = index)(spark))
      }
      val unknown = selected
        .filterNot(i => known.contains(ids(i)))
        .map { i =>
          files(i).path -> (i, files(i).numLogicalRecords.get)
        }
        .toMap
      if (unknown.isEmpty) return narrowed
      val observed = spark.sparkContext.collectionAccumulator[(Int, Long)]
      val rows     = observe(spark, narrowed, part, unknown, observed)
      publish = () => {
        val learned = observed.value.asScala.iterator.map { case (i, mask) => ids(i) -> mask }.toMap
        if (learned.nonEmpty) WindowStateCatalog.putFileMasks(spark, view, source.version, known ++ learned)
        s"$detail;learned=${learned.size}"
      }
      rows
    } catch {
      case NonFatal(e) => fallback(e.getClass.getSimpleName)
    }
  }

  def finish(): Unit = {
    val detail =
      try publish()
      catch {
        case NonFatal(e) => s"mode=fallback;reason=${e.getClass.getSimpleName}"
      }
    RefreshProfile.recordActiveStep("delta_file_membership", detail)
  }
}

private object FileMembership extends PredicateHelper {
  private val MaxRows  = 262144L
  private val MaxBytes = 64L * 1024 * 1024

  private def buckets(test: Expression, key: Attribute): Option[Long] = {
    val terms = splitDisjunctivePredicates(test)
    if (terms.size > 16) return None
    def bit(value: Expression): Long = 1L << new XxHash64(Seq(value)).eval().asInstanceOf[Long].toInt
    var mask                         = 0L
    terms.foreach {
      case EqualTo(a: Attribute, v) if a.exprId == key.exprId && v.foldable && v.dataType == key.dataType =>
        mask |= bit(v)
      case IsNull(a: Attribute) if a.exprId == key.exprId =>
        mask |= bit(Literal.create(null, key.dataType))
      case _ => return None
    }
    Some(mask)
  }

  private def direct(plan: LogicalPlan, key: Attribute): Option[(LogicalRelation, Attribute)] = plan match {
    // Observing the entire file must not evaluate a user expression on
    // rows that the original predicate would have filtered out.
    case p: Project if p.projectList.forall {
          case _: Attribute | Alias(_: Attribute, _) => true
          case _                                     => false
        } =>
      p.projectList.find(_.exprId == key.exprId).flatMap {
        case a: Attribute           => direct(p.child, a)
        case Alias(a: Attribute, _) => direct(p.child, a)
        case _                      => None
      }
    case a: SubqueryAlias   => direct(a.child, key)
    case r: LogicalRelation => r.output.find(_.exprId == key.exprId).map(r -> _)
    case _                  => None
  }

  // No extra source scan or cached rows. Never add counts across tasks:
  // split files, incomplete reads and retries cannot fabricate coverage.
  private def observe(
      spark: SparkSession,
      child: LogicalPlan,
      key: Attribute,
      expected: Map[String, (Int, Long)],
      observed: CollectionAccumulator[(Int, Long)]
  ): LogicalPlan = {
    val width    = child.output.size
    val tags     = Seq(Alias(InputFileName(), "file")(), Alias(new XxHash64(Seq(key)), "bucket")())
    val scan     = StreamingDatasetAccess.ofRows(spark, Project(child.output ++ tags, child))
    val capacity = WindowStateCatalog.MaxMembershipFiles
    val data = scan.queryExecution.toRdd.mapPartitions { rows =>
      val counts = new Array[Long](capacity)
      val masks  = new Array[Long](capacity)
      rows.map { row =>
        val path = row.getUTF8String(width).toString
        expected.get(path.substring(path.lastIndexOf('/') + 1)).foreach { case (i, _) =>
          counts(i) += 1
          masks(i) |= 1L << row.getLong(width + 1).toInt
        }
        row
      } ++ {
        expected.valuesIterator.foreach { case (i, n) => if (counts(i) == n) observed.add(i -> masks(i)) }
        Iterator.empty
      }
    }
    val pass = StreamingDatasetAccess.fromInternalRows(spark, data, scan.schema).queryExecution.analyzed
    Project(
      child.output.zip(pass.output).map { case (target, in) =>
        Alias(in, target.name)(
          exprId = target.exprId,
          qualifier = target.qualifier,
          explicitMetadata = Some(target.metadata)
        )
      },
      pass
    )
  }
}
