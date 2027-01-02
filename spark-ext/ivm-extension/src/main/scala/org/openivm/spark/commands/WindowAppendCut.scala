package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.delta.Snapshot
import org.apache.spark.sql.delta.actions.AddFile
import org.apache.spark.sql.types._
import org.openivm.spark.common.{SparkDeltaStatsService, StatementSnapshots}

private[commands] object WindowAppendCut {
  private val MaxFiles = 4096
  private type Field = (String, String)
  private final case class Side(head: Snapshot, fresh: Seq[AddFile]) {
    val paths = fresh.iterator.map(_.path).toSet

    def column(name: String): Option[Attribute] =
      head.schema.fields
        .find(f => f.name == name && CharVarcharUtils.getRawType(f.metadata).isEmpty)
        .map(f => AttributeReference(f.name, f.dataType)())

    private lazy val stats = SparkDeltaStatsService.fileStat(fresh.head)
    def hint(name: String): Option[String] =
      fresh.head.partitionValues
        .get(name)
        .filter(_ != null)
        .orElse(stats.minValues.get(name).filter(v => stats.maxValues.get(name).contains(v)))
        .filter(_.length <= 128)

    // A file-stat value is only a guess. Delta must exclude every old file from the value
    // and every arriving file from its complement, including nulls, at exactly this cut.
    def separated(a: Attribute, v: Literal): Boolean = {
      def files(p: Expression) = head.filesForScan(Seq(p)).files.iterator.map(_.path)
      files(EqualTo(a, v)).forall(paths) &&
      !files(Or(IsNull(a), Or(LessThan(a, v), GreaterThan(a, v)))).exists(paths)
    }
  }

  private def literal(text: String, typ: DataType): Option[Literal] = typ match {
    // Text statistics can move malformed UTF-8 across a non-ASCII boundary.
    case StringType if text.forall(_ <= 127) => Some(Literal(text))
    case IntegerType                         => scala.util.Try(Literal(text.toInt)).toOption
    case LongType                            => scala.util.Try(Literal(text.toLong)).toOption
    case DateType =>
      scala.util.Try(Literal(Math.toIntExact(java.time.LocalDate.parse(text).toEpochDay), DateType)).toOption
    case _ => None
  }

  def select(
      spark: SparkSession,
      before: CdfCreateSnapshots.Captured,
      cut: CdfCreateSnapshots.Captured,
      pairs: Seq[(Field, Field)]
  ): Option[CdfCreateSnapshots.Captured] = {
    if (
      cut.sources.size != 2 || cut.sources.map(_.dataPath).distinct.size != 2 ||
      !cut.sources.forall(_.tracked) || before.identities != cut.identities
    ) return None
    def files(head: Snapshot): Seq[AddFile] =
      LockedDeltaScan
        .committedFiles(head, spark.sessionState.conf, whole = true)
        .getOrElse(head.allFiles.take(MaxFiles + 1).toIndexedSeq)
    val sides = cut.sources.map { source =>
      val log   = cut.verifiedLog(spark, source)
      val head  = StatementSnapshots.at(log, source.version)
      val prior = StatementSnapshots.at(log, before.versions(source.name))
      if (
        head.version != source.version || prior.version != before.versions(source.name) ||
        prior.metadata != head.metadata || head.metadata.id != source.tableId || prior.protocol != head.protocol ||
        head.numOfFiles > MaxFiles || head.numOfFiles <= prior.numOfFiles ||
        head.metadata.configuration.getOrElse("delta.columnMapping.mode", "none") != "none"
      ) return None
      // Log replay and the checksum can encode different stats or dataChange flags for the same immutable file.
      def identity(f: AddFile) = (f.path, f.partitionValues, f.size, f.modificationTime)
      val old     = prior.checksumOpt.flatMap(c => c.allFiles.filter(_.size == c.numFiles)).getOrElse(files(prior))
      val current = files(head)
      val paths   = old.iterator.map(_.path).toSet
      val fresh   = current.filterNot(f => paths(f.path))
      if (
        old.isEmpty || old.size != prior.numOfFiles || current.size != head.numOfFiles || old.size != paths.size || fresh.isEmpty ||
        !old.iterator.map(identity).toSet.subsetOf(current.iterator.map(identity).toSet) ||
        old.exists(_.deletionVector != null) || current.exists(_.deletionVector != null) ||
        current.map(_.path).distinct.size != current.size ||
        fresh.iterator.map(f => BigInt(f.size)).sum * 2 >= head.sizeInBytes
      ) return None
      source.name -> Side(head, fresh)
    }.toMap
    val found = pairs.exists { case ((l, ln), (r, rn)) =>
      val left  = sides(l)
      val right = sides(r)
      (for {
        a <- left.column(ln)
        b <- right.column(rn) if a.dataType == b.dataType
        s <- left.hint(ln) if right.hint(rn).contains(s)
        v <- literal(s, a.dataType)
      } yield left.separated(a, v) && right.separated(b, v)).contains(true)
    }
    if (!found) None
    else
      Some(cut.withInputs(sides.map { case (name, side) =>
        name -> (() => side.head.deltaLog.createDataFrame(side.head, side.fresh.toList, isStreaming = false))
      }))
  }
}
