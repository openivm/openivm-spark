package org.openivm.spark.common

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.UnresolvedRelation
import org.apache.spark.sql.catalyst.expressions.SubqueryExpression
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.delta.catalog.DeltaTableV2
import org.apache.spark.sql.delta.files.TahoeFileIndex
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation

import java.io.ByteArrayOutputStream
import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.util.Locale
import scala.util.Try

/** Names for the Delta tables a definition reads by path, as ``DELTA.`<path>` ``.
  *
  * Such a table has no catalog name, so OpenIVM names it `openivm_path.p_<location>`: the normalized location of its
  * Delta table folder in lower-case base32, which keeps the name one plain identifier. The name decodes back to the
  * location without a registry, and the analyzer resolves it to ``delta.`<location>` ``, so whatever reads, versions
  * or records an input by name serves a path input as it serves a catalog table. Every spelling of one folder has
  * one name. The `openivm_path` namespace is reserved.
  */
object PathInputs {

  val Namespace: String = "openivm_path"

  private val Prefix   = "p_"
  private val Alphabet = "abcdefghijklmnopqrstuvwxyz234567"

  /** The normalized location of a Delta table folder. */
  def location(dataPath: Path): String = dataPath.toUri.normalize().toString.stripSuffix("/")

  /** The input name of the Delta table in folder `dataPath`. */
  def name(dataPath: Path): String = s"$Namespace.${short(dataPath)}"

  /** The table part of [[name]]. */
  def short(dataPath: Path): String = Prefix + encode(location(dataPath).getBytes(UTF_8))

  /** The location a short name such as `p_mzuwy3dfoi` encodes, when it is one. */
  def shortLocation(short: String): Option[String] = {
    val lower = short.toLowerCase(Locale.ROOT)
    if (!lower.startsWith(Prefix)) None
    else {
      val encoded = lower.stripPrefix(Prefix)
      decode(encoded)
        .filter(bytes => encode(bytes) == encoded)
        .map(bytes => new String(bytes, UTF_8))
        .filter(location => Try(new URI(location).isAbsolute).getOrElse(false))
    }
  }

  /** The Delta table folder a path input's name denotes, by its identifier parts: `openivm_path.p_...`, or the same
    * name in the session catalog.
    */
  def pathOf(parts: Seq[String]): Option[Path] = {
    val short = parts match {
      case Seq(namespace, table) if namespace.equalsIgnoreCase(Namespace) => Some(table)
      case Seq(catalog, namespace, table)
          if catalog.equalsIgnoreCase("spark_catalog") && namespace.equalsIgnoreCase(Namespace) =>
        Some(table)
      case _ => None
    }
    short.flatMap(shortLocation).map(location => new Path(new URI(location)))
  }

  /** [[pathOf]] for a dot-separated name, as input names are recorded. */
  def pathOf(name: String): Option[Path] =
    pathOf(name.split('.').toSeq.map(_.trim.stripPrefix("`").stripSuffix("`")))

  def isName(name: String): Boolean = pathOf(name).nonEmpty

  /** How a message names an input: a path input as a definition reads it. */
  def display(name: String): String =
    pathOf(name).fold(name)(path => s"delta.`${path.toString.replace("`", "``")}`")

  /** The Delta table folder a resolved leaf scans without a catalog table: a read by path. */
  object Scan {
    def unapply(plan: LogicalPlan): Option[Path] = plan match {
      case relation: LogicalRelation if relation.catalogTable.isEmpty =>
        relation.relation match {
          case files: HadoopFsRelation =>
            files.location match {
              case index: TahoeFileIndex => Some(index.deltaLog.dataPath)
              case _                     => None
            }
          case _ => None
        }
      case relation: DataSourceV2Relation =>
        relation.table match {
          case table: DeltaTableV2 if table.catalogTable.isEmpty => Some(table.deltaLog.dataPath)
          case _                                                 => None
        }
      case _ => None
    }
  }

  /** The input identifier of a leaf that reads a Delta table by path. */
  def identifier(plan: LogicalPlan): Option[TableIdentifier] =
    Scan.unapply(plan).map(path => TableIdentifier(short(path), Some(Namespace)))

  /** Whether a parsed definition reads a Delta table by path, in any CTE or subquery. */
  def readsByPath(parsed: LogicalPlan): Boolean = {
    def visit(plan: LogicalPlan): Boolean = plan match {
      case relation: UnresolvedRelation =>
        relation.multipartIdentifier.size == 2 && relation.multipartIdentifier.head.equalsIgnoreCase("delta")
      case other =>
        val nested = other.innerChildren.collect { case child: LogicalPlan => child } ++
          other.expressions.flatMap(_.collect { case subquery: SubqueryExpression => subquery.plan })
        (other.children ++ nested).exists(visit)
    }
    visit(parsed)
  }

  /** Whether `written`, the path of a ``DELTA.`<path>` `` relation as a definition spells it, can denote the folder at
    * `location`: the same scheme, authority and path, or, without a scheme, the same absolute path or a relative path
    * that ends it. Each such relation is one of the definition's inputs, so a match among them that is the only one
    * is that input.
    */
  def sameLocation(written: String, location: String): Boolean =
    Try {
      val text                    = new Path(written).toUri.normalize()
      val target                  = new URI(location)
      def path(uri: URI): String  = Option(uri.getPath).getOrElse("").stripSuffix("/")
      def owner(uri: URI): String = Option(uri.getAuthority).getOrElse("")
      val wanted                  = path(text)
      wanted.nonEmpty && {
        if (text.getScheme != null)
          text.getScheme.equalsIgnoreCase(target.getScheme) && owner(text) == owner(target) && wanted == path(target)
        else if (wanted.startsWith("/")) wanted == path(target)
        else path(target).endsWith("/" + wanted)
      }
    }.getOrElse(false)

  private def encode(bytes: Array[Byte]): String = {
    val out    = new StringBuilder((bytes.length * 8 + 4) / 5)
    var buffer = 0
    var bits   = 0
    bytes.foreach { byte =>
      buffer = ((buffer << 8) | (byte & 0xff)) & 0xfff
      bits += 8
      while (bits >= 5) {
        out += Alphabet((buffer >> (bits - 5)) & 31)
        bits -= 5
      }
    }
    if (bits > 0) out += Alphabet((buffer << (5 - bits)) & 31)
    out.toString
  }

  private def decode(text: String): Option[Array[Byte]] = {
    val out    = new ByteArrayOutputStream(text.length * 5 / 8)
    var buffer = 0
    var bits   = 0
    val valid = text.nonEmpty && text.forall { char =>
      val value = Alphabet.indexOf(char)
      value >= 0 && {
        buffer = ((buffer << 5) | value) & 0xfff
        bits += 5
        if (bits >= 8) {
          out.write((buffer >> (bits - 8)) & 0xff)
          bits -= 8
        }
        true
      }
    }
    if (valid) Some(out.toByteArray) else None
  }
}
