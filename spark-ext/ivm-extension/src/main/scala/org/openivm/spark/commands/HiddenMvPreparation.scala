package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.LakehouseRoots
import org.openivm.spark.streaming.StreamingTableMetadata

/** The reverse edges of an unpublished member need the same proof after its creating driver disappears. */
private[commands] object HiddenMvPreparation {
  private val json     = new ObjectMapper()
  private val MaxBytes = 1024 * 1024

  final case class Prepared(name: TableIdentifier, sources: Vector[String], proof: String)

  private def path(spark: SparkSession, pair: ReservedCreate.Pair, member: ReservedCreate.Member): Path = {
    require(member == pair.parent || member == pair.child, "Preparation is not a member of the reserved pair")
    require(
      ReservedCreate.recoverPair(spark, pair.token, pair.binding, pair.parent.path, pair.child.path) == pair,
      "Prepared pair reservation changed"
    )
    new Path(
      LakehouseRoots.workRoot(spark),
      s"_ivm/create-reservations/pairs/${pair.token}.prepared/${member.writeToken}"
    )
  }

  private def name(spark: SparkSession, pair: ReservedCreate.Pair, member: ReservedCreate.Member): TableIdentifier = {
    val owned = HiddenMvNames.read(spark, pair).getOrElse {
      throw new IllegalStateException("Prepared pair has no identifier journal")
    }
    if (member == pair.child) owned.name else owned.owner
  }

  def read(spark: SparkSession, pair: ReservedCreate.Pair, member: ReservedCreate.Member): Option[Prepared] = {
    val marker = path(spark, pair, member)
    val fs     = marker.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(marker)) return None
    val status = fs.getFileLinkStatus(marker)
    require(status.isFile && !status.isSymlink && status.getLen <= MaxBytes, "Invalid hidden member preparation")
    val parser = json.getFactory.createParser(fs.open(marker): java.io.InputStream)
    val node =
      try {
        val value = json.readTree[JsonNode](parser)
        require(parser.nextToken() == null, "Trailing hidden member preparation")
        value
      } finally parser.close()
    require(
      node != null && node.isArray && node.size() == 2 &&
        node.get(0).isArray && node.get(0).size() == 8 &&
        (0 until 8).forall(i => node.get(0).get(i).isTextual) &&
        node.get(1).isArray && (0 until node.get(1).size()).forall(i => node.get(1).get(i).isTextual),
      "Invalid hidden member preparation"
    )
    val fields  = (0 until 8).map(i => node.get(0).get(i).asText())
    val id      = TableIdentifier(fields(5), Option(fields(6)).filter(_.nonEmpty), Option(fields(7)).filter(_.nonEmpty))
    val sources = (0 until node.get(1).size()).map(i => node.get(1).get(i).asText()).toVector
    require(
      fields.take(5) == Seq("prepared-v1", pair.token, member.path, member.tableId, member.writeToken) &&
        id == name(spark, pair, member) && sources == sources.distinct.sorted && sources.forall(_.nonEmpty),
      "Hidden member preparation changed its identity or sources"
    )
    Some(Prepared(id, sources, member.writeToken))
  }

  def record(
      spark: SparkSession,
      pair: ReservedCreate.Pair,
      requested: TableIdentifier,
      location: String,
      sources: Seq[String]
  ): String = {
    HiddenMvRetirement.requireLive(spark, pair)
    val normalized = StreamingTableMetadata.normalizePath(spark, location)
    val member = Seq(pair.parent, pair.child).find(_.path == normalized).getOrElse {
      throw new IllegalArgumentException("Prepared member changed its reserved path")
    }
    require(requested == name(spark, pair, member), "Prepared member changed its reserved identifier")
    val expected = Prepared(requested, sources.distinct.sorted.toVector, member.writeToken)
    val marker   = path(spark, pair, member)
    val fs       = marker.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(marker)) {
      val bytes = json.writeValueAsBytes(
        Array(
          Array(
            "prepared-v1",
            pair.token,
            member.path,
            member.tableId,
            member.writeToken,
            requested.table,
            requested.database.getOrElse(""),
            requested.catalog.getOrElse("")
          ),
          expected.sources.toArray
        )
      )
      require(bytes.length <= MaxBytes, "Oversized hidden member preparation")
      StreamingTableMetadata.writeNewAtomically(fs, marker, bytes)
    }
    require(read(spark, pair, member).contains(expected), "Hidden member preparation changed across retries")
    expected.proof
  }
}
