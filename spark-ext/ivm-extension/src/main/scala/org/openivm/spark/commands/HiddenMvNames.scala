package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.LakehouseRoots
import org.openivm.spark.streaming.StreamingTableMetadata

private[commands] object HiddenMvNames {
  private val json = new ObjectMapper()

  private def path(spark: SparkSession, pair: ReservedCreate.Pair): Path = {
    ReservedCreate.recoverPair(spark, pair.token, pair.binding, pair.parent.path, pair.child.path)
    new Path(LakehouseRoots.workRoot(spark), s"_ivm/create-reservations/pairs/${pair.token}.names")
  }

  private def validate(target: HiddenMvTarget.Target): Unit = {
    Seq(target.owner, target.name).foreach { name =>
      require(
        name.table.nonEmpty && name.database.forall(_.nonEmpty) && name.catalog.forall(_.nonEmpty),
        "Invalid hidden pair identifier"
      )
    }
    require(target.name.database.nonEmpty && target.owner != target.name, "Invalid hidden pair identifiers")
  }

  def read(spark: SparkSession, pair: ReservedCreate.Pair): Option[HiddenMvTarget.Target] = {
    val marker = path(spark, pair)
    val fs     = marker.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(marker)) return None
    val status = fs.getFileLinkStatus(marker)
    require(status.isFile && !status.isSymlink && status.getLen <= 65536, "Invalid hidden pair identifiers")
    val parser = json.getFactory.createParser(fs.open(marker): java.io.InputStream)
    val node =
      try {
        val value = json.readTree[JsonNode](parser)
        require(parser.nextToken() == null, "Trailing hidden pair identifiers")
        value
      } finally parser.close()
    require(
      node != null && node.isArray && node.size() == 10 && (0 until 10).forall(i => node.get(i).isTextual),
      "Invalid hidden pair identifiers"
    )
    val fields = (0 until 10).map(i => node.get(i).asText())
    require(
      fields(0) == "names-v1" && fields(1) == pair.token &&
        fields(8) == pair.parent.tableId && fields(9) == pair.child.tableId,
      "Hidden pair identifiers changed their reserved generations"
    )
    def identifier(at: Int): TableIdentifier =
      TableIdentifier(fields(at), Option(fields(at + 1)).filter(_.nonEmpty), Option(fields(at + 2)).filter(_.nonEmpty))
    val result = HiddenMvTarget.Target(identifier(2), identifier(5), pair)
    validate(result)
    Some(result)
  }

  def record(spark: SparkSession, target: HiddenMvTarget.Target): Unit = {
    validate(target)
    val marker = path(spark, target.pair)
    val fs     = marker.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(marker)) {
      val bytes = json.writeValueAsBytes(
        Array(
          "names-v1",
          target.pair.token,
          target.owner.table,
          target.owner.database.getOrElse(""),
          target.owner.catalog.getOrElse(""),
          target.name.table,
          target.name.database.getOrElse(""),
          target.name.catalog.getOrElse(""),
          target.pair.parent.tableId,
          target.pair.child.tableId
        )
      )
      require(bytes.length <= 65536, "Oversized hidden pair identifiers")
      StreamingTableMetadata.writeNewAtomically(fs, marker, bytes)
    }
    require(
      read(spark, target.pair).contains(HiddenMvTarget.Target(target.owner, target.name, target.pair)),
      "Hidden pair already reserved different identifiers"
    )
  }
}
