package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{DeltaTableVersion, MvCatalog, MvMetadata, RewriteLineage}

import java.util.Base64

private[commands] object OwnedInnerView {
  val Property      = "_ivm_owned_inner_v1"
  val OwnerProperty = "_ivm_owned_inner_owner_v1"
  // The Delta table of an owned view names the generation of its child, and nothing that users would read there.
  val GenerationProperty = "_ivm_owned_inner_generation_v1"
  val FeatureLevel       = 2
  private val json  = new ObjectMapper()

  final case class Owner(name: TableIdentifier, generation: String) {
    require(generation.nonEmpty, "Owned inner generation is empty")
    // Encoded, as the SQL that writes a table's properties does not escape what a name can contain.
    def properties: Map[String, String] =
      Map(OwnerProperty -> Base64.getUrlEncoder.encodeToString(json.writeValueAsBytes(ownerNode(this))))
  }

  final case class Binding(
      owner: Owner,
      child: TableIdentifier,
      childTableId: String,
      childLocation: String,
      childQueryHash: String,
      originalSql: String,
      rewrittenSql: String
  ) {
    require(
      Seq(childTableId, childLocation, childQueryHash, originalSql, rewrittenSql).forall(_.nonEmpty),
      "Owned inner binding is incomplete"
    )

    def tableProperties: Map[String, String] = Map(GenerationProperty -> owner.generation)

    def properties: Map[String, String] = {
      val node = json.createObjectNode()
      node.set[JsonNode]("owner", ownerNode(owner))
      putIdentifier(node.putObject("child"), child)
      node.put("childTableId", childTableId)
      node.put("childLocation", childLocation)
      node.put("childQueryHash", childQueryHash)
      node.put("originalSql", originalSql)
      node.put("rewrittenSql", rewrittenSql)
      Map(Property -> json.writeValueAsString(node))
    }
  }

  def owner(meta: MvMetadata): Option[Owner] = owner(meta.properties)

  def owner(properties: Map[String, String]): Option[Owner] =
    properties.get(OwnerProperty).map(value => readOwner(json.readTree(Base64.getUrlDecoder.decode(value))))

  def binding(meta: MvMetadata): Option[Binding] =
    meta.properties.get(Property).map { value =>
      val node = json.readTree(value)
      require(node != null && node.isObject, "Invalid owned inner binding")
      Binding(
        readOwner(node.path("owner")),
        identifier(node.path("child")),
        text(node, "childTableId"),
        text(node, "childLocation"),
        text(node, "childQueryHash"),
        text(node, "originalSql"),
        text(node, "rewrittenSql")
      )
    }

  def requireChild(spark: SparkSession, parent: MvMetadata, recorded: Binding): MvMetadata = {
    require(
      MvCatalog.qualifiedName(spark, parent.name) == recorded.owner.name,
      "Owned inner parent identity changed"
    )
    val child = MvCatalog.lookup(spark, recorded.child).getOrElse {
      throw new IllegalStateException("Owned inner child metadata is missing")
    }
    require(
      owner(child).contains(recorded.owner) &&
        child.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(recorded.childTableId) &&
        RewriteLineage.sha256Utf8(child.querySql) == recorded.childQueryHash &&
        MvCommandHelper.normalizeDeltaPath(new Path(child.location)) ==
        MvCommandHelper.normalizeDeltaPath(new Path(recorded.childLocation)),
      "Owned inner child binding changed"
    )
    val log = DeltaTableVersion.deltaLogOption(spark, MvCommandHelper.sqlIdent(recorded.child)).getOrElse {
      throw new IllegalStateException("Owned inner child no longer resolves to Delta")
    }
    require(
      MvCommandHelper.normalizeDeltaPath(log.dataPath) ==
        MvCommandHelper.normalizeDeltaPath(new Path(recorded.childLocation)) &&
        log.update().metadata.id == recorded.childTableId,
      "Owned inner child physical identity changed"
    )
    child
  }

  private def ownerNode(owner: Owner): ObjectNode = {
    val node = json.createObjectNode()
    putIdentifier(node.putObject("name"), owner.name)
    node.put("generation", owner.generation)
    node
  }

  private def readOwner(node: JsonNode): Owner = {
    require(node != null && node.isObject, "Invalid owned inner owner")
    Owner(identifier(node.path("name")), text(node, "generation"))
  }

  private def putIdentifier(node: ObjectNode, name: TableIdentifier): Unit = {
    node.put("table", name.table)
    name.database.foreach(node.put("database", _))
    name.catalog.foreach(node.put("catalog", _))
  }

  private def identifier(node: JsonNode): TableIdentifier = {
    require(node != null && node.isObject, "Invalid owned inner identifier")
    def optional(key: String): Option[String] =
      if (node.has(key)) Some(text(node, key)) else None
    TableIdentifier(text(node, "table"), optional("database"), optional("catalog"))
  }

  private def text(node: JsonNode, key: String): String = {
    val value = node.path(key)
    require(value.isTextual && value.asText().nonEmpty, s"Invalid owned inner $key")
    value.asText()
  }
}
