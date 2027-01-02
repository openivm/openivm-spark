package org.openivm.spark.common

import org.apache.spark.sql.delta.actions.{Action, Metadata, Protocol}
import org.apache.spark.sql.types.{IntegerType, StringType, StructType}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

class PublicationReceiptContractSpec extends AnyFunSpec with Matchers {
  private val before = Metadata(
    id = "publication-source",
    schemaString = new StructType().add("id", IntegerType).json,
    configuration = Map("delta.enableChangeDataFeed" -> "true", "_ivm_binding" -> "unchanged")
  )
  private val write = Action.fromJson(
    """{"commitInfo":{"timestamp":0,"operation":"WRITE","operationParameters":{"mode":"Overwrite"}}}"""
  )
  private val receipts = Seq("generation", "version", "commit", "refreshId", "originalVersion", "reason", "exactTextCommit")
    .map("openivm.publication." + _)
  private val published = before.copy(configuration = before.configuration ++ receipts.map(_ -> "next"))

  it("keeps a metadata-only WRITE snapshot across every known receipt field") {
    receipts.foreach { key =>
      val next = before.copy(configuration = before.configuration.updated(key, "next"))
      DeltaSourceChanges.neutralPublicationMetadata(before, next) shouldBe true
      DeltaSourceChanges.preservesSnapshot(before, Seq(write, next)) shouldBe true
      DeltaSourceChanges.preservesSnapshot(before, Seq(write, next), allowProperties = false) shouldBe false
    }
    DeltaSourceChanges.preservesSnapshot(before, Seq(write, published)) shouldBe true
  }

  it("does not hide identity, schema, partition, feed, binding or unknown receipt changes") {
    Seq(
      published.copy(id = "replacement"),
      published.copy(schemaString = new StructType().add("id", StringType).json),
      published.copy(partitionColumns = Seq("id")),
      published.copy(configuration = published.configuration.updated("delta.enableChangeDataFeed", "false")),
      published.copy(configuration = published.configuration.updated("_ivm_binding", "changed")),
      published.copy(configuration = published.configuration.updated("openivm.publication.unknown", "untrusted"))
    ).foreach { next =>
      DeltaSourceChanges.neutralPublicationMetadata(before, next) shouldBe false
      DeltaSourceChanges.preservesSnapshot(before, Seq(write, next)) shouldBe false
    }
  }

  it("never advances a snapshot proof over file, change-feed or protocol actions") {
    val extra = Seq(
      Action.fromJson(
        """{"add":{"path":"new.parquet","partitionValues":{},"size":1,"modificationTime":0,"dataChange":true}}"""
      ),
      Action.fromJson("""{"remove":{"path":"old.parquet","deletionTimestamp":0,"dataChange":true}}"""),
      Action.fromJson("""{"cdc":{"path":"changes.parquet","partitionValues":{},"size":1,"dataChange":false}}"""),
      Protocol(1, 2)
    )
    extra.foreach { action =>
      DeltaSourceChanges.preservesSnapshot(before, Seq(write, published, action)) shouldBe false
    }
  }
}
