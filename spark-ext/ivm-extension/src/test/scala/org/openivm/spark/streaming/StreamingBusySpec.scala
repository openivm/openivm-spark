package org.openivm.spark.streaming

import com.azure.storage.blob.models.BlobStorageException
import org.apache.spark.sql.connector.catalog.{Identifier, Table}
import org.apache.spark.sql.delta.catalog.DeltaCatalog
import org.openivm.spark.common.FeatureGate
import org.scalatest.funspec.AnyFunSpec

class BusyStatusCatalog extends DeltaCatalog {
  var onLoad: Identifier => Identifier = id => id

  override def loadTable(id: Identifier): Table = super.loadTable(onLoad(id))
}

class StreamingBusySpec extends AnyFunSpec with StreamingTableTestFixture {
  override protected def extraSparkConf: Map[String, String] =
    Map("spark.sql.catalog.spark_catalog" -> classOf[BusyStatusCatalog].getName)

  it("retries only a known target's typed Blob ServerBusy read and verifies the resolved Delta identity") {
    val source = "busy_show_source"
    val target = "busy_show_target"
    createSource(source)
    val created = createStreaming(target, readStream(source), s"SELECT id, value, part FROM STREAM $source")
    process(created)
    val catalog = spark.sessionState.catalogManager.catalog("spark_catalog").asInstanceOf[BusyStatusCatalog]
    val message =
      "Status code 503, \"\uFEFF<?xml version=\"1.0\"?><Error><Code>ServerBusy</Code><Message>Busy</Message></Error>\""
    val busy     = new BlobStorageException(message)
    def show()   = StreamingTableManager.show(spark, None, Some(target)).head
    var attempts = 0
    def inject(read: (Identifier, Int) => Identifier): Unit = {
      attempts = 0
      catalog.onLoad = id => {
        if (id.name() != target) id
        else {
          attempts += 1
          read(id, attempts)
        }
      }
    }
    spark.conf.set(FeatureGate.StreamingCatalogRetryTimeoutKey, "300ms")
    try {
      inject { (id, n) => if (n == 1) throw new RuntimeException("catalog read", busy) else id }
      val recovered = show()
      recovered.lastFailure shouldBe None
      recovered.runId shouldBe created.runId
      attempts should be > 1

      inject { (id, n) => if (n == 1) throw busy else Identifier.of(id.namespace(), source) }
      show().status shouldBe "metadata_error"
      attempts should be > 1

      inject((_, _) => throw busy)
      show().status shouldBe "metadata_error"
      attempts should be > 1

      Seq(
        new RuntimeException(message),
        new RuntimeException("outer", new RuntimeException("inner", busy)),
        new BlobStorageException(message.replace("503", "403")),
        new BlobStorageException(message.replace("ServerBusy", "AuthorizationFailure"))
      ).foreach { error =>
        inject((_, _) => throw error)
        show().status shouldBe "metadata_error"
        attempts shouldBe 1
      }

      attempts = 0
      catalog.onLoad = id => {
        if (id.name() == "busy_show_unknown") {
          attempts += 1
          throw busy
        }
        id
      }
      intercept[BlobStorageException](StreamingTableManager.show(spark, None, Some("busy_show_unknown")))
      attempts shouldBe 1
    } finally {
      catalog.onLoad = id => id
      spark.conf.unset(FeatureGate.StreamingCatalogRetryTimeoutKey)
    }
  }
}
