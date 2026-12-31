package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.SessionCatalogLookup
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** The one-call read of a catalog entry returns what the session catalog's own lookup does. */
class CatalogEntryLookupSpec extends IvmParitySpecBase("catalog-entry-lookup") with CdfMode {

  override def beforeAll(): Unit = {
    super.beforeAll()
    sql("CREATE DATABASE IF NOT EXISTS cel_db")
    sql("CREATE TABLE cel_db.Plain (id BIGINT, code CHAR(4), note VARCHAR(8)) USING DELTA")
    sql("CREATE VIEW cel_db.over_plain AS SELECT id, code FROM cel_db.Plain")
    sql("CREATE TABLE cel_here (id BIGINT) USING DELTA")
  }

  it("reads a registered entry as the session catalog returns it") {
    val catalog = spark.sessionState.catalog
    Seq(
      TableIdentifier("plain", Some("cel_db")),
      TableIdentifier("Plain", Some("CEL_DB")),
      TableIdentifier("over_plain", Some("cel_db")),
      TableIdentifier("cel_here"),
      TableIdentifier("plain", Some("cel_db"), Some("spark_catalog"))
    ).foreach { id =>
      withClue(s"$id: ") {
        SessionCatalogLookup.registered(spark, id) shouldBe Some(catalog.getTableMetadata(id))
        SessionCatalogLookup.catalogEntry(spark, id) shouldBe catalog.getTableMetadata(id)
      }
    }
  }

  it("leaves an entry the catalog does not register to the catalog's own lookup") {
    val catalog = spark.sessionState.catalog
    Seq(TableIdentifier("absent", Some("cel_db")), TableIdentifier("plain", Some("cel_absent"))).foreach { id =>
      withClue(s"$id: ") {
        SessionCatalogLookup.registered(spark, id) shouldBe None
        val own    = intercept[Exception](catalog.getTableMetadata(id))
        val looked = intercept[Exception](SessionCatalogLookup.catalogEntry(spark, id))
        looked.getClass shouldBe own.getClass
        looked.getMessage shouldBe own.getMessage
      }
    }
  }

  it("reads the entries of one database as the session catalog returns them") {
    val catalog = spark.sessionState.catalog
    val ids = Seq(
      TableIdentifier("plain", Some("cel_db")),
      TableIdentifier("OVER_PLAIN", Some("cel_db")),
      TableIdentifier("absent", Some("cel_db"))
    )
    SessionCatalogLookup.registeredAmong(spark, ids) shouldBe catalog.getTablesByName(ids)
    SessionCatalogLookup.registeredAmong(spark, Seq(TableIdentifier("cel_here"))) shouldBe
      catalog.getTablesByName(Seq(TableIdentifier("cel_here")))
    SessionCatalogLookup.registeredAmong(spark, Nil) shouldBe catalog.getTablesByName(Nil)
    val missing = Seq(TableIdentifier("plain", Some("cel_absent")))
    val own     = intercept[Exception](catalog.getTablesByName(missing))
    intercept[Exception](SessionCatalogLookup.registeredAmong(spark, missing)).getClass shouldBe own.getClass
  }
}
