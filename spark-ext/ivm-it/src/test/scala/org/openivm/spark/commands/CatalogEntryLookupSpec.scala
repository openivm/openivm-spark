package org.openivm.spark.commands

import java.lang.reflect.{InvocationHandler, InvocationTargetException, Method, Proxy}
import java.util.concurrent.atomic.AtomicLong

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{ExternalCatalog, ExternalCatalogWithListener}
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

  it("asks a metastore that fails a lookup of several names for each name alone") {
    val catalog = spark.sessionState.catalog
    val ids = Seq(
      TableIdentifier("plain", Some("cel_db")),
      TableIdentifier("OVER_PLAIN", Some("cel_db")),
      TableIdentifier("absent", Some("cel_db"))
    )
    val expected = catalog.getTablesByName(ids)
    expected should have size 2
    // A managed lakehouse's metastore fails the lookup of several names and answers each of them alone.
    val listener = spark.sharedState.externalCatalog
    val delegate = classOf[ExternalCatalogWithListener].getDeclaredField("delegate")
    delegate.setAccessible(true)
    val metastore = delegate.get(listener).asInstanceOf[ExternalCatalog]
    val several   = new AtomicLong()
    val single    = new AtomicLong()
    val failing = Proxy.newProxyInstance(
      classOf[ExternalCatalog].getClassLoader,
      Array(classOf[ExternalCatalog]),
      new InvocationHandler {
        override def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef = {
          if (method.getName == "getTablesByName") {
            several.incrementAndGet()
            throw new UnsupportedOperationException("get_table_objects_by_name")
          }
          if (method.getName == "getTable") single.incrementAndGet()
          try if (args == null) method.invoke(metastore) else method.invoke(metastore, args: _*)
          catch { case e: InvocationTargetException => throw e.getCause }
        }
      }
    )
    delegate.set(listener, failing)
    try {
      SessionCatalogLookup.registeredAmong(spark, ids) shouldBe expected
      (several.get, single.get) shouldBe ((1L, 3L))
      // The metastore is not asked for several names again.
      SessionCatalogLookup.registeredAmong(spark, ids) shouldBe expected
      (several.get, single.get) shouldBe ((1L, 6L))
      // A refresh checks the tables it resolved with those lookups instead of resolving them again.
      sql("CREATE TABLE cel_db.facts (id BIGINT, k INT) USING DELTA")
      sql("INSERT INTO cel_db.facts VALUES (1, 1)")
      sql("CREATE MATERIALIZED VIEW cel_db.fact_copy AS SELECT id, k FROM cel_db.facts")
      val query = "SELECT k, COUNT(*) AS n FROM cel_db.fact_copy GROUP BY k"
      sql(s"CREATE MATERIALIZED VIEW cel_db.fact_counts AS $query")
      sql("INSERT INTO cel_db.facts VALUES (2, 1), (3, 2)")
      sql("REFRESH MATERIALIZED VIEW cel_db.fact_copy")
      sql("REFRESH MATERIALIZED VIEW cel_db.fact_counts")
      assertMvCorrect("cel_db.fact_counts", query)
      several.get shouldBe 1L
    } finally delegate.set(listener, metastore)
  }
}
