package org.openivm.spark.commands

import java.util.{Collections, Map => JMap, Set => JSet}

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException
import org.apache.spark.sql.connector.catalog.{Identifier, Table, TableCapability, TableCatalog}
import org.apache.spark.sql.types.StructType
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

object CreateLocationClaim {
  var beforeLoad: Option[() => Unit]           = None
  var properties: Option[JMap[String, String]] = None
  var rootNamespace: Boolean                   = false
}

class CreateLocationClaimCatalog extends DeltaInputAliasCatalog {
  override def name(): String = "location_catalog"

  override def listNamespaces(): Array[Array[String]] =
    if (CreateLocationClaim.rootNamespace) Array.empty[Array[String]] else super.listNamespaces()

  override def listNamespaces(namespace: Array[String]): Array[Array[String]] =
    if (CreateLocationClaim.rootNamespace) Array.empty[Array[String]] else super.listNamespaces(namespace)

  override def listTables(namespace: Array[String]): Array[Identifier] = {
    val listed = if (CreateLocationClaim.rootNamespace) Array.empty[Identifier] else super.listTables(namespace)
    if (
      (namespace.toSeq == Seq("n5_claims") || CreateLocationClaim.rootNamespace) &&
      CreateLocationClaim.properties.nonEmpty
    )
      listed :+ Identifier.of(namespace, "foreign")
    else listed
  }

  override def loadTable(id: Identifier): Table =
    if ((id.namespace().toSeq == Seq("n5_claims") || CreateLocationClaim.rootNamespace) && id.name() == "foreign") {
      CreateLocationClaim.beforeLoad.foreach(_())
      new Table {
        override def name(): String                        = "foreign"
        override def schema(): StructType                  = new StructType()
        override def capabilities(): JSet[TableCapability] = Collections.emptySet[TableCapability]()
        override def properties(): JMap[String, String]    = CreateLocationClaim.properties.get
      }
    } else super.loadTable(id)
}

class CreateLocationCatalogSpec extends IvmParitySpecBase("create-location-catalog") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map("spark.sql.catalog.location_catalog" -> classOf[CreateLocationClaimCatalog].getName)

  private val name     = TableIdentifier("n5_unregistered", Some("default"), Some("location_catalog"))
  private def location = new Path(warehouseDir, "reserved-target").toString
  private def unclaimed: Boolean =
    MvCommandHelper.unclaimedCreateData(spark, name, name, location, includeNested = true)

  it("accepts an unclaimed location in a non-current catalog without changing the current catalog") {
    unclaimed shouldBe true
    spark.catalog.currentCatalog() shouldBe "spark_catalog"
  }

  it("rejects equal and nested claims listed only in the target catalog, including another namespace") {
    sql("CREATE DATABASE IF NOT EXISTS n5_claims").collect()
    val target = new Path(location)
    try {
      Seq(target, new Path(target, "nested"), target.getParent).foreach { path =>
        CreateLocationClaim.properties = Some(Collections.singletonMap(TableCatalog.PROP_LOCATION, path.toString))
        unclaimed shouldBe false
      }
      CreateLocationClaim.properties = Some(
        Collections.singletonMap(TableCatalog.PROP_LOCATION, new Path(warehouseDir, "unrelated").toString)
      )
      unclaimed shouldBe true
    } finally CreateLocationClaim.properties = None
  }

  it("rechecks a table dropped during ownership discovery but propagates a still-listed lookup failure") {
    sql("CREATE DATABASE IF NOT EXISTS n5_claims").collect()
    val entry = Some(Collections.singletonMap(TableCatalog.PROP_LOCATION, location))
    try {
      CreateLocationClaim.properties = entry
      CreateLocationClaim.beforeLoad = Some(() => throw new NoSuchTableException("n5_claims", "foreign"))
      intercept[NoSuchTableException](unclaimed)
      CreateLocationClaim.beforeLoad = Some(() => {
        CreateLocationClaim.properties = None
        throw new NoSuchTableException("n5_claims", "foreign")
      })
      unclaimed shouldBe true
      CreateLocationClaim.properties shouldBe None
    } finally {
      CreateLocationClaim.beforeLoad = None
      CreateLocationClaim.properties = None
    }
  }

  it("refuses an inventory entry whose location cannot be established") {
    sql("CREATE DATABASE IF NOT EXISTS n5_claims").collect()
    try {
      CreateLocationClaim.properties = Some(Collections.emptyMap[String, String]())
      unclaimed shouldBe false
    } finally CreateLocationClaim.properties = None
  }

  it("does not confuse a root-namespace physical table with a same-named session temporary view") {
    sql("CREATE TEMP VIEW foreign AS SELECT 1 AS id").collect()
    try {
      CreateLocationClaim.rootNamespace = true
      CreateLocationClaim.properties = Some(Collections.singletonMap(TableCatalog.PROP_LOCATION, location))
      unclaimed shouldBe false
    } finally {
      CreateLocationClaim.properties = None
      CreateLocationClaim.rootNamespace = false
      spark.catalog.dropTempView("foreign")
    }
  }
}
