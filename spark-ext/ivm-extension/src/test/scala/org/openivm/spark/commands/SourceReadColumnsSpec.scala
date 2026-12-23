package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.util.UUID

/** The source columns a view's result depends on (#319): what Spark's column pruning keeps, never more than an
  * operator references.
  */
class SourceReadColumnsSpec extends AnyFunSpec with Matchers with BeforeAndAfterAll {

  private val warehouse           = new File(s"target/test-warehouse-src-read-${UUID.randomUUID().toString.take(8)}")
  private var spark: SparkSession = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    warehouse.mkdirs()
    spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("openivm-spark-SourceReadColumnsSpec")
      .config("spark.sql.warehouse.dir", warehouse.getAbsolutePath)
      .config("spark.ui.enabled", "false")
      .getOrCreate()
    spark.sql("CREATE TABLE srcol_t (id INT, g STRING, v INT, note STRING, tags ARRAY<STRING>) USING parquet")
    spark.sql("CREATE TABLE srcol_u (id INT, g STRING, w INT, note STRING) USING parquet")
  }

  override def afterAll(): Unit =
    try {
      if (spark != null) {
        spark.stop()
        SparkSession.clearActiveSession()
        SparkSession.clearDefaultSession()
      }
      deleteDir(warehouse)
    } finally super.afterAll()

  private def deleteDir(file: File): Unit = {
    if (file.isDirectory) Option(file.listFiles()).toSeq.flatten.foreach(deleteDir)
    file.delete()
    ()
  }

  private def read(query: String): Map[String, Set[String]] = {
    val analyzed   = spark.sql(query).queryExecution.analyzed
    val read       = SourceReadColumns.of(analyzed)
    val referenced = SourceReadColumns.referenced(analyzed)
    read.foreach { case (source, names) =>
      withClue(s"$source in $query reads $names, beyond ${referenced(source)}: ") {
        names.subsetOf(referenced(source)) shouldBe true
      }
    }
    read.map { case (source, names) => source.split('.').last -> names }
  }

  it("drops the columns a SELECT * in a CTE or a subquery brings in that nothing above uses") {
    read(
      "WITH source AS (SELECT * FROM srcol_t), renamed AS (SELECT id, g, v FROM source) " +
        "SELECT g, COUNT(*) AS n, SUM(v) AS s FROM renamed GROUP BY g"
    ) shouldBe Map("srcol_t" -> Set("g", "v"))
    read("SELECT g, SUM(v) AS s FROM (SELECT * FROM srcol_t) q GROUP BY g") shouldBe Map("srcol_t" -> Set("g", "v"))
    read("SELECT COUNT(*) AS n FROM (SELECT * FROM srcol_t) q") shouldBe Map("srcol_t" -> Set.empty[String])
    read("WITH source AS (SELECT *, upper(note) AS loud FROM srcol_t) SELECT id FROM source WHERE loud = 'X'") shouldBe
      Map("srcol_t" -> Set("id", "note"))
  }

  it("reads every column a SELECT * reaches the output, a whole-row operator or a join condition with") {
    val all = Set("id", "g", "v", "note", "tags")
    read("WITH source AS (SELECT * FROM srcol_t) SELECT * FROM source WHERE v > 1") shouldBe Map("srcol_t" -> all)
    read(
      "WITH source AS (SELECT * FROM srcol_t) SELECT g, COUNT(*) AS n FROM (SELECT DISTINCT * FROM source) d GROUP BY g"
    ) shouldBe
      Map("srcol_t" -> all)
    read("SELECT g FROM (SELECT id, g, note FROM srcol_t EXCEPT SELECT id, g, note FROM srcol_u) d") shouldBe
      Map("srcol_t" -> Set("id", "g", "note"), "srcol_u" -> Set("id", "g", "note"))
    read("SELECT a.v FROM (SELECT * FROM srcol_t) a NATURAL JOIN (SELECT * FROM srcol_u) b") shouldBe
      Map("srcol_t" -> Set("id", "g", "v", "note"), "srcol_u" -> Set("id", "g", "note"))
  }

  it("follows CTE references and UNION ALL branches column by column, and UNION by whole rows") {
    read(
      "WITH s AS (SELECT * FROM srcol_t) SELECT a.g, b.v FROM s a JOIN s b ON a.id = b.id"
    ) shouldBe Map("srcol_t" -> Set("id", "g", "v"))
    read("SELECT g FROM (SELECT id, g, note FROM srcol_t UNION ALL SELECT id, g, note FROM srcol_u) x") shouldBe
      Map("srcol_t" -> Set("g"), "srcol_u" -> Set("g"))
    read("SELECT g FROM (SELECT id, g, note FROM srcol_t UNION SELECT id, g, note FROM srcol_u) x") shouldBe
      Map("srcol_t" -> Set("id", "g", "note"), "srcol_u" -> Set("id", "g", "note"))
  }

  it("keeps window, aggregate, generator and subquery inputs only when their results are used") {
    val window = "SELECT id, g, ROW_NUMBER() OVER (PARTITION BY g ORDER BY v) AS rn FROM srcol_t"
    read(s"SELECT id, rn FROM ($window) w") shouldBe Map("srcol_t" -> Set("id", "g", "v"))
    read(s"SELECT id FROM ($window) w") shouldBe Map("srcol_t" -> Set("id"))
    read("SELECT g FROM (SELECT g, MAX(note) AS m, SUM(v) AS s FROM srcol_t GROUP BY g) a") shouldBe
      Map("srcol_t" -> Set("g"))
    read("SELECT id FROM (SELECT * FROM srcol_t) q LATERAL VIEW explode(tags) e AS tag") shouldBe
      Map("srcol_t" -> Set("id", "tags"))
    read("SELECT id FROM (SELECT id, (SELECT MAX(w) FROM srcol_u) AS top FROM srcol_t) q") shouldBe
      Map("srcol_t" -> Set("id"), "srcol_u" -> Set.empty[String])
    read(
      "SELECT id, top FROM (SELECT id, (SELECT MAX(w) FROM srcol_u u WHERE u.g = t.g) AS top FROM srcol_t t) q"
    ) shouldBe
      Map("srcol_t" -> Set("id", "g"), "srcol_u" -> Set("g", "w"))
  }
}
