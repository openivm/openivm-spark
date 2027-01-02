package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, DataFrame}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}

/** A keyed replace keeps deletion vectors, even for a changed key that is NULL in every column. Turning them off for
  * every nullable key made Delta copy each file a repair touched: a view's whole file for the keys of 10 dimension rows.
  */
class KeyedReplaceDeletionVectorsCdfSpec extends IvmParitySpecBase("keyed-replace-dv") with CdfMode {
  // The suite default turns MERGE metrics off; they are what this spec measures.
  override protected def extraSparkConf: Map[String, String] =
    Map("spark.databricks.delta.history.metricsEnabled" -> "true")

  // 20,000 rows keyed by two nullable columns; the key of row 3 is NULL in one column.
  private val stored =
    "SELECT IF(id = 3, NULL, CAST(id % 2 AS STRING)) AS g, " +
      "DATE_ADD(DATE '2026-01-01', CAST(id % 1000 AS INT)) AS d, CAST(id AS INT) AS v FROM range(20000)"
  private val changed = "d < DATE '2026-01-11'"

  /** A view's table, written as one file. */
  private def target(name: String): String = {
    spark.sql(
      s"CREATE TABLE $name (g STRING, d DATE, v INT) USING DELTA " +
        "TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')"
    )
    spark.sql(s"INSERT INTO $name $stored")
    name
  }

  private def collected(df: DataFrame): DataFrame = spark.createDataFrame(df.collectAsList(), df.schema)

  /** Replaces the rows of the ten changed dates in one keyed replace and returns its MERGE metrics. */
  private def replace(name: String, allNull: Boolean): Map[String, Long] = {
    val nullKey = if (allNull) " UNION ALL SELECT CAST(NULL AS STRING), CAST(NULL AS DATE)" else ""
    val nullRow = if (allNull) " UNION ALL SELECT CAST(NULL AS STRING), CAST(NULL AS DATE), -1" else ""
    val keys    = collected(spark.sql(s"SELECT DISTINCT g, d FROM $name WHERE $changed$nullKey"))
    val rows    = collected(spark.sql(s"SELECT g, d, v + 1 AS v FROM $name WHERE $changed$nullRow"))
    CommandLocalState.withDmlBypass(WindowActiveKeys.replaceKeys(name, keys, rows))
    val last = spark.sql(s"DESCRIBE HISTORY $name LIMIT 1").head()
    last.getAs[String]("operation") shouldBe "MERGE"
    last.getAs[Map[String, String]]("operationMetrics").map { case (metric, value) => metric -> value.toLong }
  }

  private val replaced = s"SELECT g, d, v + IF($changed, 1, 0) AS v FROM ($stored)"

  private def deletionVectors(table: String): Long = {
    val location = spark.sessionState.catalog.getTableMetadata(TableIdentifier(table)).location.toString
    DeltaLog.forTable(spark, location).update().allFiles.where("deletionVector IS NOT NULL").count()
  }

  it("keeps deletion vectors when replacing the keys of ten dimension rows") {
    val name = target("krdv_kept")
    // 200 rows under 11 keys: ten dates in their group, and (NULL, 2026-01-04) for row 3.
    val metrics = replace(name, allNull = false)
    withClue(metrics) {
      metrics("numTargetRowsCopied") shouldBe 0L
      metrics("numTargetRowsInserted") shouldBe 200L
    }
    assertMvCorrect(name, replaced)
  }

  it("marks the stored rows of a key that is NULL in only one column with deletion vectors") {
    // The keys and rows are read back from Delta, so every key column is nullable.
    spark.sql(
      "CREATE TABLE krdv_half (a STRING, b INT, v INT) USING DELTA " +
        "TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')"
    )
    spark.sql("INSERT INTO krdv_half VALUES ('x', 1, 10), ('x', 2, 20), ('y', 1, 30), (NULL, 3, 40)")
    spark.sql("CREATE TABLE krdv_half_keys (a STRING, b INT) USING DELTA")
    spark.sql("INSERT INTO krdv_half_keys VALUES ('x', 1), (NULL, 3)")
    spark.sql("CREATE TABLE krdv_half_rows (a STRING, b INT, v INT) USING DELTA")
    spark.sql("INSERT INTO krdv_half_rows VALUES ('x', 1, 11), (NULL, 3, 41)")
    CommandLocalState.withDmlBypass {
      WindowActiveKeys.replaceKeys("krdv_half", spark.table("krdv_half_keys"), spark.table("krdv_half_rows"))
    }
    deletionVectors("krdv_half") should be > 0L
    assertMvCorrect(
      "krdv_half",
      "SELECT * FROM VALUES ('x', 1, 11), ('x', 2, 20), ('y', 1, 30), (NULL, 3, 41) AS t(a, b, v)"
    )
  }

  it("keeps deletion vectors for a key that is NULL in every column") {
    val name = target("krdv_null")
    // The table holds no (NULL, NULL) row, so that key's delete marker would match nothing and is not sent.
    val first = replace(name, allNull = true)
    withClue(first) {
      first("numTargetRowsCopied") shouldBe 0L
      first("numTargetRowsInserted") shouldBe 201L
    }
    assertMvCorrect(name, s"$replaced UNION ALL SELECT NULL, NULL, -1")
    // Now it holds one, which the marker deletes before the row is inserted again.
    val second = replace(name, allNull = true)
    withClue(second) {
      second("numTargetRowsCopied") shouldBe 0L
      second("numTargetRowsDeleted") shouldBe 201L
    }
    assertMvCorrect(name, s"SELECT g, d, v + IF($changed, 2, 0) AS v FROM ($stored) UNION ALL SELECT NULL, NULL, -1")
  }

  it("releases its private repair views after a planning failure while an unrelated cache is loading") {
    spark.sql("CREATE TABLE krdv_busy (k INT, v INT) USING DELTA")
    val keys    = spark.sql("SELECT 1 AS k")
    val rows    = spark.sql("SELECT 1 AS k, 2 AS absent_column")
    val cached  = spark.range(8).toDF("krdv_cached_id").cache()
    val entered = new CountDownLatch(1)
    val resume  = new CountDownLatch(1)
    val workers = Executors.newFixedThreadPool(2)
    try {
      val builder = cached.queryExecution.withCachedData.collectFirst { case relation: InMemoryRelation =>
        relation.cacheBuilder
      }.get
      builder.cachedColumnBuffers
      val loading = workers.submit(new Runnable {
        override def run(): Unit = builder.synchronized {
          entered.countDown()
          require(resume.await(30, TimeUnit.SECONDS), "cache builder was not released")
        }
      })
      entered.await(10, TimeUnit.SECONDS) shouldBe true
      workers
        .submit(new Runnable {
          override def run(): Unit = {
            intercept[AnalysisException] {
              CommandLocalState.withDmlBypass(WindowActiveKeys.replaceKeys("krdv_busy", keys, rows))
            }
            ()
          }
        })
        .get(3, TimeUnit.SECONDS)
      spark.sessionState.catalog.listLocalTempViews("openivm_keys_*") shouldBe empty
      spark.sessionState.catalog.listLocalTempViews("openivm_rows_*") shouldBe empty
      loading.isDone shouldBe false
    } finally {
      resume.countDown()
      workers.shutdown()
      workers.awaitTermination(30, TimeUnit.SECONDS)
      cached.unpersist()
    }
  }
}
