package org.openivm.spark.commands

import java.io.File

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.apache.spark.sql.delta.actions.{AddFile, Metadata}
import org.apache.spark.sql.types.{IntegerType, StructField, StructType}
import org.openivm.spark.common.{DeltaSourceChanges, FeatureGate, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Fabric documents and tunes a view's Delta tables without changing a row (#314): a table comment, a column comment,
  * the V-Order property, and an adaptive auto-compaction that rewrites every file and records
  * `delta.targetFileSize.adaptive` in the same OPTIMIZE commit. Turning deletion vectors off, a mitigation for
  * delta-io/delta#5662, and a CHECK constraint every row satisfies change no row either (#452). A refresh that applies
  * pending source changes across one of them keeps every ordinary view shape on its refresh path and exact. The same
  * commit with a schema, change feed or unknown property change still refuses.
  */
trait FabricTableChanges extends IvmParitySpecBase with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    // Open-source Delta accepts Fabric's V-Order key only as an arbitrary property.
    "spark.databricks.delta.allowArbitraryProperties.enabled" -> "true"
  )

  protected val hash  = "0123456789abcdef0123456789abcdef"
  protected val props = s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash')"

  protected def guarded(mv: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  protected def meta(mv: String): MvMetadata = MvCatalog.lookupStored(spark, TableIdentifier(mv)).get

  /** Fabric's adaptive auto-compaction, replicated: one OPTIMIZE (auto) commit that rewrites every file of `location`
    * with `dataChange=false` and records `delta.targetFileSize.adaptive` in a metaData action. `alter` changes that
    * metadata further.
    */
  protected def compaction(location: String, alter: Metadata => Metadata = identity): Long = {
    val log    = DeltaLog.forTable(spark, location)
    val before = log.update()
    val conf   = before.metadata.configuration.updated(DeltaSourceChanges.AdaptiveFileSize, "128m")
    val next   = alter(before.metadata.copy(configuration = conf))
    val txn    = log.startTransaction(None, None)
    txn.updateMetadata(next)
    val rows    = spark.read.format("delta").option("versionAsOf", before.version).load(location)
    val removed = before.allFiles.collect().toList.map(_.removeWithTimestamp(dataChange = false))
    val added   = txn.writeFiles(rows.coalesce(1)).collect { case f: AddFile => f.copy(dataChange = false) }
    added should not be empty
    txn.commit(removed ++ added, DeltaOperations.Optimize(Nil, auto = true))
  }

  protected def unknownProperty(m: Metadata): Metadata =
    m.copy(configuration = m.configuration.updated("delta.unclassified.setting", "true"))

  protected def feedOff(m: Metadata): Metadata =
    m.copy(configuration = m.configuration.updated("delta.enableChangeDataFeed", "false"))

  protected def requiredV(m: Metadata): Metadata =
    m.copy(schemaString = StructType(m.schema.fields.map { f =>
      if (f.name == "v") f.copy(nullable = false) else f
    }).json)

  protected def addedColumn(m: Metadata): Metadata =
    m.copy(schemaString = StructType(m.schema.fields :+ StructField("extra", IntegerType)).json)
}

/** A view: its name suffix, SQL over `{src}`, `{dim}` and the previous view of its group as `{parent}`, and a refresh
  * policy clause.
  */
private[commands] final case class Shape(key: String, body: String, policy: String = "")

object TargetReadNeutralScenarios {

  /** Aggregates and filtered projections under AUTO and STRICT. */
  val aggregates: Seq[Seq[Shape]] = Seq(
    Seq(Shape("agg", "SELECT g, COUNT(*) AS n, SUM(v) AS s FROM {src} GROUP BY g")),
    Seq(Shape("scal", "SELECT COUNT(*) AS n, SUM(v) AS s, MAX(v) AS m FROM {src}")),
    Seq(Shape("hav", "SELECT g, SUM(v) AS s FROM {src} GROUP BY g HAVING SUM(v) > 25")),
    Seq(Shape("proj", "SELECT id, g, v FROM {src} WHERE v > 15")),
    Seq(Shape("sproj", "SELECT id, g, v FROM {src} WHERE v > 15", "REFRESH POLICY INCREMENTAL STRICT"))
  )
}

abstract class TargetReadNeutralScenarios(family: String)
    extends IvmParitySpecBase(s"target-read-neutral-$family")
    with FabricTableChanges {

  /** Views created in order. A group of two is a chain: the second view reads the first. */
  protected def groups: Seq[Seq[Shape]]

  /** Whether the suite checks the read-neutral changes on its views. */
  protected def readNeutralCases: Boolean = true

  protected def target(mv: String): String = s"delta.`${meta(mv).location}`"

  /** Creates the sources and every view. Returns each view's name and the query it must equal. */
  protected def setup(p: String): Seq[(String, String)] = {
    sql(s"CREATE TABLE ${p}_src (id INT, g STRING, v INT, ts INT) USING DELTA")
    sql(s"INSERT INTO ${p}_src VALUES (1,'a',10,1),(2,'b',20,2),(3,'a',30,3),(4,'b',40,4),(5,'c',5,5)")
    sql(s"CREATE TABLE ${p}_dim (g STRING, label STRING) USING DELTA")
    sql(s"INSERT INTO ${p}_dim VALUES ('a','A'),('b','B'),('d','D')")
    def fill(body: String, parent: String): String =
      body.replace("{src}", s"${p}_src").replace("{dim}", s"${p}_dim").replace("{parent}", parent)
    groups.zipWithIndex.flatMap { case (group, i) =>
      group.foldLeft(Vector.empty[(String, String)]) { (made, shape) =>
        val name                 = s"${p}_${i}_${shape.key}"
        val (parent, parentRows) = made.lastOption.getOrElse(("", ""))
        sql(s"CREATE MATERIALIZED VIEW $name $props ${shape.policy} AS ${fill(shape.body, parent)}")
        made :+ (name -> fill(shape.body, s"($parentRows) parent"))
      }
    }
  }

  /** Round `n` of source changes: an insert of two rows, an update and a delete. */
  protected def change(p: String, n: Int): Unit = {
    val id = 10 * (n + 1)
    sql(s"INSERT INTO ${p}_src VALUES ($id,'a',${50 + n},$id),(${id + 1},'d',${8 + n},${id + 1})")
    sql(s"UPDATE ${p}_src SET v = v + 1 WHERE id = ${n + 1}")
    sql(s"DELETE FROM ${p}_src WHERE id = ${if (n == 0) 5 else 10 * n + 1}")
  }

  /** Applies round `n` and refreshes every view in creation order. Returns each refresh's outcome. */
  protected def refreshAll(p: String, views: Seq[(String, String)], n: Int): Seq[String] = {
    change(p, n)
    views.map { case (mv, rows) =>
      val outcome = guarded(mv)
      withClue(s"$mv after round $n: ")(assertMvCorrect(mv, rows))
      outcome
    }
  }

  private def statement(sqlText: String): (String, String) => Unit = { (mv, column) =>
    spark.sql(sqlText.replace("{table}", target(mv)).replace("{column}", column)).collect()
    ()
  }

  if (readNeutralCases)
    Seq[(String, (String, String) => Unit)](
      "table comment"  -> statement("ALTER TABLE {table} SET TBLPROPERTIES ('comment'='documented by an operator')"),
      "column comment" -> statement("ALTER TABLE {table} CHANGE COLUMN `{column}` COMMENT 'documented by an operator'"),
      "V-Order property" -> statement("ALTER TABLE {table} SET TBLPROPERTIES ('delta.parquet.vorder.enabled'='true')"),
      "adaptive auto-compaction" -> ((mv: String, _: String) => { compaction(meta(mv).location); () }),
      "deletion vector toggle" -> statement(
        "ALTER TABLE {table} SET TBLPROPERTIES ('delta.enableDeletionVectors'='false')"
      ),
      "CHECK constraint" -> statement(
        "ALTER TABLE {table} ADD CONSTRAINT trn_checked CHECK (`{column}` IS NULL OR `{column}` IS NOT NULL)"
      )
    ).zipWithIndex.foreach { case ((label, apply), i) =>
      it(s"keeps $family views on their refresh path across a $label on their own tables") {
        val p     = s"trn_${family}_$i"
        val views = setup(p)
        val paths = refreshAll(p, views, 0)
        views.foreach { case (mv, rows) =>
          val before = mvDataVersion(mv)
          apply(mv, spark.sql(rows).columns.head)
          withClue(s"$mv: ")(mvDataVersion(mv) should be > before)
        }
        refreshAll(p, views, 1) shouldBe paths
        refreshAll(p, views, 2) shouldBe paths
      }
    }
}

class TargetReadNeutralAggregateSpec extends TargetReadNeutralScenarios("agg") {
  override protected def groups: Seq[Seq[Shape]] = TargetReadNeutralScenarios.aggregates
}

class TargetContractRefusalSpec extends TargetReadNeutralScenarios("refusal") {
  override protected def groups: Seq[Seq[Shape]]   = TargetReadNeutralScenarios.aggregates
  override protected def readNeutralCases: Boolean = false
  // FULL rewrites the view's rows but never its public Delta schema, so it recovers only from a property change.
  private def refuses(p: String, views: Seq[(String, String)], recover: Boolean = true)(alter: String => Unit): Unit = {
    refreshAll(p, views, 0)
    views.foreach { case (mv, _) => alter(mv) }
    change(p, 1)
    views.foreach { case (mv, rows) =>
      withClue(s"$mv: ") {
        val before = meta(mv)
        val end    = mvDataVersion(mv)
        // A changed column is refused with its own reason and recovery.
        if (recover)
          intercept[DeltaInputRefresh.UnprovenTarget](guarded(mv)).reason shouldBe "target_maintenance_unproven"
        else intercept[DeltaInputRefresh.UnprovenTarget](guarded(mv)).reason shouldBe "target_contract_changed"
        meta(mv) shouldBe before
        mvDataVersion(mv) shouldBe end
        if (recover) {
          sql(s"ALTER MATERIALIZED VIEW $mv SET REFRESH POLICY FULL")
          guarded(mv)
          assertMvCorrect(mv, rows)
        }
      }
    }
  }

  it("still refuses a delta property no classifier knows, and SET REFRESH POLICY FULL recovers the view") {
    val p = "trn_refusal_unknown"
    refuses(p, setup(p)) { mv =>
      spark.sql(s"ALTER TABLE ${target(mv)} SET TBLPROPERTIES ('delta.unclassified.setting'='true')").collect()
      ()
    }
  }

  Seq[(String, Metadata => Metadata, Boolean)](
    ("an unknown property", unknownProperty, true),
    ("a change feed toggle", feedOff, true),
    ("an added column", addedColumn, false)
  ).zipWithIndex.foreach { case ((label, alter, recover), i) =>
    it(s"refuses an adaptive auto-compaction of a view's own table that also carries $label") {
      val p = s"trn_refusal_mixed_$i"
      refuses(p, setup(p), recover)(mv => { compaction(meta(mv).location, alter); () })
    }
  }
}

class TargetReadNeutralWindowSpec extends TargetReadNeutralScenarios("win") {
  override protected def groups: Seq[Seq[Shape]] = Seq(
    Seq(Shape("rn", "SELECT id, g, v, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn FROM {src}")),
    Seq(Shape("rank", "SELECT id, g, v, RANK() OVER (PARTITION BY g ORDER BY v) AS r FROM {src}")),
    Seq(
      Shape(
        "rn1",
        "SELECT id, g, v FROM (SELECT id, g, v, ROW_NUMBER() OVER (PARTITION BY g ORDER BY ts DESC, id) AS rn " +
          "FROM {src}) t WHERE rn = 1"
      )
    ),
    Seq(Shape("lag", "SELECT id, g, v, LAG(v) OVER (PARTITION BY g ORDER BY id) AS pv FROM {src}")),
    Seq(
      Shape(
        "rsum",
        "SELECT id, g, SUM(v) OVER (PARTITION BY g ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) " +
          "AS rs FROM {src}"
      )
    ),
    Seq(Shape("cume", "SELECT id, g, CUME_DIST() OVER (PARTITION BY g ORDER BY v) AS cd FROM {src}"))
  )
}

class TargetReadNeutralJoinSpec extends TargetReadNeutralScenarios("join") {
  override protected def groups: Seq[Seq[Shape]] = Seq(
    Seq(Shape("ij", "SELECT s.id, s.v, d.label FROM {src} s JOIN {dim} d ON s.g = d.g")),
    Seq(Shape("lj", "SELECT s.id, s.v, d.label FROM {src} s LEFT JOIN {dim} d ON s.g = d.g")),
    Seq(Shape("fj", "SELECT s.id, s.v, d.g AS dg, d.label FROM {src} s FULL OUTER JOIN {dim} d ON s.g = d.g"))
  )
}

class TargetReadNeutralChainSpec extends TargetReadNeutralScenarios("chain") {
  override protected def groups: Seq[Seq[Shape]] = Seq(
    Seq(
      Shape("p", "SELECT g, SUM(v) AS s, COUNT(*) AS n FROM {src} GROUP BY g"),
      Shape("c", "SELECT g, s FROM {parent} WHERE s > 30")
    ),
    Seq(
      Shape("p", "SELECT id, g, v FROM {src} WHERE v > 15"),
      Shape("c", "SELECT id, g, v, ROW_NUMBER() OVER (PARTITION BY g ORDER BY id) AS rn FROM {parent}")
    )
  )
}

class RelationLocalInputCompactionSpec
    extends IvmParitySpecBase("relation-local-input-compaction")
    with FabricTableChanges {

  private val options = " WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')"

  /** STRICT relation-local views over `src`, each with the query it must equal. */
  private def setup(p: String): (String, Seq[(String, String)]) = {
    val src = s"${p}_src"
    sql(s"CREATE TABLE $src (id INT, g STRING, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,'a',10),(2,'b',20),(3,'a',30)")
    val views = Seq(
      s"${p}_proj" -> s"SELECT id, g, v FROM $src",
      s"${p}_agg"  -> s"SELECT g, SUM(v) AS s, COUNT(*) AS n FROM $src"
    ).map { case (mv, rows) =>
      val group = if (mv.endsWith("_agg")) " GROUP BY g" else ""
      sql(s"CREATE MATERIALIZED VIEW $mv $props REFRESH POLICY INCREMENTAL STRICT AS $rows$options$group")
      mv -> (rows + group)
    }
    (src, views)
  }

  private def location(table: String): String =
    spark.sessionState.catalog.getTableMetadata(TableIdentifier(table)).location.toString

  it("keeps relation-local views incremental across Fabric's adaptive auto-compaction of their input") {
    val (src, views) = setup("rlc_ok")
    Seq("(4,'b',40),(5,'c',5)", "(6,'a',60)").foreach { rows =>
      compaction(location(src))
      sql(s"INSERT INTO $src VALUES $rows")
      views.foreach { case (mv, query) =>
        withClue(s"$mv: ") {
          guarded(mv) shouldBe "incremental_executed"
          assertMvCorrect(mv, query)
        }
      }
    }
  }

  Seq[(String, Metadata => Metadata)](
    "an unknown property"   -> unknownProperty,
    "a change feed toggle"  -> feedOff,
    "a read column changed" -> requiredV
  ).zipWithIndex.foreach { case ((label, alter), i) =>
    it(s"refuses a relation-local input whose adaptive auto-compaction also carries $label") {
      val (src, views) = setup(s"rlc_mixed_$i")
      compaction(location(src), alter)
      sql(s"INSERT INTO $src VALUES (4,'b',40)")
      views.foreach { case (mv, _) =>
        withClue(s"$mv: ") {
          val before = meta(mv)
          intercept[Exception](guarded(mv))
          meta(mv) shouldBe before
        }
      }
    }
  }
}

class PersistDocsHookSpec extends IvmParitySpecBase("persist-docs-hook") with FabricTableChanges {

  // dbt-fabricspark runs a model with `+post-hook: "{% do persist_docs(this, model) %}"` as a plain REFRESH followed
  // by this comment on the view's own table, every run. The documentation changes from v1 to v2 at the third run.
  it("keeps a dbt model exact when its persist_docs post-hook comments a column after every refresh") {
    val query = "SELECT id, g, v FROM pdh_src WHERE v > 5"
    sql("CREATE TABLE pdh_src (id INT, g STRING, v INT) USING DELTA")
    sql("INSERT INTO pdh_src VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30), (4, 'b', 40), (5, 'a', 50)")
    sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS pdh_mv $props AS $query")
    def hook(version: String): Unit =
      spark.sql(s"alter table pdh_mv change column v comment 'Amount ($version)'").collect()
    hook("v1")
    assertMvCorrect("pdh_mv", query)
    Seq(
      "v1" -> Seq(
        "UPDATE pdh_src SET v = v + 1 WHERE id = 2",
        "INSERT INTO pdh_src VALUES (10, 'a', 100)",
        "DELETE FROM pdh_src WHERE id = 4"
      ),
      "v2" -> Seq("INSERT INTO pdh_src VALUES (11, 'b', 30)", "UPDATE pdh_src SET g = 'b' WHERE id = 1"),
      "v2" -> Seq("DELETE FROM pdh_src WHERE id = 3", "INSERT INTO pdh_src VALUES (12, 'a', 7)"),
      "v2" -> Seq("INSERT INTO pdh_src VALUES (13, 'b', 50)")
    ).zipWithIndex.foreach { case ((docs, dml), run) =>
      dml.foreach(statement => sql(statement))
      val before = meta("pdh_mv").lastVersion
      withClue(s"dbt run ${run + 2}: ") {
        refreshMv("pdh_mv")
        meta("pdh_mv").lastVersion should be > before
        assertMvCorrect("pdh_mv", query)
      }
      hook(docs)
    }
  }
}
