package org.openivm.spark.commands

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, V2WriteCommand}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.catalog.DeltaTableV2
import org.apache.spark.sql.delta.files.TahoeFileIndex
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParityMode, IvmParitySpecBase}

/** #331: an incremental refresh of a join projection publishes its delete and its insert in one commit. Each refresh
  * adds exactly one version to the view's table, and every version holds the view's rows as of a refresh, so a
  * reader of the table, or of the public view over a backed one, never sees a refresh half applied.
  */
abstract class ProjectionSingleCommitScenarios(slug: String) extends IvmParitySpecBase(slug) {
  self: IvmParityMode =>
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.extensions" -> ("io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions," +
      classOf[SecondViewWriteExtension].getName)
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  protected def sources(p: String): Unit = {
    sql(s"CREATE TABLE ${p}_src (id INT, g STRING, v INT, owner STRING, site INT) USING DELTA")
    sql(
      s"INSERT INTO ${p}_src VALUES (1, 'a', 10, 'x', 1), (2, 'b', 20, 'y', 2), (3, 'a', 30, 'x', 1), (4, 'b', 40, 'y', 3)"
    )
    sql(s"CREATE TABLE ${p}_lkp (id STRING, tag STRING, region INT) USING DELTA")
    sql(s"INSERT INTO ${p}_lkp VALUES ('x', 'X', 10), ('y', 'Y', 20)")
    sql(s"CREATE TABLE ${p}_site (id INT, site_name STRING) USING DELTA")
    sql(s"INSERT INTO ${p}_site VALUES (1, 's1'), (2, 's2')")
    sql(s"CREATE TABLE ${p}_region (id INT, region_name STRING) USING DELTA")
    sql(s"INSERT INTO ${p}_region VALUES (10, 'r10'), (20, 'r20')")
  }

  /** Insert-only, then updates, deletes and inserts, lookup changes, and a NULL join key no stored row has, applied
    * together with a change to stored rows.
    */
  protected def rounds(p: String): Seq[Seq[String]] = Seq(
    Seq(s"INSERT INTO ${p}_src VALUES (5, 'a', 50, 'y', 2)"),
    Seq(
      s"UPDATE ${p}_src SET v = v + 1 WHERE id = 2",
      s"DELETE FROM ${p}_src WHERE id = 3",
      s"INSERT INTO ${p}_src VALUES (6, 'b', 60, 'x', 1)"
    ),
    Seq(s"UPDATE ${p}_lkp SET tag = 'Y2' WHERE id = 'y'"),
    Seq(s"INSERT INTO ${p}_src VALUES (7, 'c', 70, NULL, NULL)", s"UPDATE ${p}_src SET v = v + 1 WHERE id = 1"),
    Seq(s"DELETE FROM ${p}_src WHERE id = 7", s"DELETE FROM ${p}_lkp WHERE id = 'x'"),
    Seq(s"INSERT INTO ${p}_lkp VALUES ('x', 'X3', 10)")
  )

  /** The rows of `query` now, kept when the sources change later. */
  private def frozen(query: String): DataFrame = {
    val rows = spark.sql(query)
    spark.createDataFrame(spark.sparkContext.parallelize(rows.collect().toSeq, 1), rows.schema)
  }

  /** Creates each view under AUTO and INCREMENTAL STRICT, then applies each round and refreshes every view. With
    * `watch`, a reader queries each public view while it refreshes and must see only its rows before or after, and a
    * write into the view's table after a commit has landed on it in the same refresh fails.
    */
  protected def publishesEachRefreshOnce(
      queries: Seq[(String, String)],
      rounds: Seq[Seq[String]],
      backed: String => Boolean = _ => true,
      refreshType: String = "SIMPLE_PROJECTION",
      watch: Boolean = false
  ): Unit = {
    val views = for {
      (name, query)    <- queries
      (suffix, policy) <- Seq("auto" -> "", "strict" -> " REFRESH POLICY INCREMENTAL STRICT")
    } yield (s"${name}_$suffix", policy, query)
    views.foreach { case (mv, policy, query) =>
      sql(
        s"CREATE MATERIALIZED VIEW $mv " +
          s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash')$policy AS $query"
      )
      val meta = MvCatalog.lookupStored(spark, TableIdentifier(mv)).get
      withClue(s"$mv: ") {
        meta.refreshTypeName shouldBe refreshType
        meta.usesBackingDataTable shouldBe backed(mv)
      }
    }
    rounds.zipWithIndex.foreach { case (statements, round) =>
      statements.foreach(sql)
      views.foreach { case (mv, _, query) =>
        val expected                            = frozen(query)
        val columns                             = expected.columns.toSeq.map(c => s"`$c`")
        val before                              = mvDataVersion(mv)
        def shown(rows: DataFrame): Seq[String] = rows.collect().map(_.toString).sorted.toSeq
        val read                                = s"SELECT ${columns.mkString(", ")} FROM $mv"
        val prior                               = if (watch) shown(spark.sql(read)) else Nil
        val seen                                = scala.collection.mutable.ArrayBuffer.empty[Seq[String]]
        val stop                                = new java.util.concurrent.atomic.AtomicBoolean(false)
        val reader =
          if (!watch) None
          else
            Some(
              new Thread(() =>
                while (!stop.get()) {
                  seen += scala.util.Try(shown(spark.sql(read))).fold(e => Seq(s"failed: $e"), identity)
                  Thread.sleep(20)
                }
              )
            )
        reader.foreach(_.start())
        if (watch) SecondViewWrite.armed = Some((mv, mvDataLocation(mv), before))
        val outcome =
          try sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")
          finally {
            SecondViewWrite.armed = None
            stop.set(true)
            reader.foreach(_.join())
          }
        val after = mvDataVersion(mv)
        withClue(s"$mv after round ${round + 1}: ") {
          if (watch) {
            seen.isEmpty shouldBe false
            seen.foreach(rows => Seq(prior, shown(expected)) should contain(rows))
          }
          (before + 1 to after).foreach { version =>
            val visible =
              spark.read.format("delta").option("versionAsOf", version).load(mvDataLocation(mv)).selectExpr(columns: _*)
            withClue(s"version $version: ") {
              visible.exceptAll(expected).count() shouldBe 0L
              expected.exceptAll(visible).count() shouldBe 0L
            }
          }
          if (Set("no_pending_deltas", "cdf_net_zero_skip").contains(outcome)) after shouldBe before
          else {
            outcome shouldBe "incremental_executed"
            after shouldBe before + 1
          }
          assertMvCorrect(mv, query)
        }
      }
    }
  }
}

class LeftJoinSingleCommitCdfSpec extends ProjectionSingleCommitScenarios("left-join-single-commit") with CdfMode {

  it("publishes each two-way left join refresh in one commit") {
    sources("c331l")
    publishesEachRefreshOnce(
      Seq("c331l_mv" -> "SELECT d.id, d.g, d.v, l.tag FROM c331l_src d LEFT JOIN c331l_lkp l ON d.owner = l.id"),
      rounds("c331l")
    )
  }

  it("publishes four-source left join stars and chains in one commit through their backed views") {
    sources("c331s")
    publishesEachRefreshOnce(
      Seq(
        "c331s_star" -> ("SELECT d.id, d.g, d.v, l.tag, s.site_name, r.region_name FROM c331s_src d " +
          "LEFT JOIN c331s_lkp l ON d.owner = l.id LEFT JOIN c331s_site s ON d.site = s.id " +
          "LEFT JOIN c331s_region r ON d.site * 10 = r.id"),
        "c331s_chain" -> ("SELECT d.id, d.v, l.tag, s.site_name, r.region_name FROM c331s_src d " +
          "LEFT JOIN c331s_lkp l ON d.owner = l.id LEFT JOIN c331s_site s ON d.site = s.id " +
          "LEFT JOIN c331s_region r ON l.region = r.id")
      ),
      rounds("c331s")
    )
  }

  it("publishes a filtered left join and a CASE over its lookup in one commit") {
    sources("c331w")
    publishesEachRefreshOnce(
      Seq(
        "c331w_where" -> "SELECT d.id, d.v, l.tag FROM c331w_src d LEFT JOIN c331w_lkp l ON d.owner = l.id WHERE d.v > 15",
        "c331w_case" -> ("SELECT d.id, CASE WHEN l.tag IS NULL THEN 'none' ELSE l.tag END AS tag " +
          "FROM c331w_src d LEFT JOIN c331w_lkp l ON d.owner = l.id")
      ),
      rounds("c331w")
    )
  }
}

class OuterJoinSingleCommitCdfSpec extends ProjectionSingleCommitScenarios("outer-join-single-commit") with CdfMode {

  it("publishes full outer join refreshes in one commit, insert-only rounds included") {
    sources("c331f")
    publishesEachRefreshOnce(
      Seq("c331f_mv" -> "SELECT d.id, d.v, l.tag FROM c331f_src d FULL OUTER JOIN c331f_lkp l ON d.owner = l.id"),
      rounds("c331f")
    )
  }

  it("publishes a refresh in one commit when one stored row holds two of its keys") {
    // The lookup-only row has a NULL left key and the right key 'z'. Round 1 adds a NULL owner and changes 'z', so
    // that row holds two affected keys. Round 2 changes one key of one row.
    sql("CREATE TABLE c331n_src (id INT, v INT, owner STRING) USING DELTA")
    sql("INSERT INTO c331n_src VALUES (1, 10, 'x'), (2, 20, 'y')")
    sql("CREATE TABLE c331n_lkp (id STRING, tag STRING) USING DELTA")
    sql("INSERT INTO c331n_lkp VALUES ('x', 'X'), ('z', 'Z')")
    publishesEachRefreshOnce(
      Seq("c331n_mv" -> "SELECT d.id, d.v, l.tag FROM c331n_src d FULL OUTER JOIN c331n_lkp l ON d.owner = l.id"),
      Seq(
        Seq("INSERT INTO c331n_src VALUES (3, 30, NULL)", "UPDATE c331n_lkp SET tag = 'Z2' WHERE id = 'z'"),
        Seq("UPDATE c331n_src SET v = 11 WHERE id = 1")
      ),
      watch = true
    )
  }

  it("publishes LEFT then FULL OUTER and FULL OUTER then FULL OUTER chains in one commit") {
    Seq("c331lf", "c331ff").foreach { p =>
      Seq(
        1 -> "(1, 1, 1), (2, 2, 1), (3, 3, 2)",
        2 -> "(11, 1, 1), (12, 2, 2), (13, 4, 2)",
        3 -> "(21, 1, 1), (22, 5, 2), (23, 6, 3)"
      ).foreach { case (n, rows) =>
        sql(s"CREATE TABLE ${p}_t$n (id INT, k INT, g INT) USING DELTA")
        sql(s"INSERT INTO ${p}_t$n VALUES $rows")
      }
    }
    def chain(p: String, first: String, on: String) =
      s"SELECT t1.id AS a, t2.id AS b, t3.id AS c FROM ${p}_t1 t1 $first ${p}_t2 t2 ON t1.k = t2.k " +
        s"FULL OUTER JOIN ${p}_t3 t3 ON $on"
    // As in FullOuterJoinChainScenarios: appends, then join key updates, then deletes on every source.
    def round(statements: String => Seq[String]) = Seq("c331lf", "c331ff").flatMap(statements)
    publishesEachRefreshOnce(
      Seq(
        "c331lf_mv" -> chain("c331lf", "LEFT JOIN", "t3.g = t2.g"),
        "c331ff_mv" -> chain("c331ff", "FULL OUTER JOIN", "t3.k = t1.k")
      ),
      Seq(
        round(p =>
          Seq(
            s"INSERT INTO ${p}_t1 VALUES (4, 4, 3), (5, 9, 9)",
            s"INSERT INTO ${p}_t2 VALUES (14, 3, 3)",
            s"INSERT INTO ${p}_t3 VALUES (24, 2, 2), (25, 9, 9)"
          )
        ),
        round(p =>
          Seq(
            s"UPDATE ${p}_t2 SET g = 3 WHERE id = 12",
            s"UPDATE ${p}_t1 SET k = 2 WHERE id = 3",
            s"UPDATE ${p}_t3 SET g = 1, k = 4 WHERE id = 23"
          )
        ),
        round(p =>
          Seq(
            s"DELETE FROM ${p}_t3 WHERE id = 21",
            s"DELETE FROM ${p}_t1 WHERE id = 2",
            s"DELETE FROM ${p}_t2 WHERE id = 11"
          )
        )
      )
    )
  }

  it("publishes a FULL OUTER JOIN of a view with a table in one commit") {
    Seq(
      1 -> "(1, 1, 1), (2, 2, 1), (3, 3, 2)",
      2 -> "(11, 1, 1), (12, 2, 2), (13, 4, 2)",
      3 -> "(21, 1, 1), (22, 5, 2), (23, 6, 3)"
    ).foreach { case (n, rows) =>
      sql(s"CREATE TABLE c331v_t$n (id INT, k INT, g INT) USING DELTA")
      sql(s"INSERT INTO c331v_t$n VALUES $rows")
    }
    publishesEachRefreshOnce(
      Seq(
        "c331v_f2" -> "SELECT t1.id AS a, t2.id AS b FROM c331v_t1 t1 FULL OUTER JOIN c331v_t2 t2 ON t1.k = t2.k",
        "c331v_f2f" -> "SELECT x.a, x.b, t3.id AS c FROM c331v_f2_auto x FULL OUTER JOIN c331v_t3 t3 ON t3.id = x.b + 10"
      ),
      Seq(
        Seq(
          "INSERT INTO c331v_t1 VALUES (4, 4, 3), (5, 9, 9)",
          "INSERT INTO c331v_t2 VALUES (14, 3, 3)",
          "INSERT INTO c331v_t3 VALUES (24, 2, 2), (25, 9, 9)"
        ),
        Seq(
          "UPDATE c331v_t2 SET g = 3 WHERE id = 12",
          "UPDATE c331v_t1 SET k = 2 WHERE id = 3",
          "UPDATE c331v_t3 SET g = 1, k = 4 WHERE id = 23"
        ),
        Seq(
          "DELETE FROM c331v_t3 WHERE id = 21",
          "DELETE FROM c331v_t1 WHERE id = 2",
          "DELETE FROM c331v_t2 WHERE id = 11"
        ),
        Seq("INSERT INTO c331v_t2 VALUES (15, 9, 9)"),
        Seq("DELETE FROM c331v_t1 WHERE id = 5")
      ),
      backed = mv => !mv.startsWith("c331v_f2f"),
      watch = true
    )
  }

  it("publishes right join refreshes in one commit") {
    sources("c331r")
    publishesEachRefreshOnce(
      Seq("c331r_mv" -> "SELECT d.id, d.v, l.tag FROM c331r_lkp l RIGHT JOIN c331r_src d ON d.owner = l.id"),
      rounds("c331r")
    )
  }

  it("keeps filtered projections and inner joins at one commit") {
    sources("c331c")
    publishesEachRefreshOnce(
      Seq(
        "c331c_proj" -> "SELECT id, g, v FROM c331c_src WHERE v > 15",
        "c331c_inner" -> ("SELECT d.id, d.v, l.tag, s.site_name FROM c331c_src d JOIN c331c_lkp l ON d.owner = l.id " +
          "JOIN c331c_site s ON d.site = s.id")
      ),
      rounds("c331c"),
      backed = _ => false
    )
  }
}

/** A group recompute deletes its affected groups and inserts their recomputed rows in one commit, under AUTO and
  * INCREMENTAL STRICT.
  */
class GroupRecomputeSingleCommitCdfSpec
    extends ProjectionSingleCommitScenarios("group-recompute-single-commit")
    with CdfMode {

  it("publishes a MAX over a left join in one commit per refresh") {
    sources("c331m")
    publishesEachRefreshOnce(
      Seq(
        "c331m_mv" -> "SELECT l.tag, MAX(d.v) AS mx FROM c331m_src d LEFT JOIN c331m_lkp l ON d.owner = l.id GROUP BY l.tag"
      ),
      rounds("c331m"),
      refreshType = "GROUP_RECOMPUTE"
    )
  }

  it("publishes a COUNT DISTINCT in one commit per refresh") {
    sources("c331d")
    publishesEachRefreshOnce(
      Seq("c331d_mv" -> "SELECT g, COUNT(DISTINCT owner) AS n FROM c331d_src GROUP BY g"),
      rounds("c331d"),
      refreshType = "GROUP_RECOMPUTE"
    )
  }
}

/** Test only: a write into the armed view's table after a commit has landed on it during the same refresh fails, as a
  * transient error between two writes of one refresh would.
  */
object SecondViewWrite {
  @volatile var armed: Option[(String, String, Long)] = None

  private def latest(location: String): Long = {
    val log = new Path(location, "_delta_log")
    log
      .getFileSystem(new Configuration())
      .listStatus(log)
      .map(_.getPath.getName)
      .filter(_.matches("\\d{20}\\.json"))
      .map(_.take(20).toLong)
      .max
  }

  private def writtenPath(plan: LogicalPlan): Option[String] = plan match {
    case write: V2WriteCommand =>
      write.table
        .collect { case relation: DataSourceV2Relation => relation.table }
        .collectFirst { case delta: DeltaTableV2 => delta.deltaLog.dataPath.toUri.getPath }
    case command =>
      command.productIterator.collectFirst {
        case log: DeltaLog         => log.dataPath.toUri.getPath
        case index: TahoeFileIndex => index.path.toUri.getPath
      }
  }

  private[commands] def check(plan: LogicalPlan): Unit =
    armed.foreach { case (view, location, base) =>
      if (writtenPath(plan).contains(new Path(location).toUri.getPath) && latest(location) > base)
        throw new IllegalStateException(s"injected failure: a second write into $view in one refresh")
    }
}

class SecondViewWriteExtension extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit =
    extensions.injectOptimizerRule(_ =>
      new Rule[LogicalPlan] {
        override def apply(plan: LogicalPlan): LogicalPlan = { SecondViewWrite.check(plan); plan }
      }
    )
}
