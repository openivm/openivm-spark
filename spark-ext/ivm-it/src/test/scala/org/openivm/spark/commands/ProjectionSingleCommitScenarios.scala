package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParityMode, IvmParitySpecBase}

/** #331: an incremental refresh of a join projection publishes its delete and its insert in one commit. Each refresh
  * adds exactly one version to the view's table, and every version holds the view's rows as of a refresh, so a
  * reader of the table, or of the public view over a backed one, never sees a refresh half applied. A refresh whose
  * delete matches one stored row more than once is the exception: it writes its delete and its insert as two versions.
  */
abstract class ProjectionSingleCommitScenarios(slug: String) extends IvmParitySpecBase(slug) {
  self: IvmParityMode =>
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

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

  /** Creates each view under AUTO and INCREMENTAL STRICT, then applies each round and refreshes every view. A round
    * in `splitRounds`, counted from 1, writes two versions, and only the last holds the view's rows.
    */
  protected def publishesEachRefreshOnce(
      queries: Seq[(String, String)],
      rounds: Seq[Seq[String]],
      backed: Boolean = true,
      splitRounds: Set[Int] = Set.empty,
      refreshType: String = "SIMPLE_PROJECTION"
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
        meta.usesBackingDataTable shouldBe backed
      }
    }
    rounds.zipWithIndex.foreach { case (statements, round) =>
      statements.foreach(sql)
      views.foreach { case (mv, _, query) =>
        val expected = frozen(query)
        val columns  = expected.columns.toSeq.map(c => s"`$c`")
        val before   = mvDataVersion(mv)
        val outcome =
          sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")
        val after = mvDataVersion(mv)
        val split = splitRounds(round + 1)
        withClue(s"$mv after round ${round + 1}: ") {
          (if (split) Seq(after) else before + 1 to after).foreach { version =>
            val visible =
              spark.read.format("delta").option("versionAsOf", version).load(mvDataLocation(mv)).selectExpr(columns: _*)
            withClue(s"version $version: ") {
              visible.exceptAll(expected).count() shouldBe 0L
              expected.exceptAll(visible).count() shouldBe 0L
            }
          }
          if (outcome == "no_pending_deltas") after shouldBe before
          else {
            outcome shouldBe "incremental_executed"
            after shouldBe before + (if (split) 2 else 1)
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

  it("writes two versions, not a lost row, when one stored row matches two of a refresh's keys") {
    // The lookup-only row has a NULL left key and the right key 'z'. Round 1 adds a NULL owner and changes 'z', so
    // two delete markers match that row and Delta refuses the single MERGE. Round 2 matches each row once.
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
      splitRounds = Set(1)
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
      backed = false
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
