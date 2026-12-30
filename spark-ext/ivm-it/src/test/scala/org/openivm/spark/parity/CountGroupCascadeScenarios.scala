package org.openivm.spark.parity

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.{ChangeFeedMode, FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}

/** #339: a GROUP BY view whose only aggregate is COUNT(*) keeps no backing table, and its native view delta holds
  * per-group count increments, not its rows. Its consumers receive its exact row changes, as consumers of a backed
  * aggregate and CDF consumers do, so every consumer shape stays incremental and exact while groups grow, shrink,
  * appear, vanish and move.
  */
abstract class CountGroupCascadeScenarios extends IvmParitySpecBase("count-group-cascade") {
  self: IvmParityMode =>
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def source(p: String): Unit = {
    sql(s"CREATE TABLE ${p}_src (id INT, g STRING, owner STRING, v INT) USING DELTA")
    sql(
      s"INSERT INTO ${p}_src VALUES (1, 'a', 'x', 10), (2, 'a', 'y', 20), (3, 'b', 'x', 30), (4, 'b', 'y', 40), " +
        "(5, 'c', 'x', 50), (6, 'e', 'y', 60), (7, 'e', 'x', 70), (8, 'e', 'y', 80), (9, NULL, 'x', 90)"
    )
    sql(s"CREATE TABLE ${p}_dim (g STRING, label STRING) USING DELTA")
    sql(s"INSERT INTO ${p}_dim VALUES ('a', 'A'), ('b', 'B'), ('c', 'C'), ('d', 'D'), ('e', 'E'), ('f', 'F')")
  }

  /** Grows, shrinks and updates groups, empties a two-row group, adds a two-row group, moves a group's only row into
    * another, then drops the NULL group, renames a group and brings one back in one batch.
    */
  private def rounds(p: String): Seq[Seq[String]] = Seq(
    Seq(s"INSERT INTO ${p}_src VALUES (10, 'a', 'x', 5)"),
    Seq(s"DELETE FROM ${p}_src WHERE id = 10"),
    Seq(s"UPDATE ${p}_src SET v = v + 1 WHERE id = 1"),
    Seq(s"DELETE FROM ${p}_src WHERE g = 'b'"),
    Seq(s"INSERT INTO ${p}_src VALUES (11, 'f', 'x', 1), (12, 'f', 'y', 2)"),
    Seq(s"UPDATE ${p}_src SET g = 'e' WHERE id = 5"),
    Seq(
      s"DELETE FROM ${p}_src WHERE g IS NULL",
      s"UPDATE ${p}_src SET g = 'd' WHERE g = 'f'",
      s"INSERT INTO ${p}_src VALUES (13, 'c', 'x', 3)"
    )
  )

  private def meta(view: String) = MvCatalog.lookup(spark, TableIdentifier(view)).get

  /** Creates `views` in order, then applies each round and refreshes them in the same order. */
  private def maintain(
      policy: String,
      parents: Seq[String],
      views: Seq[(String, String)],
      rounds: Seq[Seq[String]],
      cancelled: Map[Int, Set[String]]
  ): Unit = {
    views.foreach { case (view, body) =>
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY $policy AS $body"
      )
      withClue(s"$view: ")(meta(view).refreshType should not be RefreshTypeCode.FullRefresh)
      assertMvCorrect(view, body)
    }
    parents.foreach { parent =>
      withClue(s"$parent: ") {
        meta(parent).refreshType shouldBe RefreshTypeCode.AggregateGroup
        meta(parent).usesBackingDataTable shouldBe false
      }
    }
    rounds.zipWithIndex.foreach { case (statements, round) =>
      statements.foreach(sql)
      views.foreach { case (view, body) =>
        withClue(s"$view after round ${round + 1}: ") {
          val skip   = cancelled.get(round + 1).exists(_.contains(view))
          val before = if (skip) Some(mvDataVersion(view)) else None
          val outcome =
            sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")
          before match {
            case Some(version) =>
              outcome shouldBe "runtime_empty_delta_skip"
              mvDataVersion(view) shouldBe version
            case None if round + 1 == 4 => outcome shouldBe "incremental_executed"
            case None => Seq("incremental_executed", "no_pending_deltas", "cdf_net_zero_skip") should contain(outcome)
          }
          assertMvCorrect(view, body)
        }
      }
    }
  }

  for ((policy, slug) <- Seq("AUTO" -> "auto", "INCREMENTAL STRICT" -> "strict"))
    it(s"keeps every consumer of a COUNT(*) GROUP BY view and a two-level chain exact under $policy") {
      val p = s"cgc_$slug"
      val m = s"${p}_mv"
      source(p)
      maintain(
        policy,
        Seq(m, s"${p}_by_n"),
        Seq(
          m                -> s"SELECT g, COUNT(*) AS n FROM ${p}_src GROUP BY g",
          s"${p}_by_n"     -> s"SELECT n, COUNT(*) AS groups FROM $m GROUP BY n",
          s"${p}_rows"     -> s"SELECT g, n FROM $m",
          s"${p}_many"     -> s"SELECT g, n FROM $m WHERE n >= 2",
          s"${p}_total"    -> s"SELECT SUM(n) AS total, COUNT(*) AS groups FROM $m",
          s"${p}_range"    -> s"SELECT MAX(n) AS mx, MIN(n) AS mn FROM $m",
          s"${p}_labelled" -> s"SELECT m.g, m.n, d.label FROM $m m JOIN ${p}_dim d ON m.g = d.g",
          s"${p}_sum"      -> s"SELECT g, SUM(n) AS s FROM $m GROUP BY g",
          s"${p}_chain"    -> s"SELECT groups, COUNT(*) AS k FROM ${p}_by_n GROUP BY groups"
        ),
        rounds(p),
        Map(
          1 -> Set(s"${p}_chain"),
          2 -> Set(s"${p}_chain"),
          3 -> Set(m),
          7 -> Set(s"${p}_by_n", s"${p}_total", s"${p}_range")
        )
      )
    }

  it("keeps consumers exact over COUNT(*) views with two keys, a filter or a join") {
    val p = "cgc_var"
    val keptReaders = changeFeedMode match {
      case ChangeFeedMode.Intercept => Set(s"${p}_kept_by_n", s"${p}_kept_many")
      case ChangeFeedMode.Cdf       => Set(s"${p}_kept_by_n")
    }
    source(p)
    val parents = Seq(
      s"${p}_two"    -> s"SELECT g, owner, COUNT(*) AS n FROM ${p}_src GROUP BY g, owner",
      s"${p}_kept"   -> s"SELECT g, COUNT(*) AS n FROM ${p}_src WHERE v > 15 GROUP BY g",
      s"${p}_joined" -> s"SELECT s.g, COUNT(*) AS n FROM ${p}_src s JOIN ${p}_dim d ON s.g = d.g GROUP BY s.g"
    )
    maintain(
      "AUTO",
      parents.map(_._1),
      parents.flatMap { case (parent, body) =>
        Seq(
          parent            -> body,
          s"${parent}_by_n" -> s"SELECT n, COUNT(*) AS groups FROM $parent GROUP BY n",
          s"${parent}_many" -> s"SELECT * FROM $parent WHERE n > 1"
        )
      },
      rounds(p).take(4),
      Map(1 -> keptReaders, 2 -> keptReaders, 3 -> (keptReaders ++ Set(s"${p}_two", s"${p}_joined")))
    )
  }
}
