package org.openivm.spark.parity

import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Refresh deletes into views with a column named `path` while deletion vectors are on.
  *
  * Delta renames its own `path` column to `filePath` while writing deletion vectors, which
  * collides with a target column of that name.
  */
class DeletionVectorPathColumnCdfSpec extends IvmParitySpecBase("deletion-vector-path-column") with CdfMode {

  override protected def extraSparkConf: Map[String, String] =
    Map("spark.openivm.delta.enableDeletionVectors" -> "true")

  describe("views with a path column") {
    it("match the view query after deletes, updates and lookup changes") {
      sql("CREATE TABLE dvp_events(k BIGINT, t INT) USING DELTA")
      sql("CREATE TABLE dvp_registry(k BIGINT, path STRING) USING DELTA")
      sql("CREATE TABLE dvp_profile(path STRING, plat STRING) USING DELTA")
      sql("INSERT INTO dvp_events VALUES (1, 10), (2, 11), (3, 12), (3, 13), (NULL, 14)")
      sql("INSERT INTO dvp_registry VALUES (1, 'p1'), (2, 'p2'), (3, 'p3'), (4, NULL)")
      sql("INSERT INTO dvp_profile VALUES ('p1', 'w'), ('p3', 'm'), (NULL, 'n')")
      val joined =
        """SELECT e.t, r.path, p.plat
          |FROM dvp_events e
          |INNER JOIN dvp_registry r ON e.k = r.k
          |LEFT JOIN dvp_profile p ON r.path = p.path""".stripMargin
      val grouped =
        "SELECT path AS PATH, COUNT(*) AS n, MAX(t) AS t FROM dvp_registry r JOIN dvp_events e ON e.k = r.k GROUP BY path"
      sql(s"CREATE MATERIALIZED VIEW dvp_joined AS $joined")
      sql(s"CREATE MATERIALIZED VIEW dvp_grouped AS $grouped")
      def refreshBoth(): Unit = {
        refreshMv("dvp_joined")
        assertMvCorrect("dvp_joined", joined)
        refreshMv("dvp_grouped")
        assertMvCorrect("dvp_grouped", grouped)
      }

      sql("INSERT INTO dvp_events VALUES (1, 20), (4, 21)")
      refreshBoth()

      sql("DELETE FROM dvp_events WHERE t IN (10, 12)")
      sql("UPDATE dvp_events SET t = 30 WHERE t = 13")
      refreshBoth()

      sql("UPDATE dvp_profile SET plat = 'z' WHERE path = 'p3'")
      sql("DELETE FROM dvp_registry WHERE k = 2")
      sql("INSERT INTO dvp_registry VALUES (2, 'p1')")
      refreshBoth()
    }
  }
}
