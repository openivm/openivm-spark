package org.openivm.spark.parity

import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class NestedMarkedLeftJoinCdfSpec extends IvmParitySpecBase("nested-marked-left-join") with CdfMode {
  it("preserves the output bag across nested marked lookups and mixed changes") {
    sql("CREATE TABLE incidents (id INT, lead STRING, backup STRING) USING DELTA")
    sql("CREATE TABLE tags (id INT, label STRING) USING DELTA")
    sql("CREATE TABLE owners (alias STRING, label STRING) USING DELTA")
    sql("INSERT INTO incidents VALUES (1, ' Älice ', 'Bob'), (2, 'missing', NULL), (3, 'Bob', ' Älice ')")
    sql("INSERT INTO tags VALUES (1, 'primary'), (1, 'primary')")
    sql("INSERT INTO owners VALUES ('älice', 'A'), ('bob', 'B'), ('bob', 'B')")
    val query =
      """SELECT i.id, t.label AS tag, a.label AS lead, b.label AS backup
        |FROM incidents i
        |LEFT JOIN tags t ON i.id = t.id
        |LEFT JOIN owners a ON LOWER(TRIM(i.lead)) = a.alias
        |LEFT JOIN owners b ON LOWER(TRIM(i.backup)) = b.alias""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW incident_owners REFRESH POLICY INCREMENTAL STRICT AS $query")
    assertMvCorrect("incident_owners", query)

    sql("DELETE FROM incidents WHERE id = 1")
    sql("UPDATE incidents SET lead = 'Älice' WHERE id = 2")
    sql("INSERT INTO incidents VALUES (4, 'new', ' Älice ')")
    sql("DELETE FROM owners WHERE alias = 'bob'")
    sql("UPDATE owners SET label = 'A2' WHERE alias = 'älice'")
    sql("INSERT INTO owners VALUES ('new', 'N'), ('new', 'N')")
    sql("INSERT INTO tags VALUES (2, NULL), (4, 'new')")
    refreshMv("incident_owners")
    assertMvCorrect("incident_owners", query)
  }
}
