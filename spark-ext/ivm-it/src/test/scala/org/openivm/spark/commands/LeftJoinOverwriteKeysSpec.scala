package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class LeftJoinOverwriteKeysSpec extends IvmParitySpecBase("left-join-overwrite-keys") with CdfMode {
  private def analyze(query: String) = InlineCTE(alwaysInline = true)(spark.sql(query).queryExecution.analyzed)

  /** Tables and views named by `p` in `schema`, whose relations report database `db`: a lakehouse reports schema
    * `dbo` under an internal one, while the view's catalog row keeps `dbo`.
    */
  private def changedKeys(schema: String, db: String, p: String): Unit = {
    sql(s"CREATE TABLE $schema.${p}events (id INT, severity INT, score DOUBLE) USING DELTA")
    sql(s"CREATE TABLE $schema.${p}severity (id INT, priority STRING) USING DELTA")
    sql(s"CREATE MATERIALIZED VIEW $schema.${p}event_stage REFRESH POLICY FULL AS SELECT * FROM $schema.${p}events")
    sql(s"""CREATE TEMP VIEW openivm_delta_${p}event_stage AS
          |SELECT * FROM VALUES
          |  (1, 1, CAST('0.0' AS DOUBLE), -1), (1, 1, CAST('-0.0' AS DOUBLE), 1),
          |  (2, 1, 0D, -1), (2, 1, 0D, 1), (3, 1, NULL, -1), (3, 1, NULL, 1)
          |AS changes(id, severity, score, openivm_multiplicity)""".stripMargin)
    val query = s"""SELECT e.id, e.score, s.priority
          |FROM $schema.${p}event_stage e LEFT JOIN $schema.${p}severity s ON COALESCE(e.severity, 0) = s.id""".stripMargin
    val sources = Seq(s"$db.${p}event_stage", s"$db.${p}severity")
    val repair =
      NestedLeftJoinAffectedKeys.derive(spark, analyze(query), sources, Set(sources.head), None, isCdf = true).get
    repair.targetKey shouldBe "id"
    repair.keys.collect().toSeq.map(_.getInt(0)) shouldBe Seq(1)
  }

  it("keeps only changed preserved keys after an overwrite, including a signed-zero change") {
    changedKeys("default", "default", "")
  }

  it("keeps only changed preserved keys of a view in a lakehouse schema, which reports its internal database") {
    val internal = FabricLakehouseCatalog.schema(spark, "dbo")
    changedKeys("dbo", internal, "ljl_")
  }

  it("cancels changes to unused repeated lookup columns without losing signed-zero changes or duplicate retractions") {
    sql("CREATE TABLE incidents (id INT, owner INT, resolver INT) USING DELTA")
    sql("CREATE TABLE owners (id INT, display STRING, weight DOUBLE, note STRING) USING DELTA")
    sql("INSERT INTO incidents VALUES (10, 1, 0), (20, 2, 0), (30, 0, 3), (40, 4, 0)")
    sql("CREATE MATERIALIZED VIEW incident_input REFRESH POLICY FULL AS SELECT * FROM incidents")
    sql("""CREATE TEMP VIEW openivm_delta_owners AS
          |SELECT * FROM VALUES
          |  (1, 'same', 1D, 'old', -1), (1, 'same', 1D, 'new', 1),
          |  (2, 'two', 1D, 'one of the duplicates', -1),
          |  (3, 'three', CAST('0.0' AS DOUBLE), 'old', -1),
          |  (3, 'three', CAST('-0.0' AS DOUBLE), 'new', 1),
          |  (4, 'old display', 1D, NULL, -1), (4, 'new display', 1D, NULL, 1)
          |AS changes(id, display, weight, note, openivm_multiplicity)""".stripMargin)
    val query = """SELECT i.id, o.display, r.weight
          |FROM incident_input i
          |LEFT JOIN owners o ON COALESCE(i.owner, 0) = o.id
          |LEFT JOIN owners r ON COALESCE(i.resolver, 0) = r.id""".stripMargin
    val sources = Seq("default.incident_input", "default.owners")
    val repair = NestedLeftJoinAffectedKeys
      .derive(
        spark,
        analyze(query),
        sources,
        Set(sources(1)),
        None,
        isCdf = true,
        lookupRetractions = Set(sources(1))
      )
      .get
    repair.keys.collect().toSeq.map(_.getInt(0)).toSet shouldBe Set(20, 30, 40)

    sql("CREATE MATERIALIZED VIEW owner_snapshot REFRESH POLICY FULL AS SELECT * FROM owners")
    sql("CREATE TEMP VIEW openivm_delta_owner_snapshot AS SELECT * FROM openivm_delta_owners")
    val singleLookup = """SELECT i.id, o.display
          |FROM incident_input i LEFT JOIN owner_snapshot o ON COALESCE(i.owner, 0) = o.id""".stripMargin
    val snapshot = "default.owner_snapshot"
    val projectedRepair = NestedLeftJoinAffectedKeys
      .derive(
        spark,
        analyze(singleLookup),
        Seq(sources.head, snapshot),
        Set(snapshot),
        None,
        isCdf = true,
        lookupRetractions = Set(snapshot)
      )
      .get
    projectedRepair.keys.collect().toSeq.map(_.getInt(0)).toSet shouldBe Set(20, 40)
  }
}
